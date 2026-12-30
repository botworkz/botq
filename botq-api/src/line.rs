//! The queue of jobs that wait for quota, one per namespace. The API creates each Job suspended and releases the oldest
//! one as soon as the namespace's quota has room for it. Without this, Kubernetes would retry a job that doesn't fit
//! with exponential backoff, and later jobs that fit would start before it.
//!
//! This only decides the order. The quota is still enforced by Kubernetes. Without a quota, all jobs are released
//! immediately, in order. All state is read from the cluster, so the order is the same after a restart of the API.

use std::collections::BTreeMap;

use botq_contract::JobId;
use k8s_openapi::{
    api::{
        batch::v1::Job,
        core::v1::{Container, ResourceQuota},
    },
    apimachinery::pkg::api::resource::Quantity,
};

use crate::kubernetes::milli;

/// Amounts by resource name, in thousandths.
type Amounts = BTreeMap<String, u64>;

/// What a Job's pod uses of a quota, by the resource names that a quota can have.
fn asks(job: &Job) -> Amounts {
    let mut all = Amounts::from([("pods".into(), 1000), ("count/pods".into(), 1000)]);
    let pod = job.spec.as_ref().and_then(|s| s.template.spec.as_ref());
    let mut add = |what: &str, of: Option<&BTreeMap<String, Quantity>>, plain: bool| {
        for (name, amount) in of.into_iter().flatten() {
            let amount = milli(&amount.0).unwrap_or(0);
            *all.entry(format!("{what}.{name}")).or_default() += amount;
            if plain {
                *all.entry(name.clone()).or_default() += amount;
            }
        }
    };
    let containers: &[Container] = pod.map_or(&[], |p| &p.containers);
    for r in containers.iter().filter_map(|c| c.resources.as_ref()) {
        add("requests", r.requests.as_ref(), true);
        add("limits", r.limits.as_ref(), false);
    }
    all
}

/// What is left of the quotas. If several quotas limit the same resource, the smallest remainder counts. `empty`
/// ignores current usage.
fn room(quotas: &[ResourceQuota], empty: bool) -> Amounts {
    let mut free = Amounts::new();
    for quota in quotas {
        let status = quota.status.as_ref();
        let used = |name| status?.used.as_ref()?.get(name).and_then(|q| milli(&q.0));
        // A new quota has no status yet.
        let hard = status.and_then(|s| s.hard.as_ref());
        let hard = hard.or(quota.spec.as_ref().and_then(|s| s.hard.as_ref()));
        for (name, hard) in hard.into_iter().flatten() {
            let Some(hard) = milli(&hard.0) else { continue };
            let used = if empty { None } else { used(name) };
            let left = hard.saturating_sub(used.unwrap_or(0));
            let least = free.entry(name.clone()).or_insert(left);
            *least = left.min(*least);
        }
    }
    free
}

fn suspended(job: &Job) -> bool {
    job.spec.as_ref().and_then(|s| s.suspend) == Some(true)
}

/// If a released Job has no pod after this many seconds, the cluster refuses the pod for a reason other than the quota.
/// An administrator has to look into it. The job no longer blocks others.
const REFUSED: i64 = 120;

/// Whether the Job has been released but has no pod yet. The quota doesn't count such a job.
fn on_its_way(job: &Job) -> bool {
    let s = job.status.as_ref();
    let some = |n: Option<i32>| n.is_some_and(|n| n > 0);
    let seen = s.is_some_and(|s| some(s.active) || some(s.succeeded) || some(s.failed));
    let over = s.and_then(|s| s.conditions.as_ref()).is_some_and(|c| {
        c.iter()
            .any(|c| c.status == "True" && ["Failed", "Complete"].contains(&c.type_.as_str()))
    });
    let since = s.and_then(|s| s.start_time.as_ref());
    let now = i64::try_from(crate::now()).unwrap_or(i64::MAX);
    let late = since.is_some_and(|t| t.0.as_second() + REFUSED < now);
    !suspended(job) && !seen && !over && !late
}

/// Subtracts `asks` from `free`. Returns false if there isn't enough room.
fn fits(free: &mut Amounts, asks: &Amounts) -> bool {
    let has = |(name, n): (&String, &u64)| free.get(name).is_none_or(|f| n <= f);
    if !asks.iter().all(has) {
        return false;
    }
    take(free, asks);
    true
}

fn take(free: &mut Amounts, asks: &Amounts) {
    for (name, n) in asks {
        if let Some(f) = free.get_mut(name) {
            *f = f.saturating_sub(*n);
        }
    }
}

/// The suspended Jobs of one namespace, oldest first.
#[derive(Debug, Default, PartialEq)]
pub struct Line {
    /// Jobs to release now.
    pub go: Vec<JobId>,
    /// Jobs that keep waiting.
    pub wait: Vec<JobId>,
    /// Jobs that need more than the whole quota. They don't block others.
    pub never: Vec<JobId>,
    /// The reason why each job waits, as text for users.
    pub why: Vec<(JobId, String)>,
}

/// Decides which jobs to release. A job that doesn't fit blocks all later ones, so that it can't be overtaken
/// indefinitely.
pub fn next(jobs: &[(JobId, Job)], quotas: &[ResourceQuota]) -> Line {
    let (mut free, whole) = (room(quotas, false), room(quotas, true));
    for (_, job) in jobs.iter().filter(|(_, j)| on_its_way(j)) {
        take(&mut free, &asks(job));
    }
    let mut line: Vec<_> = jobs.iter().filter(|(_, j)| suspended(j)).collect();
    line.sort_by_key(|(id, _)| *id);
    let (line, never): (Vec<_>, Vec<_>) = line
        .into_iter()
        .partition(|(_, job)| fits(&mut whole.clone(), &asks(job)));
    let go = line
        .iter()
        .take_while(|(_, job)| fits(&mut free, &asks(job)))
        .count();
    let ids = |of: &[&(JobId, Job)]| of.iter().map(|(id, _)| *id).collect();
    let waits = line[go..].iter().enumerate().map(|(before, (id, job))| {
        let why = match before {
            0 => format!(
                "next in line, waits for room in botq's share: {}",
                lacks(&free, &whole, &asks(job))
            ),
            1 => "one job before it".into(),
            n => format!("{n} jobs before it"),
        };
        (*id, why)
    });
    let nevers = never.iter().map(|(id, job)| {
        let what = lacks(&whole, &whole, &asks(job));
        (*id, format!("asks for more than botq's share: {what}"))
    });
    Line {
        why: waits.chain(nevers).collect(),
        go: ids(&line[..go]),
        wait: ids(&line[go..]),
        never: ids(&never),
    }
}

/// Lists the resources that are missing, for example `2 CPUs (3 of 4 in use)`. Released jobs without a pod count as in
/// use.
fn lacks(free: &Amounts, whole: &Amounts, asks: &Amounts) -> String {
    let mut all = Vec::new();
    for (name, n) in asks {
        let (Some(free), Some(whole)) = (free.get(name), whole.get(name)) else {
            continue;
        };
        if n <= free {
            continue;
        }
        let kind = name.rsplit(['.', '/']).next().unwrap_or(name);
        let (unit, what) = match kind {
            "cpu" => (1000, "CPUs"),
            "memory" => (1000 << 30, "GiB of memory"),
            "ephemeral-storage" => (1000 << 30, "GiB of disk"),
            _ => (1000, kind),
        };
        let what = match *n == unit {
            true => what.trim_end_matches('s'),
            false => what,
        };
        let used = whole.saturating_sub(*free);
        let [n, used, whole] = [*n, used, *whole].map(|n| in_units(n, unit));
        let says = format!("{n} {what} ({used} of {whole} in use)");
        // A quota can list the same resource twice, as `cpu` and as `requests.cpu`.
        if !all.contains(&says) {
            all.push(says);
        }
    }
    match all.is_empty() {
        true => "room".into(),
        false => all.join(", "),
    }
}

/// Formats with at most two decimals and no trailing zeros: `2`, `0.5`.
fn in_units(n: u64, unit: u64) -> String {
    let hundredths = (u128::from(n) * 100).div_ceil(u128::from(unit));
    let text = format!("{}.{:02}", hundredths / 100, hundredths % 100);
    text.trim_end_matches('0').trim_end_matches('.').into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn job(id: JobId, cpu: &str, memory: &str, suspend: bool, status: Value) -> (JobId, Job) {
        let amounts = json!({"cpu": cpu, "memory": memory});
        let job = json!({"metadata": {"name": format!("job-{id}")}, "status": status, "spec": {
            "suspend": suspend, "template": {"spec": {"containers": [
                {"name": "job", "resources": {"requests": amounts, "limits": amounts}}]}}}});
        (id, serde_json::from_value(job).expect("a Job"))
    }

    fn waits(id: JobId, cpu: &str, memory: &str) -> (JobId, Job) {
        job(id, cpu, memory, true, json!({}))
    }

    fn quota(hard: Value, used: Value) -> ResourceQuota {
        let q = json!({"metadata": {"name": "part"}, "status": {"hard": hard, "used": used}});
        serde_json::from_value(q).expect("a quota")
    }

    /// Returns the jobs that are released and those that wait, for cases where every job fits into the whole quota.
    fn turns(jobs: &[(JobId, Job)], quotas: &[ResourceQuota]) -> (Vec<JobId>, Vec<JobId>) {
        let line = next(jobs, quotas);
        assert!(line.never.is_empty());
        (line.go, line.wait)
    }

    fn two_cpus(used: &str) -> [ResourceQuota; 1] {
        [quota(
            json!({"requests.cpu": "2", "requests.memory": "4Gi"}),
            json!({"requests.cpu": used, "requests.memory": "0"}),
        )]
    }

    #[test]
    fn large_job_is_not_overtaken() {
        let line = [waits(3, "1", "1Gi"), waits(2, "2", "1Gi")];
        assert_eq!(turns(&line, &two_cpus("1")), (vec![], vec![2, 3]));
        assert_eq!(turns(&line, &two_cpus("0")), (vec![2], vec![3]));
    }

    #[test]
    fn oversized_job_does_not_block_others() {
        let line = [
            waits(1, "3", "1Gi"),
            waits(2, "2", "1Gi"),
            waits(3, "1", "5Gi"),
            waits(4, "1", "1Gi"),
        ];
        let never = vec![1, 3];
        for (used, go, wait) in [("0", vec![2], vec![4]), ("1", vec![], vec![2, 4])] {
            let never = never.clone();
            let line = next(&line, &two_cpus(used));
            assert_eq!((line.go, line.wait, line.never), (go, wait, never));
        }
    }

    #[test]
    fn releases_all_jobs_that_fit() {
        let line = [
            waits(10, "500m", "1Gi"),
            waits(9, "1", "1Gi"),
            waits(11, "1", "1Gi"),
        ];
        assert_eq!(turns(&line, &two_cpus("0")), (vec![9, 10], vec![11]));
        // Resources without a limit are ignored. Without a quota, all jobs are released.
        assert_eq!(turns(&line, &[]), (vec![9, 10, 11], vec![]));
    }

    /// The quota counts pods, and Kubernetes creates the pod some time after the release.
    #[test]
    fn released_job_without_pod_counts_as_used() {
        let after = |status| [job(1, "2", "1Gi", false, status), waits(2, "1", "1Gi")];
        let none = (vec![], vec![2]);
        assert_eq!(turns(&after(json!({})), &two_cpus("0")), none);
        // The job has a pod, which the quota counts.
        let active = after(json!({"active": 1}));
        assert_eq!(turns(&active, &two_cpus("2")), none);
        assert_eq!(turns(&active, &two_cpus("0")), (vec![2], vec![]));
        // The job has finished and is about to be removed.
        for over in [
            json!({"failed": 1}),
            // The pod has been refused for longer than the limit.
            json!({"startTime": "2020-01-01T00:00:00Z"}),
            json!({"conditions": [{"type": "Failed", "status": "True"}]}),
        ] {
            assert_eq!(turns(&after(over), &two_cpus("0")), (vec![2], vec![]));
        }
    }

    #[test]
    fn all_quotas_and_resource_names_apply() {
        let line = [waits(1, "1", "1Gi")];
        for (hard, used) in [
            (json!({"cpu": "1"}), json!({"cpu": "1m"})),
            (
                json!({"limits.memory": "2Gi"}),
                json!({"limits.memory": "1025Mi"}),
            ),
            (json!({"pods": "3"}), json!({"pods": "3"})),
        ] {
            let both = [two_cpus("0")[0].clone(), quota(hard, used)];
            assert_eq!(turns(&line, &both), (vec![], vec![1]));
        }
        // A new quota has no status yet.
        let new =
            json!({"metadata": {"name": "part"}, "spec": {"hard": {"cpu": "1"}}, "status": {}});
        let new = [serde_json::from_value(new).expect("a quota")];
        assert_eq!(
            turns(&[line[0].clone(), waits(2, "1", "1Gi")], &new),
            (vec![1], vec![2])
        );
        // A quantity that can't be parsed doesn't block jobs. Kubernetes still enforces the quota.
        let odd = [quota(json!({"cpu": "1e3"}), json!({"cpu": "0"}))];
        assert_eq!(turns(&line, &odd), (vec![1], vec![]));
    }

    #[test]
    fn reports_why_each_job_waits() {
        let line = [
            waits(1, "3", "5Gi"),
            waits(2, "1500m", "1Gi"),
            waits(3, "1", "1Gi"),
            waits(4, "1", "1Gi"),
        ];
        let says = |quotas: &[ResourceQuota]| next(&line, quotas).why;
        let both = "3 CPUs (0 of 2 in use), 5 GiB of memory (0 of 4 in use)";
        assert_eq!(
            says(&two_cpus("750m")),
            [
                (
                    2,
                    "next in line, waits for room in botq's share: 1.5 CPUs (0.75 of 2 in use)"
                        .into()
                ),
                (3, "one job before it".into()),
                (4, "2 jobs before it".into()),
                (1, format!("asks for more than botq's share: {both}")),
            ]
        );
        // A released job without a pod counts as in use. A resource with two names is reported once.
        let line = [job(1, "2", "1Gi", false, json!({})), waits(2, "1", "1Gi")];
        let twice = [
            two_cpus("0")[0].clone(),
            quota(json!({"cpu": "2"}), json!({"cpu": "0"})),
        ];
        let waits = "next in line, waits for room in botq's share: 1 CPU (2 of 2 in use)";
        assert_eq!(next(&line, &twice).why, [(2, waits.into())]);
        let pods = [quota(json!({"pods": "1"}), json!({"pods": "0"}))];
        let waits = "next in line, waits for room in botq's share: 1 pod (1 of 1 in use)";
        assert_eq!(next(&line, &pods).why, [(2, waits.into())]);
    }
}
