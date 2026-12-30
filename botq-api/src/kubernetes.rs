//! The cluster by its API server, with the account that the pod has.

use std::{
    collections::{BTreeMap, HashMap},
    io,
    sync::{Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use botq_contract::{pod, JobId, Record};
use k8s_openapi::api::{batch::v1::Job, core::v1};
use kube::{
    api::{AttachParams, DeleteParams, ListParams, LogParams, Patch, PatchParams, PostParams},
    Api, Client, Config,
};
use serde_json::{json, Value};
use tokio::time::timeout;

use crate::{
    cluster::{Cluster, Exec, Node, Pod},
    line, others,
};

/// A namespace in which jobs run.
#[derive(Clone)]
struct Space {
    jobs: Api<Job>,
    pods: Api<v1::Pod>,
    quotas: Api<v1::ResourceQuota>,
}

pub struct Kubernetes {
    spaces: BTreeMap<String, Space>,
    /// Where each job is that isn't in `botq-jobs`. What a Job says of itself: so it's known again after a start.
    apart: Mutex<HashMap<JobId, String>>,
    /// Why each unreleased job waits.
    why: Mutex<HashMap<JobId, String>>,
    nodes: Api<v1::Node>,
    client: Client,
    /// The label of a build node.
    role: String,
    /// The annotation that has a Job's record.
    record: String,
}

/// The timeout for releasing jobs in one namespace. All namespaces are handled in one loop, and the Kubernetes client
/// has no timeout of its own here.
const ROUND: Duration = Duration::from_secs(30);

/// As much as is kept of a pod's own output.
const SAID: i64 = 1 << 20;

fn status(e: &kube::Error) -> u16 {
    match e {
        kube::Error::Api(s) => s.code,
        _ => 0,
    }
}

impl Kubernetes {
    /// `namespaces` beside `botq-jobs`, which is always there.
    pub fn new(names: &pod::Names, namespaces: &[String]) -> Result<Self, String> {
        let config = Config::incluster().map_err(|e| e.to_string())?;
        let client = Client::try_from(config).map_err(|e| e.to_string())?;
        Ok(Kubernetes::of(client, names, namespaces))
    }

    fn of(client: Client, names: &pod::Names, namespaces: &[String]) -> Self {
        let space = |n: &str| {
            let space = Space {
                jobs: Api::namespaced(client.clone(), n),
                pods: Api::namespaced(client.clone(), n),
                quotas: Api::namespaced(client.clone(), n),
            };
            (n.to_string(), space)
        };
        let all = namespaces.iter().map(String::as_str);
        Kubernetes {
            spaces: all.chain([pod::NAMESPACE]).map(space).collect(),
            apart: Mutex::default(),
            why: Mutex::default(),
            nodes: Api::all(client.clone()),
            client,
            role: names.role.clone(),
            record: names.record(),
        }
    }

    /// Leaves out the namespaces, but for `botq-jobs`, in which the API has no rights, and says which: one that an
    /// operator hasn't made yet is to stop its own environment, and no other. Whatever else goes wrong is an error, as
    /// jobs may be running there.
    pub async fn without_rights(&mut self) -> io::Result<Vec<String>> {
        let mut none = Vec::new();
        for (name, space) in &self.spaces {
            match space.jobs.list(&ListParams::default().limit(1)).await {
                Err(e) if status(&e) == 403 && name != pod::NAMESPACE => none.push(name.clone()),
                Err(e) => return Err(io::Error::other(format!("{name}: {e}"))),
                Ok(_) => {}
            }
        }
        self.spaces.retain(|name, _| !none.contains(name));
        Ok(none)
    }

    fn apart(&self) -> MutexGuard<'_, HashMap<JobId, String>> {
        self.apart.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn why(&self) -> MutexGuard<'_, HashMap<JobId, String>> {
        self.why.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn space(&self, name: &str) -> io::Result<&Space> {
        let none = || io::Error::other(format!("the API has no namespace {name}"));
        self.spaces.get(name).ok_or_else(none)
    }

    fn space_of(&self, id: JobId) -> io::Result<&Space> {
        let name = self.apart().get(&id).cloned();
        self.space(name.as_deref().unwrap_or(pod::NAMESPACE))
    }

    fn is_in(&self, id: JobId, name: &str) {
        if name != pod::NAMESPACE {
            self.apart().insert(id, name.into());
        }
    }

    async fn pod_of(&self, id: JobId) -> io::Result<Option<v1::Pod>> {
        let of = ListParams::default()
            .labels(&format!("batch.kubernetes.io/job-name={}", pod::name(id)));
        let pods = &self.space_of(id)?.pods;
        let all = pods.list(&of).await.map_err(io::Error::other)?;
        Ok(all.items.into_iter().next())
    }

    /// Releases the next jobs of one namespace, and returns why the others wait.
    async fn release_in(&self, space: &Space) -> io::Result<Vec<(JobId, String)>> {
        let all = space.jobs.list(&ListParams::default()).await;
        let all = all.map_err(io::Error::other)?.items.into_iter();
        let jobs: Vec<_> = all
            .filter_map(|j| Some((record(&j, &self.record)?.job.id, j)))
            .collect();
        let quotas = match space.quotas.list(&ListParams::default()).await {
            Ok(all) => all.items,
            // Without permission to list quotas, release all jobs and leave the scheduling to Kubernetes.
            Err(e) if status(&e) == 403 => Vec::new(),
            Err(e) => return Err(io::Error::other(e)),
        };
        let line = line::next(&jobs, &quotas);
        let mut wrong = None;
        for id in line.go {
            let on = Patch::Merge(json!({"spec": {"suspend": false}}));
            let how = PatchParams::default();
            match space.jobs.patch(&pod::name(id), &how, &on).await {
                // Continue with the others: the error may concern only this job.
                Err(e) if status(&e) != 404 => {
                    wrong.get_or_insert(format!("job {id} isn't released: {e}"));
                }
                _ => {}
            }
        }
        if let Some(e) = wrong {
            return Err(io::Error::other(e));
        }
        Ok(line.why)
    }

    async fn name_of(&self, id: JobId) -> io::Result<String> {
        let pod = self.pod_of(id).await?.and_then(|p| p.metadata.name);
        pod.ok_or_else(|| io::Error::other(format!("job {id} has no pod")))
    }
}

/// One without a record isn't the API's.
fn record(j: &Job, by: &str) -> Option<Record> {
    let read = serde_json::from_str(j.metadata.annotations.as_ref()?.get(by)?);
    if let Err(e) = &read {
        let name = j.metadata.name.as_deref().unwrap_or_default();
        eprintln!("{name}: its record can't be read, and it is left out: {e}");
    }
    read.ok()
}

/// The one in a job's pod that is the job.
const CONTAINER: &str = "job";

/// After so many seconds a Job without a pod has one that the cluster refuses.
const UNMADE: u64 = 30;

/// What a pod's status comes to.
pub fn state(p: &v1::Pod) -> Pod {
    let Some(s) = &p.status else {
        return Pod::Waits(None);
    };
    let container = s
        .container_statuses
        .as_ref()
        // Another may have been put beside it, and they come by their names.
        .and_then(|c| c.iter().find(|c| c.name == CONTAINER))
        .and_then(|c| c.state.as_ref());
    let words = |reason: &Option<String>, message: &Option<String>| {
        let all: Vec<&str> = [reason, message]
            .into_iter()
            .flatten()
            .map(String::as_str)
            .collect();
        (!all.is_empty()).then(|| all.join(": "))
    };
    if let Some(t) = container.and_then(|c| c.terminated.as_ref()) {
        // The pod's own word first, as that is why the node ended it: evicted, or over its time.
        let why = words(&s.reason, &s.message)
            .or_else(|| words(&t.reason, &t.message))
            .unwrap_or_default();
        return Pod::Over(format!("exit code {}, {why}", t.exit_code));
    }
    if matches!(s.phase.as_deref(), Some("Failed" | "Succeeded"))
        || p.metadata.deletion_timestamp.is_some()
    {
        return Pod::Over(words(&s.reason, &s.message).unwrap_or("it was removed".into()));
    }
    if let Some(r) = container.and_then(|c| c.running.as_ref()) {
        let since = r.started_at.as_ref().map_or(0, |t| t.0.as_second());
        let node = p.spec.as_ref().and_then(|s| s.node_name.clone());
        return Pod::Runs(since.try_into().unwrap_or(0), node);
    }
    let unplaced = s
        .conditions
        .iter()
        .flatten()
        .find(|c| c.type_ == "PodScheduled" && c.status == "False")
        .and_then(|c| c.message.as_deref().map(unplaced));
    let waiting = container.and_then(|c| c.waiting.as_ref());
    Pod::Waits(unplaced.or_else(|| waiting.and_then(|w| words(&w.reason, &w.message))))
}

/// The scheduler's sentence in a few words. It names all nodes, and most of them never take a job;
/// what a job can wait for is room on one that does, or that there is one.
fn unplaced(said: &str) -> String {
    let short: Vec<_> = [
        ("Insufficient cpu", "CPUs"),
        ("Insufficient memory", "memory"),
        ("Insufficient ephemeral-storage", "disk"),
        ("Too many pods", "a place"),
    ]
    .into_iter()
    .filter_map(|(theirs, ours)| said.contains(theirs).then_some(ours))
    .collect();
    match short.split_last() {
        Some((one, [])) => format!("waits for {one}"),
        Some((last, more)) => format!("waits for {} and {last}", more.join(", ")),
        None if said.contains("nodes are available") => "waits for a build node".into(),
        None => said.into(),
    }
}

/// A quantity as Kubernetes writes it, in thousandths.
pub fn milli(q: &str) -> Option<u64> {
    let end = q.find(|c: char| !c.is_ascii_digit()).unwrap_or(q.len());
    let (n, unit) = q.split_at(end);
    let by = match unit {
        "m" => 1,
        "" => 1000,
        "k" => 1_000_000,
        "M" => 1_000_000_000,
        "G" => 1_000_000_000_000,
        "Ki" => 1000 << 10,
        "Mi" => 1000 << 20,
        "Gi" => 1000 << 30,
        "Ti" => 1000 << 40,
        _ => return None,
    };
    n.parse::<u64>().ok()?.checked_mul(by)
}

/// None if it takes no job now: it isn't ready, or it was told to take none.
fn node(n: &v1::Node) -> Option<Node> {
    let status = n.status.as_ref()?;
    let closed = n.spec.as_ref().and_then(|s| s.unschedulable);
    let mut conditions = status.conditions.iter().flatten();
    let ready = conditions.any(|c| c.type_ == "Ready" && c.status == "True");
    if closed == Some(true) || !ready {
        return None;
    }
    let has = |what| milli(&status.allocatable.as_ref()?.get(what)?.0);
    Some(Node {
        name: n.metadata.name.clone()?,
        cpu_milli: has("cpu")?,
        memory: has("memory")? / 1000,
    })
}

/// The exit code in the words with which an exec ends.
fn code(s: Option<k8s_openapi::apimachinery::pkg::apis::meta::v1::Status>) -> io::Result<i32> {
    let s = s.ok_or_else(|| io::Error::other("the exec broke off"))?;
    if s.status.as_deref() == Some("Success") {
        return Ok(0);
    }
    s.details
        .iter()
        .flat_map(|d| d.causes.iter().flatten())
        .find(|c| c.reason.as_deref() == Some("ExitCode"))
        .and_then(|c| c.message.as_deref()?.parse().ok())
        .ok_or_else(|| io::Error::other(s.message.unwrap_or("the exec failed".into())))
}

impl Cluster for Kubernetes {
    async fn create(&self, job: Value) -> io::Result<bool> {
        let job: Job = serde_json::from_value(job)?;
        let name = job.metadata.namespace.as_deref();
        let name = name.unwrap_or(pod::NAMESPACE);
        let jobs = &self.space(name)?.jobs;
        // Before the call, whose answer can be lost.
        if let Some(r) = record(&job, &self.record) {
            self.is_in(r.job.id, name);
        }
        match jobs.create(&PostParams::default(), &job).await {
            Ok(_) => Ok(true),
            Err(e) if status(&e) == 409 => Ok(false),
            Err(e) => Err(io::Error::other(e)),
        }
    }

    async fn has(&self, r: &Record) -> io::Result<bool> {
        let jobs = &self.space_of(r.job.id)?.jobs;
        let job = jobs.get_opt(&pod::name(r.job.id)).await;
        let there = job.map_err(io::Error::other)?;
        let there = there.and_then(|j| record(&j, &self.record));
        Ok(there.is_some_and(|t| t.owner == r.owner && t.request == r.request))
    }

    async fn jobs(&self) -> io::Result<Vec<Record>> {
        let mut there = Vec::new();
        for (name, space) in &self.spaces {
            let all = space.jobs.list(&ListParams::default()).await;
            let all = all.map_err(io::Error::other)?;
            for r in all.items.iter().filter_map(|j| record(j, &self.record)) {
                self.is_in(r.job.id, name);
                there.push(r);
            }
        }
        Ok(there)
    }

    async fn release(&self) -> io::Result<()> {
        let mut why = HashMap::new();
        let mut wrong = Vec::new();
        for (name, space) in &self.spaces {
            // An error in one namespace doesn't block the others.
            match timeout(ROUND, self.release_in(space)).await {
                Ok(Ok(those)) => why.extend(those),
                Ok(Err(e)) => wrong.push(format!("{name}: {e}")),
                Err(_) => wrong.push(format!("{name}: no answer in {} s", ROUND.as_secs())),
            }
        }
        *self.why() = why;
        match wrong.is_empty() {
            true => Ok(()),
            false => Err(io::Error::other(wrong.join("; "))),
        }
    }

    async fn pod(&self, id: JobId) -> io::Result<Pod> {
        if let Some(p) = self.pod_of(id).await? {
            return Ok(state(&p));
        }
        let job = self
            .space_of(id)?
            .jobs
            .get_opt(&pod::name(id))
            .await
            .map_err(io::Error::other)?;
        let Some(job) = job else {
            return Ok(Pod::Over("its Job was removed".into()));
        };
        if job.spec.as_ref().and_then(|s| s.suspend) == Some(true) {
            return Ok(Pod::Waits(self.why().get(&id).cloned()));
        }
        let status = job.status.unwrap_or_default();
        let conditions = status.conditions.unwrap_or_default();
        Ok(
            match conditions
                .iter()
                .find(|c| c.type_ == "Failed" && c.status == "True")
            {
                Some(c) => Pod::Over(c.message.clone().unwrap_or("its Job failed".into())),
                None => {
                    // Count from the release: Kubernetes sets the start time then.
                    let made = status.start_time.or(job.metadata.creation_timestamp);
                    let since = made.and_then(|t| u64::try_from(t.0.as_second()).ok());
                    let late = since.is_some_and(|s| crate::now() > s + UNMADE);
                    Pod::Waits(late.then(|| {
                        let name = pod::name(id);
                        format!("its pod isn't made: the cluster's events of {name} say why")
                    }))
                }
            },
        )
    }

    async fn nodes(&self) -> io::Result<Vec<Node>> {
        let of = ListParams::default().labels(&format!("{}=builds", self.role));
        let all = self.nodes.list(&of).await.map_err(io::Error::other)?;
        Ok(all.items.iter().filter_map(node).collect())
    }

    async fn others(&self, namespace: &str) -> io::Result<String> {
        let maps: Api<v1::ConfigMap> = Api::namespaced(self.client.clone(), namespace);
        let map = maps.get(others::NAME).await.map_err(io::Error::other)?;
        let text = map.data.and_then(|mut d| d.remove(others::KEY));
        text.ok_or_else(|| io::Error::other("there are none yet"))
    }

    async fn exec(&self, id: JobId, args: &[String]) -> io::Result<Exec> {
        let name = self.name_of(id).await?;
        let command = [pod::PROGRAM]
            .into_iter()
            .chain(args.iter().map(String::as_str));
        let how = AttachParams::default()
            .container(CONTAINER)
            .stdin(true)
            .stdout(true)
            .stderr(false);
        let mut p = self
            .space_of(id)?
            .pods
            .exec(&name, command, &how)
            .await
            .map_err(io::Error::other)?;
        let none = || io::Error::other("an exec without its streams");
        let stdin = p.stdin().ok_or_else(none)?;
        let stdout = p.stdout().ok_or_else(none)?;
        let ended = p.take_status().ok_or_else(none)?;
        Ok(Exec {
            stdin: Box::pin(stdin),
            stdout: Box::pin(stdout),
            code: Box::pin(async move {
                let said = ended.await;
                // The connection lives as long as this does.
                drop(p);
                code(said)
            }),
        })
    }

    async fn said(&self, id: JobId) -> io::Result<String> {
        let how = LogParams {
            container: Some(CONTAINER.into()),
            tail_lines: Some(5000),
            limit_bytes: Some(SAID),
            ..LogParams::default()
        };
        let name = self.name_of(id).await?;
        let pods = &self.space_of(id)?.pods;
        pods.logs(&name, &how).await.map_err(io::Error::other)
    }

    async fn delete(&self, id: JobId) -> io::Result<()> {
        let jobs = &self.space_of(id)?.jobs;
        match jobs
            .delete(&pod::name(id), &DeleteParams::background())
            .await
        {
            Err(e) if status(&e) != 404 => Err(io::Error::other(e)),
            _ => {
                self.apart().remove(&id);
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;

    fn of(status: Value) -> Pod {
        state(&serde_json::from_value(json!({"metadata": {}, "status": status})).expect("a pod"))
    }

    #[test]
    fn a_pods_status() {
        let full = "0/5 nodes are available: 1 Insufficient memory.";
        let unplaced = json!({"phase": "Pending", "conditions": [
            {"type": "PodScheduled", "status": "False", "reason": "Unschedulable", "message": full}]});
        assert_eq!(of(unplaced), Pod::Waits(Some("waits for memory".into())));
        let container = |state| {
            json!([{"name": "job", "image": "i", "imageID": "", "ready": false,
            "restartCount": 0, "state": state}])
        };
        let no_image = json!({"phase": "Pending",
            "containerStatuses": container(json!({"waiting": {"reason": "ErrImageNeverPull"}}))});
        assert_eq!(of(no_image), Pod::Waits(Some("ErrImageNeverPull".into())));
        let runs = json!({"phase": "Running",
            "containerStatuses": container(json!({"running": {"startedAt": "2026-12-26T16:00:00Z"}}))});
        assert_eq!(of(runs.clone()), Pod::Runs(1_798_300_800, None));
        let placed =
            json!({"metadata": {}, "spec": {"nodeName": "one", "containers": []}, "status": runs});
        let placed = state(&serde_json::from_value(placed).expect("a pod"));
        assert_eq!(placed, Pod::Runs(1_798_300_800, Some("one".into())));
        let killed = json!({"phase": "Failed",
            "containerStatuses": container(json!({"terminated": {"exitCode": 137, "reason": "OOMKilled"}}))});
        assert_eq!(of(killed), Pod::Over("exit code 137, OOMKilled".into()));
        let evicted = json!({"phase": "Failed", "reason": "Evicted", "message": "too much disk"});
        assert_eq!(of(evicted), Pod::Over("Evicted: too much disk".into()));
    }

    #[test]
    fn what_a_node_has() {
        let of = |spec: Value, ready: &str| {
            let n = json!({"metadata": {"name": "one"}, "spec": spec, "status": {
                "allocatable": {"cpu": "3920m", "memory": "16Gi", "pods": "110"},
                "conditions": [{"type": "MemoryPressure", "status": "False"}, {"type": "Ready", "status": ready}]}});
            node(&serde_json::from_value(n).expect("a node"))
        };
        let one = Node {
            name: "one".into(),
            cpu_milli: 3920,
            memory: 16 << 30,
        };
        assert_eq!(of(json!({}), "True"), Some(one));
        assert_eq!(of(json!({"unschedulable": true}), "True"), None);
        assert_eq!(of(json!({}), "Unknown"), None);
        let all = ["4", "16265432Ki", "1500M", "", "x", "4.5"].map(milli);
        let some = [4000, 16_265_432 * 1024 * 1000, 1_500_000_000_000];
        assert_eq!(all[..3], some.map(Some));
        assert_eq!(all[3..], [None; 3]);
    }

    #[test]
    fn what_a_job_waits_for() {
        let rest =
            "1 node(s) didn't match Pod's node affinity/selector, 3 node(s) had untolerated \
                    taint(s). preemption: 0/6 nodes are available: 6 Preemption is not helpful.";
        for (first, short) in [
            (
                "1 Insufficient cpu, 1 Insufficient memory, ",
                "CPUs and memory",
            ),
            ("1 Insufficient ephemeral-storage, ", "disk"),
            (
                "1 Insufficient cpu, 1 Insufficient ephemeral-storage, 1 Insufficient memory, ",
                "CPUs, memory and disk",
            ),
            ("1 node(s) were unschedulable, ", "a build node"),
        ] {
            let said = format!("0/6 nodes are available: {first}{rest}");
            assert_eq!(unplaced(&said), format!("waits for {short}"));
        }
        assert_eq!(unplaced("something else"), "something else");
    }

    #[test]
    fn an_execs_exit_code() {
        let read = |v| code(Some(serde_json::from_value(v).expect("a status")));
        assert_eq!(read(json!({"status": "Success"})).ok(), Some(0));
        let three = json!({"status": "Failure", "reason": "NonZeroExitCode",
            "details": {"causes": [{"reason": "ExitCode", "message": "3"}]}});
        assert_eq!(read(three).ok(), Some(3));
        assert!(read(json!({"status": "Failure", "message": "no such container"})).is_err());
        assert!(code(None).is_err());
    }

    /// An API server on the loopback that answers each request by its first line.
    async fn at(answer: fn(&str) -> (u16, String)) -> Config {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a port");
        let at = listener.local_addr().expect("its address");
        tokio::spawn(async move {
            while let Ok((mut s, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut head = Vec::new();
                    while !head.ends_with(b"\r\n\r\n") {
                        match s.read_u8().await {
                            Ok(b) => head.push(b),
                            Err(_) => return,
                        }
                    }
                    let head = String::from_utf8_lossy(&head).into_owned();
                    let (code, body) = answer(head.lines().next().unwrap_or_default());
                    let all = format!(
                        "HTTP/1.1 {code} Said\r\ncontent-type: application/json\r\n\
                         content-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = s.write_all(all.as_bytes()).await;
                });
            }
        });
        Config::new(format!("http://{at}").parse().expect("a URL"))
    }

    /// `botq-jobs` and `botq-image` as the API has them there.
    async fn beside(answer: fn(&str) -> (u16, String)) -> Kubernetes {
        let client = Client::try_from(at(answer).await).expect("a client");
        Kubernetes::of(client, &pod::Names::default(), &["botq-image".into()])
    }

    fn no_such() -> (u16, String) {
        let s = json!({"kind": "Status", "apiVersion": "v1", "metadata": {}, "status": "Failure",
            "message": "not found", "reason": "NotFound", "code": 404});
        (404, s.to_string())
    }

    /// A Job that is years old and whose pod the cluster refuses, as it has no RuntimeClass `botq-kvm`.
    #[tokio::test]
    async fn a_pod_that_is_refused_is_said() {
        let k = beside(|line| {
            let said = if line.contains("/events") {
                json!({"kind": "EventList", "apiVersion": "v1", "metadata": {}, "items": [{
                    "metadata": {"name": "e", "namespace": "botq-jobs"},
                    "involvedObject": {"kind": "Job", "name": "job-5", "namespace": "botq-jobs"},
                    "type": "Warning", "reason": "FailedCreate",
                    "message": "pod rejected: RuntimeClass \"botq-kvm\" not found"}]})
            } else if line.contains("/jobs/job-5") {
                json!({"kind": "Job", "apiVersion": "batch/v1", "status": {},
                    "metadata": {"name": "job-5", "namespace": "botq-jobs",
                        "creationTimestamp": "2020-01-01T00:00:00Z"}})
            } else if line.contains("/pods?") {
                json!({"kind": "PodList", "apiVersion": "v1", "metadata": {}, "items": []})
            } else {
                return no_such();
            };
            (200, said.to_string())
        })
        .await;
        let said = tokio::time::timeout(std::time::Duration::from_secs(20), k.pod(5))
            .await
            .expect("in time")
            .expect("an answer");
        assert!(!matches!(said, Pod::Waits(None)), "no reason is given");
    }

    fn seven() -> Record {
        let job = json!({"id": 7, "where": "image", "runs": "build", "name": "n", "state": "queued",
            "cpu_milli": 1000, "memory": 1, "disk": 1, "duration_secs": 60, "queued_at": 1});
        let all = json!({"owner": "alice", "request": "r", "job": job, "made": []});
        serde_json::from_value(all).expect("a record")
    }

    /// `botq-image` has the job 7, whose pod isn't made; `botq-jobs` has none, and in `botq-none` nothing is allowed.
    fn spaces(line: &str) -> (u16, String) {
        let list =
            |kind, items| json!({"kind": kind, "apiVersion": "v1", "metadata": {}, "items": items});
        let by = pod::Names::default().record();
        let text = serde_json::to_string(&seven()).expect("its text");
        let job = json!({"kind": "Job", "apiVersion": "batch/v1", "status": {}, "metadata": {
            "name": pod::name(7), "namespace": "botq-image", "annotations": {by: text}}});
        let of = |path: &str| line.contains(path);
        let said = if of("/botq-none/") {
            let s = json!({"kind": "Status", "apiVersion": "v1", "metadata": {}, "status": "Failure",
                "message": "forbidden", "reason": "Forbidden", "code": 403});
            return (403, s.to_string());
        } else if of("/pods?") {
            list("PodList", json!([]))
        } else if of("/botq-image/jobs/") {
            job
        } else if of("/botq-image/jobs?") {
            list("JobList", json!([job]))
        } else if of("/botq-jobs/jobs?") {
            list("JobList", json!([]))
        } else {
            return no_such();
        };
        (200, said.to_string())
    }

    #[tokio::test]
    async fn a_job_is_found_in_its_namespace() {
        let mut k = beside(spaces).await;
        // Nobody has said yet where it is.
        assert!(!k.has(&seven()).await.expect("an answer"));
        assert_eq!(k.jobs().await.expect("them"), [seven()]);
        assert!(k.has(&seven()).await.expect("an answer"));
        assert_eq!(k.pod(7).await.expect("an answer"), Pod::Waits(None));
        assert_eq!(k.without_rights().await.expect("an answer"), [""; 0]);

        let client = Client::try_from(at(spaces).await).expect("a client");
        let two = ["botq-image", "botq-none"].map(String::from);
        k = Kubernetes::of(client, &pod::Names::default(), &two);
        assert!(k.jobs().await.is_err());
        assert_eq!(k.without_rights().await.expect("an answer"), ["botq-none"]);
        assert_eq!(k.jobs().await.expect("them"), [seven()]);
        let there = json!({"metadata": {"name": "job-8", "namespace": "botq-none"}});
        assert!(k.create(there).await.is_err());
    }

    /// Jobs 7 and 8 wait in `botq-image`, which has room for one.
    fn two_wait(line: &str) -> (u16, String) {
        let list =
            |kind, items| json!({"kind": kind, "apiVersion": "v1", "metadata": {}, "items": items});
        let job = |id| {
            let mut r = seven();
            r.job.id = id;
            let text = serde_json::to_string(&r).expect("its text");
            let by = pod::Names::default().record();
            json!({"kind": "Job", "apiVersion": "batch/v1", "status": {}, "metadata": {
                "name": pod::name(id), "namespace": "botq-image", "annotations": {by: text}},
                "spec": {"suspend": true, "template": {"spec": {"containers": [
                    {"name": "job", "resources": {"requests": {"cpu": "1"}}}]}}}})
        };
        let of = |path: &str| line.contains(path);
        let said = if of("PATCH") && of("/botq-image/jobs/job-7?") {
            job(7)
        } else if of("GET") && of("/botq-image/jobs/job-8") {
            job(8)
        } else if of("/pods?") {
            list("PodList", json!([]))
        } else if of("/botq-image/jobs?") {
            list("JobList", json!([job(8), job(7)]))
        } else if of("/botq-jobs/jobs?") {
            list("JobList", json!([]))
        } else if of("/botq-image/resourcequotas?") {
            let q = json!({"metadata": {"name": "part"},
                "status": {"hard": {"requests.cpu": "3"}, "used": {"requests.cpu": "1500m"}}});
            list("ResourceQuotaList", json!([q]))
        } else if of("/botq-jobs/resourcequotas?") {
            let s = json!({"kind": "Status", "apiVersion": "v1", "metadata": {}, "status": "Failure",
                "message": "forbidden", "reason": "Forbidden", "code": 403});
            return (403, s.to_string());
        } else {
            return no_such();
        };
        (200, said.to_string())
    }

    #[tokio::test]
    async fn releases_oldest_job() {
        let k = beside(two_wait).await;
        assert_eq!(k.jobs().await.expect("them").len(), 2);
        assert_eq!(k.pod(8).await.expect("an answer"), Pod::Waits(None));
        k.release().await.expect("all is well");
        // Job 7 is released, and job 8 is next.
        let why =
            Some("next in line, waits for room in botq's share: 1 CPU (2.5 of 3 in use)".into());
        assert_eq!(k.pod(8).await.expect("an answer"), Pod::Waits(why));
        assert_eq!(k.why().len(), 1);
    }

    /// Of the two namespaces, `botq-image` comes first and fails. The error is reported, and the job in `botq-jobs`
    /// still starts.
    #[tokio::test]
    async fn namespace_error_does_not_block_others() {
        static STARTED: AtomicBool = AtomicBool::new(false);
        let k = beside(|line| {
            if line.contains("/botq-image/") {
                let s = json!({"kind": "Status", "apiVersion": "v1", "metadata": {}, "status": "Failure",
                    "message": "no space", "reason": "InternalError", "code": 500});
                return (500, s.to_string());
            }
            if line.contains("PATCH") {
                STARTED.store(true, Ordering::SeqCst);
            }
            two_wait(&line.replace("/botq-jobs/", "/botq-image/"))
        })
        .await;
        let e = k
            .release()
            .await
            .expect_err("one has no answer")
            .to_string();
        assert!(e.starts_with("botq-image: "), "{e}");
        assert!(STARTED.load(Ordering::SeqCst), "nothing started");
    }

    /// Each namespace has its own queue. `botq-image` comes first and is full, so its jobs wait. The job in `botq-jobs`
    /// still starts.
    #[tokio::test]
    async fn full_namespace_does_not_block_others() {
        static STARTED: AtomicBool = AtomicBool::new(false);
        let k = beside(|line| {
            let full = line.contains("/botq-image/");
            if line.contains("PATCH") {
                assert!(!full, "one started where there is no room");
                STARTED.store(true, Ordering::SeqCst);
            }
            let (code, said) = two_wait(&line.replace("/botq-jobs/", "/botq-image/"));
            let used = if full { "3" } else { "1500m" };
            (code, said.replace("1500m", used))
        })
        .await;
        k.release().await.expect("all is well");
        assert!(STARTED.load(Ordering::SeqCst), "nothing started");
    }

    /// A cluster that accepts the connection and never answers.
    #[tokio::test(start_paused = true)]
    async fn release_times_out() {
        let deaf = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a port");
        let at = format!("http://{}", deaf.local_addr().expect("its address"));
        let client =
            Client::try_from(Config::new(at.parse().expect("an address"))).expect("a client");
        let k = Kubernetes::of(client, &pod::Names::default(), &[]);
        let e = k.release().await.expect_err("no answer").to_string();
        assert_eq!(e, "botq-jobs: no answer in 30 s");
    }

    /// The kubelet sorts the containers by their names, and a webhook has put one in.
    #[test]
    fn the_state_is_the_jobs_container() {
        let one = |name: &str, state: Value| {
            json!({"name": name, "image": "i", "imageID": "", "ready": false, "restartCount": 0,
                "state": state})
        };
        let dead = json!({"phase": "Running", "containerStatuses": [
            one("istio-proxy", json!({"running": {"startedAt": "2026-12-26T16:00:00Z"}})),
            one("job", json!({"terminated": {"exitCode": 137, "reason": "OOMKilled"}}))]});
        assert_eq!(of(dead), Pod::Over("exit code 137, OOMKilled".into()));
    }

    /// With two containers the API server gives no log to who doesn't say whose.
    #[tokio::test]
    async fn the_log_is_the_jobs_container() {
        let k = beside(|line| {
            if line.contains("/log?") {
                return match line.contains("container=job") {
                    true => (200, "its last words\n".into()),
                    false => (
                        400,
                        json!({"kind": "Status", "apiVersion": "v1", "metadata": {},
                            "status": "Failure", "reason": "BadRequest", "code": 400,
                            "message": "a container name must be specified for pod job-5-x"})
                        .to_string(),
                    ),
                };
            }
            if !line.contains("/pods?") {
                return no_such();
            }
            let pod = json!({"metadata": {"name": "job-5-x", "namespace": "botq-jobs"}});
            let all =
                json!({"kind": "PodList", "apiVersion": "v1", "metadata": {}, "items": [pod]});
            (200, all.to_string())
        })
        .await;
        let said = tokio::time::timeout(std::time::Duration::from_secs(20), k.said(5))
            .await
            .expect("in time");
        assert_eq!(said.unwrap_or_default(), "its last words\n");
    }
}
