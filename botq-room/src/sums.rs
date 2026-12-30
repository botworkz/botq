//! Sums up the resource requests of pods in the same way as the scheduler.

use std::collections::{BTreeMap, BTreeSet};

use botq_api::kubernetes::milli;
use botq_contract::protocol::Amount;
use serde::Deserialize;

/// A list of pods with only the fields that are needed. All others, such as commands and environment variables, are
/// skipped while the response is parsed.
#[derive(Deserialize)]
pub struct Pods {
    items: Vec<Pod>,
}

#[derive(Deserialize)]
struct Pod {
    metadata: Metadata,
    spec: Spec,
    #[serde(default)]
    status: Status,
}

#[derive(Deserialize)]
struct Metadata {
    namespace: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Spec {
    containers: Vec<Container>,
    #[serde(default)]
    init_containers: Vec<Container>,
    #[serde(default)]
    overhead: Quantities,
    /// Pod-level requests. They replace those of the containers.
    #[serde(default)]
    resources: Resources,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Container {
    name: String,
    #[serde(default)]
    resources: Resources,
    #[serde(default)]
    restart_policy: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct Status {
    container_statuses: Vec<Given>,
    init_container_statuses: Vec<Given>,
}

/// The resources that a container currently has. They differ from its requests while the pod is being resized.
#[derive(Deserialize)]
struct Given {
    name: String,
    #[serde(default)]
    resources: Resources,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct Resources {
    requests: Quantities,
}

type Quantities = BTreeMap<String, String>;

/// A node, with only the resources that it has for pods.
#[derive(Deserialize)]
pub struct Machine {
    status: Has,
}

#[derive(Deserialize)]
struct Has {
    allocatable: Quantities,
}

impl Machine {
    /// Returns `None` if any of the three is missing or invalid.
    pub fn whole(&self) -> Option<Amount> {
        let has = |what: &str| milli(self.status.allocatable.get(what)?);
        Some(Amount {
            cpu_milli: has("cpu")?,
            memory: has("memory")? / 1000,
            disk: has("ephemeral-storage")? / 1000,
        })
    }
}

/// Returns `None` if a quantity is invalid.
fn of(all: &Quantities, what: &str) -> Option<u64> {
    all.get(what).map_or(Some(0), |q| milli(q))
}

/// In thousandths of the unit.
fn request(pod: &Pod, what: &str) -> Option<u64> {
    let one = |c: &Container, given: &[Given]| {
        let now = given.iter().find(|g| g.name == c.name);
        let now = now.map_or(Some(0), |g| of(&g.resources.requests, what))?;
        Some(of(&c.resources.requests, what)?.max(now))
    };
    // Init containers run one after the other. Those that always restart keep running next to all later ones.
    let (mut stay, mut most) = (0_u64, 0);
    for c in &pod.spec.init_containers {
        let wants = one(c, &pod.status.init_container_statuses)?;
        let with = stay.checked_add(wants)?;
        most = with.max(most);
        if c.restart_policy.as_deref() == Some("Always") {
            stay = with;
        }
    }
    let mut all = stay;
    for c in &pod.spec.containers {
        all = all.checked_add(one(c, &pod.status.container_statuses)?)?;
    }
    all = all.max(most);
    if pod.spec.resources.requests.contains_key(what) {
        all = of(&pod.spec.resources.requests, what)?;
    }
    all.checked_add(of(&pod.spec.overhead, what)?)
}

/// The total requests of the pods outside these namespaces. Returns `None` if any quantity is invalid, because a total
/// that is too small would show free resources that don't exist.
pub fn sum(pods: &Pods, but: &BTreeSet<String>) -> Option<Amount> {
    let theirs = |p: &&Pod| !but.contains(&p.metadata.namespace);
    let all = |what: &str| {
        let mut each = pods.items.iter().filter(theirs);
        each.try_fold(0_u64, |sum, p| sum.checked_add(request(p, what)?))
    };
    Some(Amount {
        cpu_milli: all("cpu")?,
        memory: all("memory")?.div_ceil(1000),
        disk: all("ephemeral-storage")?.div_ceil(1000),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    const MIB: u64 = 1 << 20;

    fn wants(cpu: &str, memory: &str, disk: &str) -> Value {
        json!({"requests": {"cpu": cpu, "memory": memory, "ephemeral-storage": disk}})
    }

    fn pod(namespace: &str, spec: Value, status: Value) -> Value {
        json!({"metadata": {"name": "a-name", "namespace": namespace}, "spec": spec, "status": status})
    }

    fn all(pods: Value) -> Option<Amount> {
        let pods = serde_json::from_value(json!({"items": pods})).expect("pods");
        sum(&pods, &["botq-jobs", "botq-image"].map(String::from).into())
    }

    fn amount(cpu_milli: u64, memory: u64, disk: u64) -> Option<Amount> {
        Some(Amount {
            cpu_milli,
            memory: memory * MIB,
            disk: disk * MIB,
        })
    }

    #[test]
    fn pod_requests_match_scheduler() {
        let one = |spec, status| all(json!([pod("theirs", spec, status)]));
        let two = json!([{"name": "a", "resources": wants("500m", "1Gi", "10Mi")},
            {"name": "b", "resources": {"requests": {"cpu": "1"}, "limits": {"cpu": "4"}}}]);
        assert_eq!(
            one(json!({"containers": two}), json!({})),
            amount(1500, 1024, 10)
        );
        assert_eq!(
            one(json!({"containers": [{"name": "a"}]}), json!({})),
            amount(0, 0, 0)
        );
        // `first` finishes before `b` starts, and `beside` runs the whole time.
        let init = json!([
            {"name": "beside", "restartPolicy": "Always", "resources": wants("100m", "64Mi", "0")},
            {"name": "first", "resources": wants("2", "32Mi", "0")}]);
        let small = json!([{"name": "b", "resources": wants("1", "128Mi", "0")}]);
        let spec = json!({"initContainers": init, "containers": small});
        assert_eq!(one(spec, json!({})), amount(2100, 192, 0));
        // The overhead of a VM is added, and pod-level requests replace those of the containers.
        let spec = json!({"containers": small, "overhead": {"cpu": "250m", "memory": "160Mi"},
            "resources": {"requests": {"cpu": "3"}}});
        assert_eq!(one(spec, json!({})), amount(3250, 288, 0));
        // The request was reduced, but the container still has its previous resources.
        let status =
            json!({"containerStatuses": [{"name": "b", "resources": wants("2", "128Mi", "0")}]});
        assert_eq!(
            one(json!({"containers": small}), status),
            amount(2000, 128, 0)
        );
    }

    #[test]
    fn botq_jobs_are_excluded() {
        let spec = json!({"containers": [{"name": "a", "resources": wants("1", "1Mi", "1Mi")}]});
        let of = |n: &str| pod(n, spec.clone(), json!({"phase": "Running"}));
        // The API's own pod is counted, because it isn't a job.
        let names = ["botq-jobs", "botq-image", "botq", "kube-system"];
        assert_eq!(
            all(names.map(of).into()),
            amount(2, 2, 2).map(|a| Amount {
                cpu_milli: 2000,
                ..a
            })
        );
        assert_eq!(all(json!([])), amount(0, 0, 0));
    }

    #[test]
    fn invalid_quantity_gives_no_total() {
        let spec = json!({"containers": [{"name": "a", "resources": wants("1", "1Zi", "0")}]});
        assert_eq!(all(json!([pod("theirs", spec.clone(), json!({}))])), None);
        // In a job's pod, an invalid quantity doesn't matter.
        assert_eq!(
            all(json!([pod("botq-jobs", spec, json!({}))])),
            amount(0, 0, 0)
        );
    }

    #[test]
    fn node_allocatable_is_parsed() {
        // The kubelet reports the allocatable disk in plain bytes.
        let of = |has: Value| {
            let node =
                json!({"metadata": {"name": "word"}, "status": {"allocatable": has, "images": []}});
            serde_json::from_value::<Machine>(node)
                .expect("a node")
                .whole()
        };
        let has = json!({"cpu": "3920m", "memory": "2048Ki", "ephemeral-storage": "3145728", "pods": "110"});
        assert_eq!(of(has), amount(3920, 2, 3));
        assert_eq!(of(json!({"cpu": "4", "memory": "1Gi"})), None);
    }

    /// Only the totals are published, whatever the pods are named or contain.
    #[test]
    fn no_other_pod_data_is_kept() {
        let spec = json!({"nodeName": "node-1", "containers": [{"name": "word", "image": "word", "command": ["word"],
            "env": [{"name": "WORD", "value": "word"}], "resources": wants("1", "1Mi", "1Mi")}]});
        let sum = all(json!([pod("word", spec, json!({}))])).expect("a sum");
        let text = serde_json::to_string(&sum).expect("its text");
        assert_eq!(
            text,
            r#"{"cpu_milli":1000,"memory":1048576,"disk":1048576}"#
        );
    }
}
