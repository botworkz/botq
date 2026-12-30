//! A job's pod. Its form is the environment's. Nothing that a client sent is in it but the numbers by which the
//! scheduler places it, images from the places that the operator lists, and the directory names of mounted images. An
//! admission policy can therefore refuse any other pod.

use std::collections::BTreeMap;

use crate::{
    environment::{Environment, Loosened},
    JobId,
};
use serde_json::{json, Value};

/// The jobs' namespace. The API is in one of its own, `botq`.
pub const NAMESPACE: &str = "botq-jobs";

/// What the cluster's own objects are called, for the pods to fit them. The defaults are for a cluster
/// that is made for this.
#[derive(serde::Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields, default)]
pub struct Names {
    /// The prefix of the labels and the annotation on a Job: PREFIX/owner, /where and /record.
    pub labels: String,
    /// The label that a build node has. Its value is `builds`.
    pub role: String,
    /// The key of the taint that keeps all others off it.
    pub taint: String,
    /// `Never` where the images are loaded on the nodes by hand.
    pub pull: Pull,
}

#[derive(serde::Deserialize, serde::Serialize, Debug, Clone, Copy)]
pub enum Pull {
    Always,
    IfNotPresent,
    Never,
}

impl Default for Names {
    fn default() -> Names {
        Names {
            labels: "botq.builds".into(),
            // A kubelet can't give its own node a label with this prefix.
            role: "node-restriction.kubernetes.io/botq-role".into(),
            taint: "botq/builds".into(),
            pull: Pull::IfNotPresent,
        }
    }
}

impl Names {
    pub fn owner(&self) -> String {
        format!("{}/owner", self.labels)
    }

    pub fn environment(&self) -> String {
        format!("{}/where", self.labels)
    }

    /// An annotation: the Record.
    pub fn record(&self) -> String {
        format!("{}/record", self.labels)
    }
}

/// The label that a node has for a word in an environment's `needs`, with the value `true`. A kubelet can't give its own
/// node one with this prefix, so a machine that was taken over draws no jobs to itself.
pub fn need(word: &str) -> String {
    format!("node-restriction.kubernetes.io/botq-{word}")
}

/// The label, with the value `true`, of a node that takes the jobs of a namespace. No word in `needs` makes the same one.
pub fn takes(namespace: &str) -> String {
    format!("node-restriction.kubernetes.io/takes-{namespace}")
}

/// The one place that a job writes: an empty directory as big as the disk that it asked for.
pub const WORK: &str = "/work";
/// What a job finds there, and where it puts what it makes. What was asked, as `Asked`:
pub const ASK: &str = "/work/ask.json";
/// The commit's files, without .git, if there is a commit. The command starts there, or else in WORK.
pub const TREE: &str = "/work/tree";
/// The files of the earlier jobs that it uses.
pub const USES: &str = "/work/uses";
/// Where mounted images are. Jobs can't write here.
pub const IMAGES: &str = "/images";
/// What is in here once it has ended is what it made.
pub const OUT: &str = "/work/out";

/// Where the job program has what is its own. A job of the same user can reach it, so nothing in it is
/// trusted once the job has begun.
pub const OWN: &str = "/work/.botq";
/// What the API puts in. It is there as a whole when the job starts: `put` has it from a parcel with
/// `job.json`, `tree.tar` and `uses/...`.
pub const IN: &str = "/work/.botq/in";
pub const JOB: &str = "/work/.botq/in/job.json";
/// What the API takes out beside OUT: the log, and `end.json`, written last.
pub const LOG: &str = "/work/.botq/log";
pub const END: &str = "/work/.botq/end.json";

/// What a job has, for its command, in its environment: whole CPUs, and MiB.
pub const CPUS: &str = "BOTQ_CPUS";
pub const MEMORY: &str = "BOTQ_MEMORY_MIB";
pub const DISK: &str = "BOTQ_DISK_MIB";

/// The program of each of the images: the pod starts it without an argument, and the API calls
/// it by exec with one of the verbs.
pub const PROGRAM: &str = "/usr/local/bin/botq-job";
/// Its stdin is a parcel; when its end has come, the job starts, and `put` ends with 0. For one that
/// was cut off nothing starts, and it can be sent again. For a job that has started it ends with
/// HAS, and changes nothing.
pub const PUT: &str = "put";
pub const HAS: i32 = 3;
/// `log FROM LINES [SEARCH]`: the door's answer to a log's call, as its JSON. FROM 0: the last ones.
pub const LOG_OF: &str = "log";
/// Ends when the job has, with `end.json` on stdout.
pub const WAIT: &str = "wait";
/// A parcel on stdout: `log`, and all of OUT as `made/...`. It can be asked again.
pub const TAKE: &str = "take";
/// The API has it all: the pod may end.
pub const LEAVE: &str = "leave";

/// How long a pod may be there beside the job's own time: for its files to go in and out.
pub const SPARE_SECS: u64 = 3600;
/// The most of a job's output that its log keeps: the job runs on, and the log says that there was more.
pub const LOG_MOST: u64 = 1 << 30;
/// What a pod has over the job's disk: for the log, twice, and for the time until the program sees
/// that a job is over its disk.
pub const BESIDE: u64 = 2 << 30;
/// An ended Job goes by itself after so long, if the API hasn't removed it.
pub const TTL_SECS: u64 = 24 * 3600;

/// What a program that is root has in its pod: what container runtimes give by themselves, and SYS_ADMIN, without which
/// it can mount nothing. All of it holds in the pod's own users only. NET_RAW, which runtimes give too, isn't here: with
/// it a job could send packets from another job's address, and those leave the pod.
pub const CAPABILITIES: [&str; 14] = [
    "AUDIT_WRITE",
    "CHOWN",
    "DAC_OVERRIDE",
    "FOWNER",
    "FSETID",
    "KILL",
    "MKNOD",
    "NET_BIND_SERVICE",
    "SETFCAP",
    "SETGID",
    "SETPCAP",
    "SETUID",
    "SYS_ADMIN",
    "SYS_CHROOT",
];

/// Where an environment's jobs run. One that loosens `root` has a namespace of its own, so that the cluster's rule for
/// all other jobs has no exception in it. One with `apart` also has its own, for separate nodes and a separate quota.
pub fn namespace(on: &Environment) -> String {
    match on.apart || on.loosens.contains(&Loosened::Root) {
        true => own(&on.name),
        false => NAMESPACE.into(),
    }
}
/// The one that an environment of this name would have for itself.
pub fn own(name: &str) -> String {
    format!("botq-{name}")
}

/// The lists of calls and of paths that hold a program that is root: a file under the kubelet's `seccomp`, and an
/// AppArmor profile. Both are on the node by the operator's hand, as the runtime's own let no program mount anything.
pub fn seccomp(on: &Environment) -> String {
    format!("botq/{}.json", on.name)
}
pub fn apparmor(on: &Environment) -> String {
    format!("botq-{}", on.name)
}

/// What a job asks for.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Size {
    pub cpu_milli: u64,
    pub memory: u64,
    pub disk: u64,
    pub timeout_secs: u64,
}

pub fn name(id: JobId) -> String {
    format!("job-{id}")
}

/// What the configuration tells a job, by the name below in its environment.
#[derive(Default, Clone, Copy)]
pub struct Given<'a> {
    /// A proxy for Debian's packages, a URL. The repository's own scripts read it.
    pub apt: Option<&'a str>,
}

pub const APT: &str = "APT_PROXY";

/// The Job, whose record the API adds as an annotation. `image` is NAME@sha256:DIGEST. An environment that loosens
/// `network` gets no additional access from this: the network policies control that. `mounts` has the images to
/// mount by directory name, each in the same form as `image`.
#[allow(clippy::too_many_arguments)]
pub fn job(
    id: JobId,
    on: &Environment,
    owner: &str,
    size: Size,
    image: &str,
    mounts: &BTreeMap<String, String>,
    given: Given,
    names: &Names,
) -> Value {
    let disk = (size.disk + BESIDE).to_string();
    let labels = json!({names.owner(): owner, names.environment(): on.name});
    let resources = json!({
        "cpu": format!("{}m", size.cpu_milli),
        "memory": size.memory.to_string(),
        "ephemeral-storage": disk,
    });
    let mut pod = json!({
        "restartPolicy": "Never",
        // The pod's and not the Job's: that one also counts the time in which nothing has room.
        "activeDeadlineSeconds": size.timeout_secs + SPARE_SECS,
        "hostUsers": false,
        "nodeSelector": {&names.role: "builds"},
        "tolerations": [{"key": names.taint, "operator": "Exists", "effect": "NoSchedule"}],
        "automountServiceAccountToken": false,
        "enableServiceLinks": false,
        "dnsPolicy": "Default",
        "securityContext": {
            "runAsNonRoot": true, "runAsUser": 1000, "runAsGroup": 1000, "fsGroup": 1000,
            "seccompProfile": {"type": "RuntimeDefault"},
        },
        "containers": [{
            "name": "job",
            "image": image,
            "imagePullPolicy": names.pull,
            "command": [PROGRAM],
            "securityContext": {
                "allowPrivilegeEscalation": false,
                "capabilities": {"drop": ["ALL"]},
                "readOnlyRootFilesystem": true,
            },
            "resources": {"requests": resources, "limits": resources},
            "volumeMounts": [
                {"name": "work", "mountPath": WORK},
                {"name": "work", "mountPath": "/tmp", "subPath": "tmp"},
            ],
        }],
        "volumes": [{"name": "work", "emptyDir": {"sizeLimit": disk}}],
    });
    for (dir, image) in mounts {
        // This can't collide with another volume: the job's own volume is called `work`.
        let name = format!("image-{dir}");
        // The image is given by digest, so a copy on the node is always the right one. `names.pull` doesn't apply: it
        // is for images that are loaded onto the nodes, and these come from a registry.
        let volume =
            json!({"name": name, "image": {"reference": image, "pullPolicy": "IfNotPresent"}});
        let mount = json!({"name": name, "mountPath": format!("{IMAGES}/{dir}"), "readOnly": true});
        let add = |list: &mut Value, one| list.as_array_mut().expect("a list").push(one);
        add(&mut pod["volumes"], volume);
        add(&mut pod["containers"][0]["volumeMounts"], mount);
    }
    if on.loosens.contains(&Loosened::Kvm) {
        // The usual runtime, with /dev/kvm in the container.
        pod["runtimeClassName"] = "botq-kvm".into();
    }
    if on.loosens.contains(&Loosened::Root) {
        pod["securityContext"] = json!({
            "runAsUser": 0, "runAsGroup": 0,
            "seccompProfile": {"type": "Localhost", "localhostProfile": seccomp(on)},
            "appArmorProfile": {"type": "Localhost", "localhostProfile": apparmor(on)},
        });
        let container = &mut pod["containers"][0];
        container["securityContext"]["capabilities"]["add"] = json!(CAPABILITIES);
        // For what it mounts: the image's own is read-only.
        let run = json!({"name": "work", "mountPath": "/run", "subPath": "run"});
        container["volumeMounts"]
            .as_array_mut()
            .expect("a list")
            .push(run);
    }
    pod["nodeSelector"][takes(&namespace(on))] = "true".into();
    for word in &on.needs {
        pod["nodeSelector"][need(word)] = "true".into();
    }
    let env: Vec<Value> = [(APT, given.apt)]
        .iter()
        .filter_map(|(name, value)| Some(json!({"name": name, "value": (*value)?})))
        .collect();
    if !env.is_empty() {
        pod["containers"][0]["env"] = env.into();
    }
    json!({
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {"name": name(id), "namespace": namespace(on), "labels": labels},
        "spec": {
            // The API releases the job when there is room for it.
            "suspend": true,
            "backoffLimit": 0,
            "ttlSecondsAfterFinished": TTL_SECS,
            "template": {"metadata": {"labels": labels}, "spec": pod},
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn of(more: Value, given: Given, names: &Names) -> Value {
        let mut on = json!({
            "botq": 1, "name": "plain", "says": "Any", "image": "b@sha256:1",
            "size": {"usual": {"cpu": 1, "memory": 1, "disk": 1, "minutes": 1},
                     "most": {"cpu": 1, "memory": 1, "disk": 1, "minutes": 1}},
            "out": {"files": 1, "most": 1}});
        let more = more.as_object().expect("an object").clone();
        on.as_object_mut().expect("an object").extend(more);
        let on: Environment = serde_json::from_value(on).expect("an environment");
        let size = Size {
            cpu_milli: 4000,
            memory: 8 << 30,
            disk: 10 << 30,
            timeout_secs: 900,
        };
        let mounts = match on.mounts.is_empty() {
            true => [].into(),
            false => [("disk".to_string(), "c.example/d@sha256:3".to_string())].into(),
        };
        job(12, &on, "alice", size, "b@sha256:2", &mounts, given, names)
    }

    #[test]
    fn one_form_and_no_other() {
        let given = Given {
            apt: Some("http://apt:1"),
        };
        let names: Names =
            serde_json::from_str(r#"{"role": "a/role", "pull": "Never"}"#).expect("names");
        let kvm = json!({"loosens": ["kvm"], "needs": ["kvm", "big"]});
        let takes = "node-restriction.kubernetes.io/takes-botq-jobs";
        let needs = json!({"a/role": "builds", takes: "true", "node-restriction.kubernetes.io/botq-kvm": "true",
            "node-restriction.kubernetes.io/botq-big": "true"});
        for (more, class, selector) in [
            (
                json!({}),
                Value::Null,
                json!({"a/role": "builds", takes: "true"}),
            ),
            (kvm, json!("botq-kvm"), needs),
        ] {
            let job = of(more, given, &names);
            assert_eq!(job["metadata"]["labels"]["botq.builds/where"], "plain");
            let pod = &job["spec"]["template"]["spec"];
            assert_eq!(pod["containers"][0]["image"], "b@sha256:2");
            assert_eq!(pod["runtimeClassName"], class);
            assert_eq!(pod["activeDeadlineSeconds"], 900 + SPARE_SECS);
            assert_eq!(pod["nodeSelector"], selector);
            assert_eq!(pod["tolerations"][0]["key"], "botq/builds");
            assert_eq!(pod["containers"][0]["imagePullPolicy"], "Never");
            // Nothing of another job is there: it has no volume but its own empty one.
            let own = json!([{"name": "work", "emptyDir": {"sizeLimit": "12884901888"}}]);
            assert_eq!(pod["volumes"], own);
            let mounts = pod["containers"][0]["volumeMounts"].as_array();
            let mounts = mounts.expect("mounts").iter();
            assert!(mounts.clone().count() == 2 && mounts.clone().all(|m| m["name"] == "work"));
            assert!(pod["initContainers"].is_null());
            // Of the environment what the configuration has, and nothing more.
            let env = json!([
                {"name": "APT_PROXY", "value": "http://apt:1"},
            ]);
            assert_eq!(pod["containers"][0]["env"], env);
        }
        let without = of(json!({}), Given::default(), &Names::default());
        let pod = &without["spec"]["template"]["spec"];
        assert_eq!(pod["containers"][0]["env"], Value::Null);
    }

    #[test]
    fn each_image_is_mounted_as_a_volume() {
        let more = json!({"mounts": ["c.example/"]});
        let job = of(more, Given::default(), &Names::default());
        let pod = &job["spec"]["template"]["spec"];
        let image = json!({"name": "image-disk", "image": {"reference": "c.example/d@sha256:3", "pullPolicy": "IfNotPresent"}});
        assert_eq!(pod["volumes"].as_array().expect("volumes").len(), 2);
        assert_eq!(pod["volumes"][1], image);
        let mount = json!({"name": "image-disk", "mountPath": "/images/disk", "readOnly": true});
        let mounts = pod["containers"][0]["volumeMounts"].as_array();
        assert_eq!(mounts.expect("mounts").last(), Some(&mount));
    }

    #[test]
    fn a_pod_has_no_rights() {
        let job = of(json!({}), Given::default(), &Names::default());
        let pod = &job["spec"]["template"]["spec"];
        assert_eq!(pod["hostUsers"], false);
        assert_eq!(pod["automountServiceAccountToken"], false);
        assert_eq!(pod["enableServiceLinks"], false);
        let its = json!({
            "runAsNonRoot": true, "runAsUser": 1000, "runAsGroup": 1000, "fsGroup": 1000,
            "seccompProfile": {"type": "RuntimeDefault"},
        });
        assert_eq!(pod["securityContext"], its);
        let own = json!({
            "allowPrivilegeEscalation": false,
            "capabilities": {"drop": ["ALL"]},
            "readOnlyRootFilesystem": true,
        });
        assert_eq!(pod["containers"][0]["securityContext"], own);
    }

    /// An environment with `apart` changes only the job's namespace and the node label it selects. It changes nothing
    /// for an environment that loosens `root`.
    #[test]
    fn apart_environment_has_own_namespace() {
        let made = |more| of(more, Given::default(), &Names::default());
        let (usual, mut job) = (made(json!({})), made(json!({"apart": true})));
        assert_eq!(job["metadata"]["namespace"], "botq-plain");
        let on = &mut job["spec"]["template"]["spec"]["nodeSelector"];
        let on = on.as_object_mut().expect("a selector");
        let taken = on.remove("node-restriction.kubernetes.io/takes-botq-plain");
        assert_eq!(taken, Some("true".into()));
        on.insert(takes(NAMESPACE), "true".into());
        job["metadata"]["namespace"] = NAMESPACE.into();
        assert_eq!(usual, job);
        let root = |apart: bool| made(json!({"loosens": ["root"], "apart": apart}));
        assert_eq!(root(true), root(false));
    }

    /// Nothing but what is listed here is other than in the pod of any other job.
    #[test]
    fn one_that_is_root() {
        let closed = |loosens: Value| {
            json!({"loosens": loosens, "name": "image", "closed": {
                "run": ["build"], "file": "made.tar", "ask": {"any": {}}}})
        };
        let made = |more| of(more, Given::default(), &Names::default());
        let mut usual = made(closed(json!([])));
        let mut job = made(closed(json!(["root"])));
        assert_eq!(usual["metadata"]["namespace"], "botq-jobs");
        assert_eq!(job["metadata"]["namespace"], "botq-image");
        let pod = &job["spec"]["template"]["spec"];
        assert_eq!(pod["hostUsers"], false);
        let its = json!({
            "runAsUser": 0, "runAsGroup": 0,
            "seccompProfile": {"type": "Localhost", "localhostProfile": "botq/image.json"},
            "appArmorProfile": {"type": "Localhost", "localhostProfile": "botq-image"},
        });
        assert_eq!(pod["securityContext"], its);
        let own = json!({
            "allowPrivilegeEscalation": false,
            "capabilities": {"drop": ["ALL"], "add": CAPABILITIES},
            "readOnlyRootFilesystem": true,
        });
        assert_eq!(pod["containers"][0]["securityContext"], own);
        assert_eq!(
            pod["containers"][0]["volumeMounts"][2],
            json!({"name": "work", "mountPath": "/run", "subPath": "run"})
        );
        let takes = |j: &Value, namespace: &str| {
            let on = &j["spec"]["template"]["spec"]["nodeSelector"];
            on[format!("node-restriction.kubernetes.io/takes-{namespace}")] == "true"
        };
        assert!(takes(&usual, "botq-jobs") && !takes(&usual, "botq-image"));
        assert!(takes(&job, "botq-image") && !takes(&job, "botq-jobs"));
        for j in [&mut usual, &mut job] {
            j["metadata"]["namespace"] = Value::Null;
            let pod = &mut j["spec"]["template"]["spec"];
            pod["nodeSelector"] = Value::Null;
            pod["securityContext"] = Value::Null;
            pod["containers"][0]["securityContext"] = Value::Null;
            let mounts = pod["containers"][0]["volumeMounts"].as_array_mut();
            mounts.expect("mounts").truncate(2);
        }
        assert_eq!(usual, job);
    }
}
