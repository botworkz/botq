//! `/etc/botq-api/config.json`.

use std::{collections::BTreeMap, path::Path};

use crate::{cluster::Node, environments::Environments};
use botq_contract::{
    pod::{self, Names},
    sink,
    validate::{Issues, Policy},
    JobId,
};
use serde::Deserialize;

#[derive(Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The clients' names. Each has a socket of its own, and so whoever reaches that is the client.
    pub clients: Vec<String>,
    /// Clients whose jobs are hidden from everyone else. Others see each of these jobs only as "other work". This is
    /// stored with a job when it is queued. Later changes here don't affect that job.
    #[serde(default)]
    pub hidden: Vec<String>,
    /// Read-only clients. They need names that no other client has. Each can see all jobs that aren't hidden, with
    /// their logs, and can't queue, cancel, delete or push anything.
    #[serde(default)]
    pub lookers: Vec<String>,
    /// The repositories that may be pushed.
    pub repos: Vec<String>,
    /// Where jobs can run: files of their own, beside this one.
    #[serde(skip)]
    pub environments: Environments,
    #[serde(default)]
    pub names: Names,
    /// The largest job, whatever its environment says, with the files that it is given.
    pub most: Most,
    /// What one client may have.
    #[serde(default)]
    pub each: Each,
    /// The build nodes, with what each has for jobs. It is only told: the cluster places the jobs. Without
    /// it the cluster is asked, for which the API has to have the right to list its nodes.
    #[serde(default)]
    pub nodes: Option<Vec<Node>>,
    /// The namespace of a ConfigMap with the total requests of other pods on the build nodes. If unset, they aren't
    /// shown. The section "Requests of other pods" in `k8s/README.md` has its format and the permission it needs.
    #[serde(default)]
    pub room: Option<String>,
    pub store: Store,
    /// The sinks that output files can be sent to, by name.
    #[serde(default)]
    pub sinks: BTreeMap<String, Sink>,
    /// The default sink, for jobs where neither the job nor its environment sets one. If unset, those files aren't sent
    /// anywhere. Files of a hidden client are only sent if the job itself names a sink.
    #[serde(default)]
    pub to: Option<String>,
    /// An apt proxy: each job has it as APT_PROXY.
    #[serde(default)]
    pub proxy: Option<String>,
    /// How a job's issue is given: `id`, in hex, or `number`.
    #[serde(default)]
    pub issues: Issues,
    #[serde(default)]
    pub times: Times,
    /// Without it the first job is 1, and the numbers begin again if no job came for so long that
    /// nothing is left of any.
    #[serde(default)]
    pub numbers: Option<Numbers>,
}

/// The least number that a job gets: `first`, and one more for each minute since `since`. So one is given
/// twice only after more jobs than minutes, though nothing is left of a job after some days.
#[derive(Deserialize, Debug, Clone, Copy)]
#[serde(deny_unknown_fields)]
pub struct Numbers {
    pub first: JobId,
    /// In seconds since 1970.
    pub since: u64,
}

impl Numbers {
    pub fn floor(&self, now: u64) -> JobId {
        self.first.max(1) + now.saturating_sub(self.since) / 60
    }
}

#[derive(Deserialize, Debug, Clone, Copy)]
#[serde(deny_unknown_fields, default)]
pub struct Times {
    /// The longest job.
    pub job_hours: u64,
    /// How long an ended job is known. The store removes its files by a rule of its own, which has to
    /// say as many days.
    pub kept_days: u64,
}

impl Default for Times {
    fn default() -> Times {
        Times {
            job_hours: 4,
            kept_days: 3,
        }
    }
}

/// Each is looked at when a job is queued, and one of these has room again once it has dropped some.
#[derive(Deserialize, Debug, Clone, Copy)]
#[serde(deny_unknown_fields, default)]
pub struct Each {
    /// How many jobs, those that have ended and aren't dropped with them. What all of them are is in
    /// memory, up to some 600 KiB for each.
    pub jobs: usize,
    /// How many bytes all of its jobs may have in the store. Without it one client can fill that.
    pub bytes: Option<u64>,
}

impl Default for Each {
    fn default() -> Each {
        Each {
            jobs: 500,
            bytes: None,
        }
    }
}

#[derive(Deserialize, Debug, Clone, Copy)]
#[serde(deny_unknown_fields)]
pub struct Most {
    pub cpu_milli: u64,
    pub memory: u64,
    pub disk: u64,
}

#[derive(Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct Store {
    pub address: String,
    pub region: String,
    /// How many bytes the bucket may have, which the store doesn't tell its users. Without it a job
    /// whose files don't fit fails at once.
    #[serde(default)]
    pub results: Option<u64>,
}

#[derive(Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct Sink {
    /// http://HOST:PORT, on the cluster's own network.
    pub address: String,
    /// The clients that may use the sink. If unset, all clients.
    #[serde(default)]
    pub clients: Option<Vec<String>>,
    /// The maximum size in bytes of a file that is sent by default. A job that names the sink can send larger files.
    #[serde(default)]
    pub usual_most: Option<u64>,
}

impl Sink {
    pub fn is_for(&self, client: &str) -> bool {
        let clients = self.clients.as_ref();
        clients.is_none_or(|all| all.iter().any(|c| c == client))
    }
}

/// Each is a path's part here, and a client a label's value too.
fn is_name(n: &str) -> bool {
    n.len() <= 63
        && n.starts_with(|c: char| c.is_ascii_lowercase())
        && !n.ends_with('-')
        && n.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

impl Config {
    pub fn read(path: &Path) -> Result<Config, String> {
        let text = std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?;
        Config::parse(&text).map_err(|e| format!("{}: {e}", path.display()))
    }

    pub fn parse(text: &[u8]) -> Result<Config, String> {
        let c: Config = serde_json::from_slice(text).map_err(|e| e.to_string())?;
        let mut names = c.clients.iter().chain(&c.lookers).chain(&c.repos);
        if let Some(n) = names.find(|n| !is_name(n)) {
            return Err(format!("{n:?} is no name"));
        }
        if c.clients.is_empty() {
            return Err("no clients".into());
        }
        if let Some(n) = c.lookers.iter().find(|n| c.clients.contains(n)) {
            return Err(format!("{n} is a client, and so no looker"));
        }
        if let Some(n) = c.hidden.iter().find(|n| !c.clients.contains(n)) {
            return Err(format!("hidden: {n:?} is no client"));
        }
        if !(1..=24).contains(&c.times.job_hours) || !(1..=31).contains(&c.times.kept_days) {
            return Err("times: job_hours is 1 to 24, and kept_days 1 to 31".into());
        }
        for (name, sink) in &c.sinks {
            if !is_name(name) || name == sink::NONE {
                return Err(format!("sinks: {name:?} is no name"));
            }
            if !sink.address.starts_with("http://") || sink.address.ends_with('/') {
                return Err(format!("sinks: {name}: its address is http://HOST:PORT"));
            }
            let mut clients = sink.clients.iter().flatten();
            if let Some(n) = clients.find(|n| !c.clients.contains(n)) {
                return Err(format!("sinks: {name}: {n:?} is no client"));
            }
        }
        if let Some(n) = c.to.as_ref().filter(|n| !c.sinks.contains_key(*n)) {
            return Err(format!("to: there is no sink {n:?}"));
        }
        if c.proxy.as_deref().is_some_and(str::is_empty) {
            return Err("no proxy".into());
        }
        Ok(c)
    }

    pub fn given(&self) -> pod::Given<'_> {
        pod::Given {
            apt: self.proxy.as_deref(),
        }
    }

    pub fn policy(&self) -> Policy {
        Policy {
            max_cpu_milli: self.most.cpu_milli,
            max_memory: self.most.memory,
            max_disk: self.most.disk,
            max_timeout_secs: self.times.job_hours * 3600,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use botq_contract::validate::GIB;
    use serde_json::{json, Value};

    #[test]
    fn what_no_configuration_may_say() {
        let with = |more: Value| {
            let mut c = json!({
                "clients": ["alice"], "repos": ["kh"],
                "most": {"cpu_milli": 1000, "memory": GIB, "disk": GIB},
                "store": {"address": "http://store", "region": "garage"},
            });
            let more = more.as_object().expect("an object").clone();
            c.as_object_mut().expect("an object").extend(more);
            Config::parse(c.to_string().as_bytes())
        };
        let least = with(json!({})).expect("the least that it takes");
        assert_eq!((least.each.jobs, least.each.bytes), (500, None));
        // As k8s/README.md has it.
        let nodes = json!([{"name": "build-1", "cpu_milli": 8000, "memory": 32 * GIB}]);
        let listed = with(json!({"nodes": nodes})).expect("a list").nodes;
        assert!(
            matches!(&listed.expect("nodes")[..], [n] if n.name == "build-1" && n.memory == 32 * GIB)
        );
        for (more, why) in [
            (json!({"clients": []}), "no clients"),
            (json!({"clients": ["../x"]}), "no name"),
            (json!({"lookers": ["../x"]}), "no name"),
            (json!({"lookers": ["alice"]}), "no looker"),
            (json!({"hidden": ["alcie"]}), "no client"),
            (json!({"repos": ["Kh"]}), "no name"),
            (json!({"times": {"job_hours": 0}}), "job_hours"),
            (json!({"times": {"kept_days": 32}}), "kept_days"),
            (json!({"proxy": ""}), "no proxy"),
            (json!({"to": "there"}), "no sink"),
            (
                json!({"sinks": {"none": {"address": "http://a:1"}}}),
                "no name",
            ),
            (json!({"sinks": {"a": {"address": "https://a"}}}), "http://"),
            (
                json!({"sinks": {"a": {"address": "http://a:1", "clients": ["bob"]}}}),
                "no client",
            ),
            (json!({"other": 1}), "unknown field"),
        ] {
            let e = with(more).expect_err(why);
            assert!(e.contains(why), "{e}");
        }
    }
}
