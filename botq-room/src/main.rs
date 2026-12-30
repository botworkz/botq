#![forbid(unsafe_code)]
//! `botq-room`: publishes the total resource requests of pods other than botq's jobs on each build node, and the
//! size of the node. It can list every pod in the cluster, and publishes only the totals. The only argument is `--help`.
//!
//! **No pod data is logged.** This includes errors from `kube` and `serde`, because they can quote the response.

mod sums;

use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    process::ExitCode,
    time::{Duration, Instant},
};

use botq_api::{
    environments::Environments,
    now,
    others::{self, Room},
};
use botq_contract::{pod, protocol::Amount};
use k8s_openapi::api::core::v1::ConfigMap;
use kube::{
    api::{GetParams, ListParams, Patch, PatchParams},
    core::Request,
    Api, Client, Config,
};
use serde::Deserialize;
use tokio::{
    signal::unix::{signal, SignalKind},
    time::{sleep, timeout},
};

const CONFIG: &str = "/etc/botq-room/config.json";
/// The same files as the API uses. They determine the namespaces of botq's jobs.
const ENVIRONMENTS: &str = "/etc/botq-environments";

const EVERY: Duration = Duration::from_secs(10);
/// The timeout for one request to the cluster.
const ANSWER: Duration = Duration::from_secs(5);
/// Unchanged totals are published again after this time, well before the API treats them as outdated.
const AGAIN: Duration = Duration::from_secs(20);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    /// The build nodes. Pods on other nodes are never requested.
    nodes: BTreeSet<String>,
}

/// The reason why a request failed, without any content of the response.
#[derive(Debug, PartialEq, Clone, Copy)]
enum Trouble {
    Code(u16),
    NoAnswer,
    Unreadable,
}

impl std::fmt::Display for Trouble {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            Trouble::Code(code) => write!(f, "the cluster answered {code}"),
            Trouble::NoAnswer => write!(f, "the cluster didn't answer"),
            Trouble::Unreadable => write!(f, "the cluster's answer can't be read"),
        }
    }
}

impl From<kube::Error> for Trouble {
    fn from(e: kube::Error) -> Trouble {
        match e {
            kube::Error::Api(s) => Trouble::Code(s.code),
            kube::Error::SerdeError(_) => Trouble::Unreadable,
            _ => Trouble::NoAnswer,
        }
    }
}

struct Reader {
    client: Client,
    /// The namespaces of botq's jobs. The API counts these jobs itself.
    jobs: BTreeSet<String>,
}

impl Reader {
    /// The pods that still use resources on this node, except botq's jobs.
    async fn others(&self, node: &str) -> Result<Amount, Trouble> {
        let of = format!("spec.nodeName={node},status.phase!=Succeeded,status.phase!=Failed");
        let ask = Request::new("/api/v1/pods").list(&ListParams::default().fields(&of));
        let ask = ask.map_err(|_| Trouble::Unreadable)?;
        let all = timeout(ANSWER, self.client.request::<sums::Pods>(ask)).await;
        let all = all.map_err(|_| Trouble::NoAnswer)??;
        sums::sum(&all, &self.jobs).ok_or(Trouble::Unreadable)
    }

    /// The resources that this node has for pods.
    async fn whole(&self, node: &str) -> Result<Amount, Trouble> {
        let ask = Request::new("/api/v1/nodes").get(node, &GetParams::default());
        let ask = ask.map_err(|_| Trouble::Unreadable)?;
        let it = timeout(ANSWER, self.client.request::<sums::Machine>(ask)).await;
        it.map_err(|_| Trouble::NoAnswer)??
            .whole()
            .ok_or(Trouble::Unreadable)
    }

    async fn room(&self, node: &str) -> Result<Room, Trouble> {
        let (whole, others) = (self.whole(node).await?, self.others(node).await?);
        Ok(Room { whole, others })
    }

    async fn publish(&self, namespace: &str, sums: &others::Sums) -> Result<(), Trouble> {
        let text = serde_json::to_string(sums).map_err(|_| Trouble::Unreadable)?;
        let data = serde_json::json!({"data": {others::KEY: text}});
        let maps: Api<ConfigMap> = Api::namespaced(self.client.clone(), namespace);
        let (how, patch) = (PatchParams::default(), Patch::Merge(data));
        let done = timeout(ANSWER, maps.patch(others::NAME, &how, &patch)).await;
        done.map_err(|_| Trouble::NoAnswer)??;
        Ok(())
    }
}

/// Logs an error when it starts, changes or ends, instead of every time.
#[derive(Default)]
struct Told(BTreeMap<String, Trouble>);

impl Told {
    fn tell<T>(&mut self, what: &str, done: Result<T, Trouble>) -> Option<T> {
        match done {
            Ok(t) => {
                if self.0.remove(what).is_some() {
                    eprintln!("{what}: it works again");
                }
                Some(t)
            }
            Err(e) => {
                if self.0.insert(what.into(), e) != Some(e) {
                    eprintln!("{what}: {e}");
                }
                None
            }
        }
    }
}

async fn work(reader: Reader, namespace: String, nodes: BTreeSet<String>) -> ! {
    let mut told = Told::default();
    let mut last: Option<(Instant, BTreeMap<String, Room>)> = None;
    loop {
        let at = now();
        let mut sums = BTreeMap::new();
        for node in &nodes {
            if let Some(sum) = told.tell(node, reader.room(node).await) {
                sums.insert(node.clone(), sum);
            }
        }
        let same = |(when, sent): &(Instant, _)| when.elapsed() < AGAIN && *sent == sums;
        if !last.as_ref().is_some_and(same) {
            let all = others::Sums {
                at,
                nodes: sums.clone(),
            };
            let sent = reader.publish(&namespace, &all).await;
            last = told.tell("the sums", sent).map(|()| (Instant::now(), sums));
        }
        sleep(EVERY).await;
    }
}

async fn run() -> Result<std::convert::Infallible, String> {
    let text = std::fs::read(CONFIG).map_err(|e| format!("{CONFIG}: {e}"))?;
    let room: Settings = serde_json::from_slice(&text).map_err(|e| format!("{CONFIG}: {e}"))?;
    if room.nodes.is_empty() {
        return Err(format!("{CONFIG}: it names no node"));
    }
    let environments = Environments::read(Path::new(ENVIRONMENTS))?;
    let jobs = environments.namespaces().into_iter();
    let jobs = jobs.chain([pod::NAMESPACE.into()]).collect();
    let config = Config::incluster().map_err(|e| e.to_string())?;
    let namespace = config.default_namespace.clone();
    let client = Client::try_from(config).map_err(|e| e.to_string())?;
    // As process 1, it only receives signals that it handles.
    let mut stop = signal(SignalKind::terminate()).map_err(|e| e.to_string())?;
    tokio::select! {
        never = work(Reader { client, jobs }, namespace, room.nodes) => match never {},
        _ = stop.recv() => Err("told to end".into()),
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    if std::env::args().nth(1).is_some_and(|a| a == "--help") {
        println!("botq-room: it takes no argument, and reads {CONFIG} and {ENVIRONMENTS}.");
        return ExitCode::SUCCESS;
    }
    let Err(e) = run().await;
    eprintln!("botq-room: {e}");
    ExitCode::FAILURE
}
