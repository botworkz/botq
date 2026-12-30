#![forbid(unsafe_code)]
//! botq's API: `botq-api`, with no argument but `--help`.

use std::{path::Path, process::ExitCode, time::Duration};

use botq_api::{
    config::Config, door, environments::Environments, kubernetes::Kubernetes, life::Api,
    repos::Repos, s3::S3,
};
use tokio::signal::unix::{signal, SignalKind};

const CONFIG: &str = "/etc/botq-api/config.json";
const ENVIRONMENTS: &str = "/etc/botq-environments";
const KEY: &str = "/run/secrets/store/key";
const HOME: &str = "/var/lib/botq-api";
const SOCKETS: &str = "/run/doors";

async fn run() -> Result<std::convert::Infallible, String> {
    let mut config = Config::read(Path::new(CONFIG))?;
    config.environments = Environments::read(Path::new(ENVIRONMENTS))?;
    let sinks = &config.sinks;
    config
        .environments
        .send_only_to(|name| sinks.contains_key(name));
    let key = std::fs::read_to_string(KEY).map_err(|e| format!("{KEY}: {e}"))?;
    let store = S3::new(&config.store.address, &config.store.region, &key)?;
    let repos = Repos::new(HOME.into()).map_err(|e| format!("{HOME}: {e}"))?;
    let mut cluster = Kubernetes::new(&config.names, &config.environments.namespaces())?;
    let none = cluster.without_rights().await.map_err(|e| e.to_string())?;
    for namespace in none {
        let why = format!("the API has no rights in the namespace {namespace}");
        config.environments.without(&namespace, &why);
    }
    eprintln!("{}", config.environments.told());
    let api = Api::start(config, repos, store, cluster, Duration::from_secs(2))
        .await
        .map_err(|e| format!("what there is can't be read: {e}"))?;
    api.report("started").await;
    let ages = api.clone();
    // As process 1 it is ended by no signal that it doesn't take. The next API may be there already.
    let mut told = signal(SignalKind::terminate()).map_err(|e| e.to_string())?;
    tokio::select! {
        ended = door::serve(api, Path::new(SOCKETS)) => ended.map_err(|e| e.to_string()),
        never = ages.repos.age() => match never {},
        _ = told.recv() => Err("told to end".into()),
    }
}

#[tokio::main(worker_threads = 2)]
async fn main() -> ExitCode {
    if std::env::args().nth(1).is_some_and(|a| a == "--help") {
        println!("botq-api: it takes no argument, and reads {CONFIG} and {ENVIRONMENTS}.");
        return ExitCode::SUCCESS;
    }
    let Err(e) = run().await;
    eprintln!("botq-api: {e}");
    ExitCode::FAILURE
}
