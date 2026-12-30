#![forbid(unsafe_code)]
//! `botq-sink-registry`: a sink for botq that stores files in a container registry. The only argument is `--help`.

mod archive;
mod keep;
mod registry;
mod serve;
mod source;
mod tar;
#[cfg(test)]
mod tests;

use std::{process::ExitCode, sync::Arc};

use serde::Deserialize;
use tokio::{
    net::TcpListener,
    signal::unix::{signal, SignalKind},
};

const CONFIG: &str = "/etc/botq-sink-registry/config.json";
const LISTEN: &str = "0.0.0.0:8080";

#[derive(Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The address of the registry, without credentials: http://HOST:PORT.
    pub address: String,
    /// The store with the jobs' files, as it appears in the URLs from the API: http://HOST:PORT. Files are never
    /// downloaded from anywhere else.
    pub store: String,
    /// The registry's name in image references: HOST:PORT.
    pub name: String,
    /// The maximum total size of one client's images, in bytes. Without it, one client can fill the registry.
    #[serde(default)]
    pub each: Option<u64>,
    /// The architecture of images that contain a disk. A node only pulls images for its own architecture.
    #[serde(default = "amd64")]
    pub architecture: String,
}

fn amd64() -> String {
    "amd64".into()
}

/// Why a file isn't stored: permanently or temporarily.
#[derive(Debug)]
pub enum Not {
    Refused(String),
    Trouble(String),
}

pub fn hex(sum: impl AsRef<[u8]>) -> String {
    sum.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

/// Formats an error of the HTTP client without its URL, because a URL of botq's store gives access to the file.
pub fn why(e: reqwest::Error) -> String {
    let e = e.without_url();
    let mut text = e.to_string();
    let mut why = std::error::Error::source(&e);
    while let Some(w) = why {
        text = format!("{text}: {w}");
        why = w.source();
    }
    text
}

async fn run() -> Result<std::convert::Infallible, String> {
    let text = std::fs::read(CONFIG).map_err(|e| format!("{CONFIG}: {e}"))?;
    let config: Config = serde_json::from_slice(&text).map_err(|e| format!("{CONFIG}: {e}"))?;
    let keeper = Arc::new(keep::Keeper::new(config)?);
    let listener = TcpListener::bind(LISTEN)
        .await
        .map_err(|e| format!("{LISTEN}: {e}"))?;
    eprintln!("botq-sink-registry: at {LISTEN}");
    // The kernel ignores signals to process 1 unless it handles them, so handle SIGTERM explicitly.
    let mut told = signal(SignalKind::terminate()).map_err(|e| e.to_string())?;
    tokio::select! {
        never = serve::serve(keeper, listener) => match never {},
        _ = told.recv() => Err("told to end".into()),
    }
}

#[tokio::main(worker_threads = 2)]
async fn main() -> ExitCode {
    if std::env::args().nth(1).is_some_and(|a| a == "--help") {
        println!(
            "botq-sink-registry: it takes no argument, reads {CONFIG}, and is heard at {LISTEN}."
        );
        return ExitCode::SUCCESS;
    }
    let Err(e) = run().await;
    eprintln!("botq-sink-registry: {e}");
    ExitCode::FAILURE
}
