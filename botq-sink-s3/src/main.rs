#![forbid(unsafe_code)]
//! `botq-sink-s3`: a sink for botq that stores files in an S3 bucket. The only argument is `--help`.

mod keep;
mod s3;
mod serve;
#[cfg(test)]
mod tests;

use std::{process::ExitCode, sync::Arc};

use serde::Deserialize;
use tokio::{
    net::TcpListener,
    signal::unix::{signal, SignalKind},
};

const CONFIG: &str = "/etc/botq-sink-s3/config.json";
const KEY: &str = "/run/secrets/store/key";
const LISTEN: &str = "0.0.0.0:8080";

#[derive(Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// botq's store, which has the jobs' files: http://HOST:PORT, as it appears in the URLs from the API. Files are never
    /// downloaded from anywhere else.
    pub store: String,
    /// The store where this sink keeps the files: http://HOST:PORT.
    pub address: String,
    pub region: String,
    /// A bucket that is only used by this sink. Other files in it are ignored.
    pub bucket: String,
    /// How long a file is kept after it was last sent or used. The bucket's lifecycle rule deletes the files, and must
    /// use the same number of days.
    pub days: u64,
    /// The maximum total size of one client's files, in bytes. Without it, one client can fill the bucket.
    #[serde(default)]
    pub each: Option<u64>,
}

async fn run() -> Result<std::convert::Infallible, String> {
    let text = std::fs::read(CONFIG).map_err(|e| format!("{CONFIG}: {e}"))?;
    let config: Config = serde_json::from_slice(&text).map_err(|e| format!("{CONFIG}: {e}"))?;
    let key = std::fs::read_to_string(KEY).map_err(|e| format!("{KEY}: {e}"))?;
    let store = s3::S3::new(&config, &key)?;
    let keeper = Arc::new(keep::Keeper::new(config, store)?);
    let listener = TcpListener::bind(LISTEN)
        .await
        .map_err(|e| format!("{LISTEN}: {e}"))?;
    eprintln!("botq-sink-s3: at {LISTEN}");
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
        println!("botq-sink-s3: it takes no argument, reads {CONFIG} and the store's key from {KEY}, and is heard at {LISTEN}.");
        return ExitCode::SUCCESS;
    }
    let Err(e) = run().await;
    eprintln!("botq-sink-s3: {e}");
    ExitCode::FAILURE
}
