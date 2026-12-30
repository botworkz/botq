//! What the API asks of the cluster: `kubernetes` does it, and the tests have a stand-in.

use std::{future::Future, io, pin::Pin};

use botq_contract::{JobId, Record};
use serde::Deserialize;
use serde_json::Value;
use tokio::io::{AsyncRead, AsyncWrite};

/// Where a job's pod is.
#[derive(Debug, PartialEq, Clone)]
pub enum Pod {
    /// Not running yet, and why, if anybody said.
    Waits(Option<String>),
    /// Since when, in Unix seconds, and on which node.
    Runs(u64, Option<String>),
    /// It has ended or is gone, and what is known of it.
    Over(String),
}

/// A node that takes jobs, with what it has for all its pods.
#[derive(Deserialize, Debug, PartialEq, Clone)]
#[serde(deny_unknown_fields)]
pub struct Node {
    pub name: String,
    pub cpu_milli: u64,
    pub memory: u64,
}

/// A program that runs in a job's pod.
pub struct Exec {
    pub stdin: Pin<Box<dyn AsyncWrite + Send>>,
    pub stdout: Pin<Box<dyn AsyncRead + Send>>,
    /// Its exit code. An error is a connection that broke: the program may still run.
    pub code: Pin<Box<dyn Future<Output = io::Result<i32>> + Send>>,
}

pub trait Cluster: Send + Sync + 'static {
    /// False if there is a Job of that name, which may be this very one: an answer can be lost, and
    /// the call made again. An error doesn't say that there is none.
    fn create(&self, job: Value) -> impl Future<Output = io::Result<bool>> + Send;

    /// Whether the Job with this record's number is the one of its owner's request.
    fn has(&self, record: &Record) -> impl Future<Output = io::Result<bool>> + Send;

    /// The records on the Jobs that are there.
    fn jobs(&self) -> impl Future<Output = io::Result<Vec<Record>>> + Send;

    /// Releases the oldest suspended Jobs, as many as there is room for.
    fn release(&self) -> impl Future<Output = io::Result<()>> + Send;

    fn pod(&self, id: JobId) -> impl Future<Output = io::Result<Pod>> + Send;

    /// The build nodes that take a job now.
    fn nodes(&self) -> impl Future<Output = io::Result<Vec<Node>>> + Send;

    /// Returns the published totals of what other pods request, from the ConfigMap in this namespace, unparsed.
    fn others(&self, namespace: &str) -> impl Future<Output = io::Result<String>> + Send;

    /// `args` after the program's name.
    fn exec(&self, id: JobId, args: &[String]) -> impl Future<Output = io::Result<Exec>> + Send;

    /// The end of what the container itself has said: all there is of a pod that died.
    fn said(&self, id: JobId) -> impl Future<Output = io::Result<String>> + Send;

    /// Its pod too. One that isn't there is no error.
    fn delete(&self, id: JobId) -> impl Future<Output = io::Result<()>> + Send;
}
