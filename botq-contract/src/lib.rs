//! The library that botq's API, the program in a job's pod and the client share: the names and the
//! forms that they agree on. CONTRACT.md says it in words.
#![forbid(unsafe_code)]

pub mod ask;
pub mod door;
pub mod environment;
pub mod job;
pub mod parcel;
pub mod pod;
pub mod protocol;
pub mod sink;
pub mod store;
pub mod validate;

use crate::{
    ask::Asked,
    door::Made,
    protocol::{JobInfo, Source, State},
};
use serde::{Deserialize, Serialize};

/// A job's number.
pub type JobId = u64;

/// `in/job.json`: what the program in the pod is to do. The pod itself says nothing of it.
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
#[serde(deny_unknown_fields)]
pub struct Work {
    pub id: JobId,
    /// The program and its arguments.
    pub command: Vec<String>,
    /// `ask.json`, for that program to read, in a closed environment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asked: Option<Asked>,
    /// Whose files are in the tree, if it was asked with a commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<Source>,
    pub cpu_milli: u64,
    /// All that the pod has, in bytes.
    pub memory: u64,
    /// What it may write. The directory has BESIDE more, so that the program ends a job that is
    /// over this, and its log is kept: the kubelet would remove the pod with all that is in it.
    pub disk: u64,
    /// The program ends the job after so long.
    pub timeout_secs: u64,
}

/// `out/end.json`, written last. It was written in the job's pod, so the API takes it as a
/// stranger's word.
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
#[serde(deny_unknown_fields)]
pub struct End {
    /// The command's own. None if it has none: a signal ended it, or it never ran.
    pub exit_code: Option<i32>,
    pub timed_out: bool,
}

impl End {
    pub fn state(&self) -> State {
        match self {
            End {
                timed_out: true, ..
            } => State::TimedOut,
            End {
                exit_code: Some(0), ..
            } => State::Succeeded,
            End { .. } => State::Failed,
        }
    }
}

/// What the API knows of a job: an annotation of its Job while there is one, and
/// `record.json` in the store once it has ended.
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
#[serde(deny_unknown_fields)]
pub struct Record {
    /// The client that queued it. No other is told more of it than `Seen`.
    pub owner: String,
    /// The owner's name for the request: asked again with it, it is the same job.
    pub request: String,
    /// As the API answers it.
    pub job: JobInfo,
    /// The files that it made, once it has ended.
    pub made: Vec<Made>,
    /// The owner was listed under `hidden` in the configuration when the job was queued. Other clients see the job only
    /// as `OTHER`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub hidden: bool,
}
