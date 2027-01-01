//! A job, as botq and those who ask it speak of one.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{
    door::plain,
    job::Job,
    sink::{Sent, To},
    JobId,
};

/// A request longer than this is refused, but for one that queues a job, which may be a whole one.
pub const MAX_LINE: usize = 64 * 1024;
/// And that one is refused if it is longer than this. No request is read any further.
pub const QUEUE_LINE: usize = 256 * 1024;

/// A commit of a repository that botq knows.
#[derive(Serialize, Deserialize, Debug, PartialEq, Eq, Clone)]
#[serde(deny_unknown_fields)]
pub struct Source {
    pub repo: String,
    /// In full: 40 hex digits.
    pub commit: String,
}

/// Existing files for a job to use.
#[derive(Serialize, Deserialize, Debug, PartialEq, Eq, Clone)]
#[serde(try_from = "Used", into = "Used")]
pub enum Use {
    /// All that a job of the caller's own made, which succeeded.
    Job(JobId),
    /// A file in a sink, from any client.
    Kept(Kept),
    /// HOST/NAME@sha256:DIGEST, from a place that the environment lists. It is mounted read-only under `pod::IMAGES`.
    /// The node pulls it, so the job needs no access to the registry.
    Image(String),
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Eq, Clone)]
pub struct Kept {
    pub sha256: String,
    /// The sink. `None` in a request means the default sink of the configuration.
    pub from: Option<String>,
    /// The file's name in the job's directory for it.
    pub path: String,
    /// Set when the job is queued.
    #[serde(default)]
    pub size: u64,
}

/// The default name of a file from a sink.
const FILE: &str = "file";

/// The serialized form of `Use`: `{"job": 4}`, `{"sha256": SUM, "from": SINK, "path": PATH}`, or `{"image": NAME}`.
#[derive(Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct Used {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    job: Option<JobId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    from: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    image: Option<String>,
}

impl TryFrom<Used> for Use {
    type Error = String;
    fn try_from(u: Used) -> Result<Use, String> {
        match u {
            Used {
                job: Some(id),
                sha256: None,
                from: None,
                path: None,
                image: None,
            } => Ok(Use::Job(id)),
            Used {
                job: None,
                sha256: Some(sha256),
                from,
                path,
                image: None,
            } => Ok(Use::Kept(Kept {
                sha256,
                from,
                path: path.unwrap_or(FILE.into()),
                size: 0,
            })),
            Used {
                job: None,
                sha256: None,
                from: None,
                path: None,
                image: Some(name),
            } => Ok(Use::Image(name)),
            _ => Err("a job uses either a `job`, a file by its `sha256`, or an `image`".into()),
        }
    }
}

impl From<Use> for Used {
    fn from(u: Use) -> Used {
        match u {
            Use::Job(id) => Used {
                job: Some(id),
                ..Used::default()
            },
            Use::Kept(k) => Used {
                sha256: Some(k.sha256),
                from: k.from,
                path: Some(k.path).filter(|p| p != FILE),
                ..Used::default()
            },
            Use::Image(name) => Used {
                image: Some(name),
                ..Used::default()
            },
        }
    }
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone, Copy)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Queued,
    Running,
    Succeeded,
    Failed,
    TimedOut,
    Cancelled,
}

impl State {
    pub fn is_done(self) -> bool {
        !matches!(self, State::Queued | State::Running)
    }
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct JobInfo {
    pub id: JobId,
    /// The environment that it runs in.
    #[serde(rename = "where")]
    pub on: String,
    /// Its name in its commit's file, if it is one of those.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub named: Option<String>,
    /// Its command, or what it asks, in a line that may be cut short: `ran` has it whole.
    pub runs: String,
    /// Its owner's to see, and nobody else's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<Source>,
    /// The whole job. Not in a list.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ran: Option<Box<Ran>>,
    /// What it is, in its owner's words, which others are shown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// The issue it is for, which others are shown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issue: Option<String>,
    pub state: State,
    pub cpu_milli: u64,
    pub memory: u64,
    pub disk: u64,
    pub duration_secs: u64,
    /// Unix seconds.
    pub queued_at: u64,
    pub started_at: Option<u64>,
    pub finished_at: Option<u64>,
    pub exit_code: Option<i32>,
    /// The build node that it runs or ran on, once that is known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<String>,
    /// The job's owner. Set only in answers to read-only clients, because other clients only see details of their own
    /// jobs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    /// Why the job waits, such as `2 jobs before it`. A queued job waits for its place in the queue. A running job
    /// whose command has succeeded waits for room in the store. This is not stored in the job's record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waits: Option<String>,
    /// The sink that the output files are sent to, and the progress. `None` if there is no sink, or if the job hasn't
    /// succeeded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sent: Option<Sent>,
    /// A message for the client. When the job is queued, only that one answer has it. After the job has finished, it
    /// says why there is no exit code, or whose files were deleted to make room.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// The client asked to keep the files until this time, in Unix seconds, even if the store is full.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keeps: Option<u64>,
    /// When its files were deleted early, in Unix seconds: by the client, or to make room for another job. The log and
    /// the checksums are kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub emptied: Option<u64>,
}

/// A job as it runs, with all that it left to its environment. "Passed" says nothing without it.
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct Ran {
    /// As it was said, in the commit's file or in the call.
    pub job: Job,
    /// NAME@sha256:DIGEST.
    pub image: String,
    /// The operator's command, if the environment is closed. Else the job's own ran.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub run: Vec<String>,
    /// The earlier jobs whose files it has, by the names of their directories: from its `uses`, or from what it asks.
    /// Kept here, as which fields are jobs is only said by the environment, and that may be another one tomorrow.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub uses: BTreeMap<String, JobId>,
    /// Files that the job uses from sinks, by the names of their directories.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub kept: BTreeMap<String, Kept>,
    /// Images that the job mounts, by the names of their directories.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub mounts: BTreeMap<String, String>,
    /// The one file that it has to leave, if it is one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    /// How many files it may leave, and how many bytes they have together.
    pub files: u32,
    pub out: u64,
    /// The sink that the output files are sent to, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<Place>,
}

/// The sink for a job's output files, resolved when the job is queued.
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct Place {
    pub to: To,
    /// The job didn't choose the sink, so the operator's limits for default sinks apply.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub usual: bool,
}

/// The most that `runs` has, in bytes.
const RUNS: usize = 200;

impl Ran {
    pub fn command(&self) -> &[String] {
        match self.run.is_empty() {
            true => &self.job.run,
            false => &self.run,
        }
    }

    /// For `JobInfo::runs`: as it could be typed, if its words are plain ones.
    pub fn line(&self) -> String {
        let quoted = |w: &String| match w.is_empty() || w.contains(|c: char| !c.is_ascii_graphic())
        {
            true => format!("{w:?}"),
            false => w.clone(),
        };
        let mut line = match &self.job.ask {
            Some(a) => format!("asked: {}", a.way),
            None => {
                let words = self.job.run.iter().take(RUNS);
                let words = words.map(|w| quoted(&w.chars().take(RUNS).collect()));
                plain(&words.collect::<Vec<_>>().join(" "))
            }
        };
        if line.len() > RUNS {
            let mut at = RUNS;
            while !line.is_char_boundary(at) {
                at -= 1;
            }
            line.truncate(at);
            line.push_str(" ...");
        }
        line
    }
}

/// What another client's job is called if it has no issue.
pub const OTHER: &str = "other work";
/// Shown instead of the owner's name if the owner is hidden.
pub const ANOTHER: &str = "another";

/// Another client's job that hasn't ended, as `list` shows it to everyone: who runs what, and since
/// when. Its commit, its log and its files stay its owner's.
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct Seen {
    pub id: JobId,
    pub owner: String,
    #[serde(rename = "where")]
    pub on: String,
    /// The issue that its owner gave for it, or else OTHER.
    pub issue: String,
    /// What it is, in its owner's words, if they gave any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub state: State,
    /// What it asks for, in bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<u64>,
    /// Unix seconds: when it started, or was queued if it hasn't.
    pub since: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<String>,
    /// Queued: what it waits for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waits: Option<String>,
}

/// An amount of CPU, memory and disk.
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone, Copy, Default)]
pub struct Amount {
    pub cpu_milli: u64,
    pub memory: u64,
    pub disk: u64,
}

/// What one build node has for jobs, and what the running ones there leave of it.
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct Node {
    pub name: String,
    pub capacity_cpu_milli: u64,
    pub capacity_memory: u64,
    pub free_cpu_milli: u64,
    pub free_memory: u64,
    pub running: u64,
    /// Resources of the running jobs on the node. Set only if the API is configured to report other pods' requests.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jobs: Option<Amount>,
    /// The node's total allocatable resources. If `jobs` is set and this or `others` is not, the value is currently
    /// unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub whole: Option<Amount>,
    /// The total requests of all other pods on the node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub others: Option<Amount>,
}

/// What the build nodes have for jobs, what the running ones were given of it, and the rest.
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone, Default)]
pub struct Capacity {
    pub capacity_cpu_milli: u64,
    pub capacity_memory: u64,
    pub committed_cpu_milli: u64,
    pub committed_memory: u64,
    pub free_cpu_milli: u64,
    pub free_memory: u64,
    pub running: u64,
    pub queued: u64,
    /// Each by itself: a job has to fit on one.
    #[serde(default)]
    pub nodes: Vec<Node>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn states() {
        assert!(!State::Queued.is_done() && !State::Running.is_done());
        assert!(State::TimedOut.is_done() && State::Cancelled.is_done());
    }

    #[test]
    fn a_command_in_a_line() {
        let line = |run: &[&str]| {
            let job = serde_json::json!({"where": "plain", "run": run});
            let job = serde_json::from_value(job).expect("a job");
            let (image, run, file) = (String::new(), Vec::new(), None);
            Ran {
                job,
                image,
                run,
                uses: BTreeMap::new(),
                kept: BTreeMap::new(),
                mounts: BTreeMap::new(),
                file,
                files: 0,
                out: 0,
                to: None,
            }
            .line()
        };
        assert_eq!(line(&["cargo", "test", "--locked"]), "cargo test --locked");
        assert_eq!(
            line(&["sh", "-c", "a\n\u{1b}[1mb", ""]),
            r#"sh -c "a\n\u{1b}[1mb" """#
        );
        let long = line(&["a", &"é".repeat(5000)]);
        assert!(long.len() < 210 && long.ends_with(" ..."), "{long}");
    }
}
