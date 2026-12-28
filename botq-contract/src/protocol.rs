//! A job, as botq and those who ask it speak of one.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{door::plain, job::Job, JobId};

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

/// Something built before, for a job to use.
#[derive(Serialize, Deserialize, Debug, PartialEq, Eq, Clone)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Use {
    /// All that a job of the caller's own made, which succeeded.
    Job(JobId),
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
    /// What it waits for, as of this answer: queued, for its place; running, once it has passed, for room
    /// in the store. Not kept in its record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waits: Option<String>,
    /// What its owner had better know: as it is queued, in that one answer alone; and once it has ended,
    /// which older jobs went to make room for it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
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
    /// The one file that it has to leave, if it is one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    /// How many files it may leave, and how many bytes they have together.
    pub files: u32,
    pub out: u64,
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

/// What one build node has for jobs, and what the running ones there leave of it.
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct Node {
    pub name: String,
    pub capacity_cpu_milli: u64,
    pub capacity_memory: u64,
    pub free_cpu_milli: u64,
    pub free_memory: u64,
    pub running: u64,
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
                file,
                files: 0,
                out: 0,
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
