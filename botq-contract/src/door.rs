//! What a client asks botq, and the answers: one line of JSON each way. After the answer to
//! `Fetch` come the file's bytes.
//!
//! The first line of a connection says which of two things it wants (see `wanted`): one request, or
//! a git push into one of botq's repositories. That line is compared as a whole and never
//! given to a shell.

use std::io::{BufRead, Read};

use serde::{Deserialize, Serialize};

use crate::job::Which;
use crate::protocol::{Capacity, JobInfo, Seen, Source, MAX_LINE, QUEUE_LINE};
use crate::sink::At;
use crate::JobId;

/// The version that a client writes. Any change to what is asked raises it: see CONTRACT.md.
pub const VERSION: u32 = 4;

/// The oldest version that the API accepts. It is at least one version behind the current one, because a client may be
/// a release behind.
const OLDEST: u32 = 1;

/// How an error begins that isn't the request's fault: the same request can be sent again.
pub const TROUBLE: &str = "botq's own trouble, ask again";

/// What one answer to `log` has at most, and what one line of it has.
pub const LOG_LINES: usize = 200;
pub const LOG_BYTES: usize = 64 * 1024;
pub const LINE_BYTES: usize = 2000;

/// The most that one push may bring.
pub const PUSH_BYTES: u64 = 512 << 20;

/// How many files of a job's are listed.
pub const LISTED: usize = 200;

#[derive(Serialize, Deserialize, Debug, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Envelope {
    pub v: u32,
    pub req: Ask,
}

#[derive(Serialize, Deserialize, Debug, PartialEq)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Ask {
    Queue(Queue),
    Status {
        id: JobId,
    },
    Cancel {
        id: JobId,
    },
    List,
    Capacity,
    /// Lines `from` on, counted from 1, or without it the last ones; with `search`, of
    /// those that have the text.
    Log {
        id: JobId,
        from: Option<u64>,
        lines: Option<usize>,
        search: Option<String>,
    },
    /// Returns when the job has finished. With `sent`, returns once its output files have been sent to their sink as
    /// well, or can't be.
    Wait {
        id: JobId,
        #[serde(default)]
        sent: bool,
    },
    /// The files that an ended job made and that were kept.
    Made {
        id: JobId,
    },
    /// One of them: after the answer's line come its bytes, as many as that says.
    Fetch {
        id: JobId,
        path: String,
    },
    /// Deletes a finished job before it expires.
    Drop {
        id: JobId,
        /// Delete only the output files. The job, its log and the files' checksums are kept until the job expires.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        files: bool,
    },
    /// Keeps a finished job's output files for a day from now, even if the store is full, but not beyond the days that
    /// all files are kept. Can be repeated.
    Keep {
        id: JobId,
    },
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
#[serde(deny_unknown_fields)]
pub struct Queue {
    /// The commit whose files the job has. A whole job needs none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<Source>,
    /// The caller's name for this request: asked again with it, it is the same job.
    pub request: String,
    pub job: Which,
    /// What it is, in a few words. Every client is shown them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// The issue that it is for. Every client is shown it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issue: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, PartialEq)]
pub struct Line {
    pub n: u64,
    pub text: String,
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Default)]
pub struct Listing {
    pub files: Vec<Made>,
    /// Directories whose files aren't listed: they can't be read, or lie too deep.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unread: Vec<String>,
    /// There are more than are listed.
    pub more: bool,
}

/// A file that a job made.
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct Made {
    pub path: String,
    pub size: u64,
    /// `None` in records written before checksums were stored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    /// Where the file is in the job's sink, once it has been sent.
    #[serde(default, flatten, skip_serializing_if = "Option::is_none")]
    pub at: Option<At>,
}

#[derive(Serialize, Deserialize, Debug, PartialEq)]
#[serde(tag = "r", rename_all = "snake_case")]
pub enum Answer {
    Queued(JobInfo),
    Job(JobInfo),
    Jobs {
        jobs: Vec<JobInfo>,
        others: Vec<Seen>,
    },
    Capacity(Capacity),
    Cancelled {
        id: JobId,
    },
    Log {
        lines: Vec<Line>,
        /// How many lines the log has, and how many of them match the search.
        total: u64,
        found: u64,
        /// The job has ended, and this is of its whole log.
        done: bool,
    },
    Made(Listing),
    File {
        size: u64,
    },
    /// The job's files are gone, and they had this many bytes.
    Dropped {
        id: JobId,
        freed: u64,
    },
    Error {
        message: String,
    },
}

impl Answer {
    /// Converts the answer for a client of version `v`. Clients of version 1 reject the whole answer if the job in
    /// `ran` has an unknown field, so `ran` is left out for such a job.
    pub fn to_version(mut self, v: u32) -> Answer {
        if let Answer::Queued(j) | Answer::Job(j) = &mut self {
            j.ran = j.ran.take().filter(|r| v > 1 || r.job.is_of_version_1());
        }
        self
    }
}

/// The two first lines that a client may send: this one, with one request after it, and a push, for
/// which git puts the repository's name behind it, in quotes.
pub const ASK: &str = "botq-door ask";
pub const PUSH: &str = "botq-door git-receive-pack";

/// What a connection is for.
#[derive(Debug, PartialEq)]
pub enum Wanted {
    Ask,
    Push(String),
}

/// By a connection's first line, without the line's end. It is compared whole, and a push is only for
/// one of `repos`.
pub fn wanted(line: &str, repos: &[String]) -> Result<Wanted, String> {
    if line == ASK {
        return Ok(Wanted::Ask);
    }
    let name = line
        .strip_prefix(PUSH)
        .and_then(|n| n.strip_prefix(" '"))
        .and_then(|n| n.strip_suffix('\''));
    match name {
        Some(n) if repos.iter().any(|r| r == n) => Ok(Wanted::Push(n.into())),
        // Don't list the repositories: a name could reveal what a hidden client works on.
        Some(_) => Err("no such repository here".into()),
        None => Err("this takes a request or a git push, and nothing else".into()),
    }
}

/// Text as a terminal may show it: no control characters, colours left out whole.
pub fn plain(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut it = s.chars().peekable();
    while let Some(c) = it.next() {
        if c == '\u{1b}' {
            if it.next_if_eq(&'[').is_some() {
                while it.next().is_some_and(|c| !('@'..='~').contains(&c)) {}
            }
        } else if c == '\t' {
            out.push(' ');
        } else if !c.is_control() {
            out.push(c);
        }
    }
    if out.len() > LINE_BYTES {
        let mut at = LINE_BYTES;
        while !out.is_char_boundary(at) {
            at -= 1;
        }
        let left = out.len() - at;
        out.truncate(at);
        out.push_str(&format!(" [{left} bytes more]"));
    }
    out
}

/// The part of a log that was asked for, taken line by line as it is read.
pub struct Part {
    from: Option<u64>,
    lines: usize,
    search: Option<String>,
    kept: std::collections::VecDeque<Line>,
    bytes: usize,
    full: bool,
    total: u64,
    found: u64,
}

impl Part {
    pub fn new(from: Option<u64>, lines: Option<usize>, search: Option<String>) -> Self {
        Part {
            from,
            lines: lines.unwrap_or(50).clamp(1, LOG_LINES),
            search,
            kept: Default::default(),
            bytes: 0,
            full: false,
            total: 0,
            found: 0,
        }
    }

    pub fn answer(self, done: bool) -> Answer {
        Answer::Log {
            lines: self.kept.into(),
            total: self.total,
            found: self.found,
            done,
        }
    }

    pub fn take(&mut self, line: &str) {
        self.total += 1;
        let text = plain(line);
        if self.search.as_ref().is_some_and(|s| !text.contains(s)) {
            return;
        }
        self.found += 1;
        if self.full || self.from.is_some_and(|f| self.total < f) {
            return;
        }
        self.bytes += text.len();
        self.kept.push_back(Line {
            n: self.total,
            text,
        });
        while self.kept.len() > self.lines || self.bytes > LOG_BYTES {
            // From a line on, the first ones are wanted; without it, the last.
            let out = if self.from.is_some() {
                self.full = true;
                self.kept.pop_back()
            } else {
                self.kept.pop_front()
            };
            self.bytes -= out.map_or(0, |l| l.text.len());
        }
    }
}

/// Why a push isn't taken, as git's client reads it: an ERR in a pkt-line.
pub fn refusal(why: &str) -> String {
    let said = format!("ERR botq-door: {}\n", plain(why));
    format!("{:04x}{said}", said.len() + 4)
}

/// Whether a request of version `v` is taken by who takes `oldest` to `newest`.
fn taken(v: u32, oldest: u32, newest: u32) -> Result<(), String> {
    if v > newest {
        Err(format!(
            "this client is newer than botq's API: it asks in version {v}, and the API takes {newest} at the most. \
             The API is updated first"
        ))
    } else if v < oldest {
        Err(format!(
            "this client is too old for botq's API: it asks in version {v}, and the API takes {oldest} or later. \
             Update the client"
        ))
    } else {
        Ok(())
    }
}

/// Reads one request, in this version or an older supported one. Convert the answer to the same version with
/// `Answer::to_version`.
pub fn read(r: &mut impl BufRead) -> Result<Envelope, String> {
    let mut line = Vec::new();
    r.take(QUEUE_LINE as u64 + 1)
        .read_until(b'\n', &mut line)
        .map_err(|e| format!("can't read the request: {e}"))?;
    let long = || Err("the request is too long".into());
    if line.len() > QUEUE_LINE {
        return long();
    }
    #[derive(Deserialize)]
    struct V {
        v: u32,
    }
    let bad = |e: serde_json::Error| format!("bad request: {e}");
    let v: V = serde_json::from_slice(&line).map_err(bad)?;
    taken(v.v, OLDEST, VERSION)?;
    let asked: Envelope = serde_json::from_slice(&line).map_err(bad)?;
    match asked.req {
        Ask::Queue(_) => Ok(asked),
        _ if line.len() > MAX_LINE => long(),
        _ => Ok(asked),
    }
}

pub fn request(req: Ask) -> String {
    let mut s = serde_json::to_string(&Envelope { v: VERSION, req }).expect("a request serialises");
    s.push('\n');
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_two_lines_are_let_in() {
        let repos = ["one".to_string(), "two".to_string()];
        let w = |line| wanted(line, &repos);
        assert_eq!(w(ASK), Ok(Wanted::Ask));
        assert_eq!(
            w("botq-door git-receive-pack 'two'"),
            Ok(Wanted::Push("two".into()))
        );
        for bad in [
            "",
            "bash",
            "botq-door",
            "botq-door ask ",
            "botq-door ask; id",
            "botq-door git-receive-pack two",
            "botq-door git-receive-pack '../two'",
            "botq-door git-receive-pack 'two'; id",
            "botq-door git-receive-pack 'two' 'x'",
            "botq-door git-receive-pack '/srv/two.git'",
            "botq-door git-receive-pack '",
            "botq-door git-receive-pack ''",
            "botq-door git-upload-pack 'two'",
            "git-receive-pack 'two'",
        ] {
            assert!(w(bad).is_err(), "{bad:?}");
        }
    }

    /// Every request there is, by version, one on a line. A version's file stays as it is once it was released.
    const ASKED: [&str; 4] = [
        include_str!("door-1.jsonl"),
        include_str!("door-2.jsonl"),
        include_str!("door-3.jsonl"),
        include_str!("door-4.jsonl"),
    ];

    #[test]
    fn accepts_older_versions() {
        assert_eq!(ASKED.len(), VERSION as usize, "a file for each version");
        const { assert!(OLDEST < VERSION) };
        for v in OLDEST..=VERSION {
            for line in ASKED[v as usize - 1].lines() {
                let read = read(&mut line.as_bytes()).unwrap_or_else(|e| panic!("{e}: {line}"));
                assert_eq!(read.v, v);
                let ask = read.req;
                // This version's are what a client writes today: another form is another version.
                if v == VERSION {
                    let json =
                        |s: &str| serde_json::from_str::<serde_json::Value>(s).expect("JSON");
                    assert_eq!(json(&request(ask)), json(line));
                }
            }
        }
    }

    #[test]
    fn a_version_out_of_reach_is_refused_with_what_to_do() {
        assert_eq!((taken(2, 2, 3), taken(3, 2, 3)), (Ok(()), Ok(())));
        assert!(taken(1, 2, 3)
            .expect_err("refused")
            .contains("Update the client"));
        assert!(taken(4, 2, 3)
            .expect_err("refused")
            .contains("The API is updated first"));
        // Said before a field that this API doesn't know is stumbled on.
        let newer = format!(r#"{{"v":{},"req":{{"op":"list","new":1}}}}"#, VERSION + 1);
        assert!(read(&mut newer.as_bytes())
            .expect_err("refused")
            .contains("newer"));
    }

    #[test]
    fn new_job_fields_are_hidden_from_version_1() {
        let sum = "0".repeat(64);
        let answer = |job: serde_json::Value| -> Answer {
            let ran = serde_json::json!({"job": job, "image": "a", "files": 1, "out": 1});
            serde_json::from_value(serde_json::json!({"r": "job", "id": 1, "where": "a", "runs": "b", "ran": ran,
                "state": "queued", "cpu_milli": 1, "memory": 1, "disk": 1, "duration_secs": 1, "queued_at": 1}))
            .expect("an answer")
        };
        let whole = |a: Answer| matches!(a, Answer::Job(j) if j.ran.is_some());
        let old = serde_json::json!({"where": "a", "run": ["b"], "uses": {"c": {"job": 1}}, "out": {"files": 1}});
        assert!(whole(answer(old).to_version(1)));
        for new in [
            serde_json::json!({"where": "a", "run": ["b"], "out": {"files": 1, "to": "none"}}),
            serde_json::json!({"where": "a", "run": ["b"], "uses": {"c": {"sha256": sum}}}),
            serde_json::json!({"where": "a", "run": ["b"], "uses": {"c": {"image": "d"}}}),
        ] {
            assert!(!whole(answer(new.clone()).to_version(1)), "{new}");
            assert!(whole(answer(new).to_version(2)));
        }
    }

    #[test]
    fn only_a_job_may_be_long() {
        let long = "a".repeat(MAX_LINE);
        let of = |text: &str| {
            let run = serde_json::json!({"where": "plain", "run": ["a", text]});
            let req = serde_json::json!({"op": "queue", "request": "request-1", "job": run});
            serde_json::json!({"v": VERSION, "req": req}).to_string()
        };
        let read_long = read(&mut of(&long).as_bytes()).expect("a job may");
        assert!(matches!(read_long.req, Ask::Queue(_)));
        let longer = of(&long.repeat(4));
        assert!(read(&mut longer.as_bytes()).is_err_and(|e| e.contains("too long")));
        let path = Ask::Fetch { id: 1, path: long };
        assert!(read(&mut request(path).as_bytes()).is_err_and(|e| e.contains("too long")));
    }

    #[test]
    fn a_line_is_plain() {
        assert_eq!(plain("\u{1b}[1;32mok\u{1b}[0m\tdone\u{7}\r"), "ok done");
        assert_eq!(plain("\u{1b}]0;title"), "]0;title");
        assert_eq!(plain("\u{1b}["), "");
        let long = plain(&"é".repeat(LINE_BYTES));
        assert!(long.len() < LINE_BYTES + 30 && long.ends_with("bytes more]"));
    }

    fn part(p: Part, lines: u64) -> (Vec<u64>, u64, u64) {
        let mut p = p;
        (1..=lines).for_each(|i| p.take(&format!("line {i}")));
        (p.kept.iter().map(|l| l.n).collect(), p.total, p.found)
    }

    #[test]
    fn a_part_of_a_log() {
        assert_eq!(part(Part::new(None, Some(2), None), 9), (vec![8, 9], 9, 9));
        assert_eq!(
            part(Part::new(Some(3), Some(2), None), 9),
            (vec![3, 4], 9, 9)
        );
        let s = |f| Part::new(f, Some(2), Some("1".into()));
        assert_eq!(part(s(None), 12), (vec![11, 12], 12, 4));
        assert_eq!(part(s(Some(2)), 12), (vec![10, 11], 12, 4));
        // No more than its limits, whatever is asked.
        let (l, ..) = part(Part::new(None, Some(9999), None), 999);
        assert_eq!(l.len(), LOG_LINES);
        let mut p = Part::new(None, Some(200), None);
        (0..100).for_each(|_| p.take(&"x".repeat(5000)));
        assert!(
            p.bytes <= LOG_BYTES && p.kept.len() > 20 && p.kept.back().map(|l| l.n) == Some(100)
        );
    }
}
