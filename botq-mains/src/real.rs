//! The connection to botq, using the client library.

use std::{
    io::{self, Read},
    path::Path,
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use botq_client::{
    api::{Api, Fault, Fetched, Stop},
    commit,
};
use botq_contract::{
    door::{Answer, Ask, Queue, LOG_LINES},
    job::Which,
    protocol::{JobInfo, Source},
    JobId,
};

use crate::rounds::{Asks, Botq, Fails};

/// How long botq can be unreachable while waiting for a job, and the interval between attempts.
const AWAY: Duration = Duration::from_secs(1800);
const TRY: Duration = Duration::from_secs(10);
/// How long the record of a build job is kept after its files were deleted, in seconds. The checksum in it is needed
/// when the image is deployed.
const OLD: u64 = 24 * 3600;

pub struct Real {
    pub api: Api,
    /// The issue that is shown with its jobs, if any.
    pub issue: Option<String>,
}

fn other(e: impl ToString) -> io::Error {
    io::Error::other(e.to_string())
}

impl Real {
    /// The finished jobs of a repository, each with its commit.
    fn ended(&self, repo: &str, which: impl Fn(&JobInfo) -> bool) -> Vec<(JobId, String)> {
        // If this fails, the next round deletes them.
        let Ok(Answer::Jobs { jobs, .. }) = self.api.ask(Ask::List) else {
            return Vec::new();
        };
        let ended = jobs.into_iter().filter(|j| j.state.is_done() && which(j));
        let of = ended.filter_map(|j| Some((j.id, j.source.filter(|s| s.repo == repo)?.commit)));
        of.collect()
    }
}

impl Botq for Real {
    fn push(&self, git: &Path, repo: &str, commit: &str) -> Result<(), String> {
        let source = Source {
            repo: repo.into(),
            commit: commit.into(),
        };
        commit::push(&self.api.address, git, &source)
    }

    fn queue(&self, asks: Asks) -> Result<JobId, Fails> {
        let queue = Queue {
            source: Some(Source {
                repo: asks.repo,
                commit: asks.commit,
            }),
            request: asks.request,
            job: Which::Whole(Box::new(asks.job)),
            name: Some(asks.name),
            issue: self.issue.clone(),
        };
        match self.api.queue(queue) {
            Ok(Answer::Queued(job)) => Ok(job.id),
            Ok(_) => Err(Fails::Away("an unexpected answer".into())),
            Err(e @ Fault::Refused(_)) => Err(Fails::Refused(e.to_string())),
            Err(e) => Err(Fails::Away(e.to_string())),
        }
    }

    fn wait(&self, id: JobId) -> Result<JobInfo, String> {
        let ended = self.api.wait(id, false, AWAY, TRY, &Stop::default());
        ended
            .map_err(|e| e.to_string())?
            .ok_or("not waiting anymore".into())
    }

    fn forget(&self, id: JobId, files: bool) {
        // If this fails, botq deletes them itself after some days.
        let _ = self.api.ask(Ask::Drop { id, files });
    }

    fn left(&self, repo: &str) -> Vec<(JobId, String)> {
        self.ended(repo, |j| j.emptied.is_none())
    }

    fn old(&self, repo: &str) -> Vec<(JobId, String)> {
        let since = SystemTime::now().duration_since(UNIX_EPOCH);
        let before = since.map_or(0, |s| s.as_secs()).saturating_sub(OLD);
        self.ended(repo, |j| j.emptied.is_some_and(|t| t < before))
    }

    fn keep(&self, id: JobId) {
        // An older botq doesn't support this. It also doesn't delete files early, so nothing is lost.
        let _ = self.api.ask(Ask::Keep { id });
    }

    fn log(&self, id: JobId) -> io::Result<Box<dyn Read + Send>> {
        let api = Api {
            address: self.api.address.clone(),
            patience: self.api.patience,
        };
        Ok(Box::new(Log {
            api,
            id,
            from: 1,
            part: io::Cursor::default(),
        }))
    }

    fn file(&self, id: JobId, path: &str) -> io::Result<Box<dyn Read + Send>> {
        let api = Api {
            address: self.api.address.clone(),
            patience: self.api.patience,
        };
        let (from, to) = io::pipe()?;
        let path = path.to_string();
        let gets = thread::spawn(move || {
            api.fetch(id, path, to).map(drop).map_err(|e| match e {
                // The file doesn't exist in botq, and never will.
                Fetched::Asked(e @ Fault::Refused(_)) => {
                    io::Error::new(io::ErrorKind::NotFound, e.to_string())
                }
                Fetched::Asked(e) => other(e),
                Fetched::Here(e) => other(e),
            })
        });
        Ok(Box::new(File {
            from,
            gets: Some(gets),
        }))
    }
}

/// A job's log, fetched in parts as it is read.
struct Log {
    api: Api,
    id: JobId,
    from: u64,
    part: io::Cursor<Vec<u8>>,
}

impl Read for Log {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.part.read(buf)?;
        if n > 0 || buf.is_empty() {
            return Ok(n);
        }
        let ask = Ask::Log {
            id: self.id,
            from: Some(self.from),
            lines: Some(LOG_LINES),
            search: None,
        };
        let Answer::Log { lines, .. } = self.api.ask(ask).map_err(other)? else {
            return Err(other("an unexpected answer"));
        };
        let Some(last) = lines.last() else {
            return Ok(0);
        };
        self.from = last.n + 1;
        let text: String = lines.iter().map(|l| format!("{}\n", l.text)).collect();
        self.part = io::Cursor::new(text.into_bytes());
        self.part.read(buf)
    }
}

/// A job's file. Only reports the end of the file if all of it was received. Otherwise a truncated file would look
/// complete.
struct File {
    from: io::PipeReader,
    gets: Option<thread::JoinHandle<io::Result<()>>>,
}

impl Read for File {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.from.read(buf)?;
        if n == 0 && !buf.is_empty() {
            if let Some(gets) = self.gets.take() {
                gets.join().map_err(|_| other("a thread panicked"))??;
            }
        }
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        io::{BufRead, BufReader, Write},
        os::unix::net::UnixListener,
    };

    use botq_client::api::Address;
    use botq_contract::door::{Envelope, Line};

    use super::*;

    /// An API that gives this answer to each request.
    fn api(answers: fn(Ask) -> (Answer, &'static [u8])) -> (tempfile::TempDir, Real) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("door");
        let listener = UnixListener::bind(&path).unwrap();
        thread::spawn(move || {
            for s in listener.incoming() {
                let s = s.unwrap();
                let mut lines = BufReader::new(&s).lines();
                lines.next().unwrap().unwrap();
                let asked = lines.next().unwrap().unwrap();
                let asked: Envelope = serde_json::from_str(&asked).unwrap();
                let (answer, bytes) = answers(asked.req);
                let line = serde_json::to_string(&answer).unwrap();
                (&s).write_all(format!("{line}\n").as_bytes()).unwrap();
                (&s).write_all(bytes).unwrap();
            }
        });
        let api = Api {
            address: Address::Socket(path),
            patience: Duration::from_secs(10),
        };
        (dir, Real { api, issue: None })
    }

    fn read(from: io::Result<Box<dyn Read + Send>>) -> io::Result<String> {
        let mut text = String::new();
        from?.read_to_string(&mut text)?;
        Ok(text)
    }

    #[test]
    fn truncated_file_is_an_error() {
        let (_dir, real) = api(|ask| match ask {
            Ask::Fetch { id: 1, .. } => (Answer::File { size: 5 }, b"whole"),
            Ask::Fetch { id: 2, .. } => (Answer::File { size: 9 }, b"whole"),
            _ => (
                Answer::Error {
                    message: "no such file".into(),
                },
                b"",
            ),
        });
        assert_eq!(read(real.file(1, "a")).unwrap(), "whole");
        assert!(read(real.file(2, "a")).is_err());
        let why = read(real.file(3, "a")).unwrap_err();
        assert_eq!(why.kind(), io::ErrorKind::NotFound);
        assert_eq!(why.to_string(), "no such file");
        let cut = read(real.file(2, "a")).unwrap_err();
        assert_eq!(cut.kind(), io::ErrorKind::Other);
    }

    #[test]
    fn record_expires_a_day_after_its_files() {
        let (_dir, real) = api(|_| {
            let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
            let ago = |hours: u64| now.as_secs() - hours * 3600;
            let job = |id: u32, repo: &str, state: &str, emptied: Option<u64>| {
                let job = serde_json::json!({
                    "id": id, "where": "image", "runs": "make", "state": state, "cpu_milli": 1, "memory": 1, "disk": 1,
                    "duration_secs": 1, "queued_at": 1, "started_at": 1, "finished_at": 2, "exit_code": 0,
                    "source": {"repo": repo, "commit": "c"}, "emptied": emptied,
                });
                serde_json::from_value(job).unwrap()
            };
            let jobs = vec![
                job(1, "r", "succeeded", None),
                job(2, "r", "succeeded", Some(ago(23))),
                job(3, "r", "succeeded", Some(ago(25))),
                job(4, "other", "succeeded", Some(ago(25))),
                job(5, "r", "running", None),
            ];
            let others = vec![];
            (Answer::Jobs { jobs, others }, b"")
        });
        assert_eq!(real.left("r"), [(1, "c".to_string())]);
        assert_eq!(real.old("r"), [(3, "c".to_string())]);
    }

    #[test]
    fn fetches_complete_log() {
        let (_dir, real) = api(|ask| {
            let Ask::Log { from, .. } = ask else {
                panic!("{ask:?}");
            };
            let from = from.unwrap();
            let lines = (from..=450).take(200).map(|n| Line {
                n,
                text: n.to_string(),
            });
            let answer = Answer::Log {
                lines: lines.collect(),
                total: 450,
                found: 450,
                done: true,
            };
            (answer, b"")
        });
        let all = read(real.log(1)).unwrap();
        let want: String = (1..=450).map(|n| format!("{n}\n")).collect();
        assert_eq!(all, want);
    }
}
