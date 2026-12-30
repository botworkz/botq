//! Keeps track of the jobs that the command has processed, and runs the command.

use std::{collections::BTreeMap, process::Stdio, time::Duration};

use botq_contract::{protocol::JobInfo, JobId};
use nix::{
    sys::signal::{killpg, Signal},
    unistd::Pid,
};
use tokio::{
    io::AsyncWriteExt,
    process::Command,
    time::{timeout, Instant},
};

/// The timeout of the command for one job.
const TAKES: Duration = Duration::from_secs(120);
/// The delay before the first retry of a job. It doubles with each retry, up to `MOST`.
const AGAIN: Duration = Duration::from_secs(30);
const MOST: Duration = Duration::from_secs(1800);

enum Was {
    Taken,
    /// The time of the next retry, and the delay before the one after it.
    Refused(Instant, Duration),
}

/// This is only kept in memory. After a restart, the command runs again for each job in the list.
#[derive(Default)]
pub struct Told(BTreeMap<JobId, Was>);

impl Told {
    /// The jobs that are due now, starting with the one that finished first. Jobs that botq no longer has are removed.
    pub fn due(&mut self, jobs: Vec<JobInfo>, now: Instant) -> Vec<JobInfo> {
        self.0.retain(|id, _| jobs.iter().any(|job| job.id == *id));
        let is_due = |job: &JobInfo| match self.0.get(&job.id) {
            None => true,
            Some(Was::Taken) => false,
            Some(Was::Refused(then, _)) => *then <= now,
        };
        let ended = jobs.into_iter().filter(|job| job.state.is_done());
        let mut due: Vec<_> = ended.filter(is_due).collect();
        due.sort_by_key(|job| (job.finished_at, job.id));
        due
    }

    pub fn went(&mut self, id: JobId, taken: bool, now: Instant) {
        let was = match (taken, self.0.get(&id)) {
            (true, _) => Was::Taken,
            (false, Some(Was::Refused(_, pause))) => {
                let pause = (*pause * 2).min(MOST);
                Was::Refused(now + pause, pause)
            }
            (false, _) => Was::Refused(now + AGAIN, AGAIN),
        };
        self.0.insert(id, was);
    }
}

/// The command and all its child processes. If it is still running when this is dropped, all of them are killed.
struct Group(Option<Pid>);

impl Drop for Group {
    fn drop(&mut self) {
        if let Some(group) = self.0 {
            let _ = killpg(group, Signal::SIGKILL);
        }
    }
}

/// Runs the command with this job on its stdin. Its output goes to this program's output.
pub async fn give(command: &[String], job: &JobInfo) -> Result<(), String> {
    let (program, arguments) = command.split_first().ok_or("no command")?;
    let line = serde_json::to_string(job).map_err(|e| e.to_string())? + "\n";
    let mut child = Command::new(program)
        .args(arguments)
        .stdin(Stdio::piped())
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| format!("{program}: {e}"))?;
    let id = child.id().and_then(|id| i32::try_from(id).ok());
    let mut group = Group(id.map(Pid::from_raw));
    let mut stdin = child.stdin.take();
    let ran = async {
        if let Some(mut stdin) = stdin.take() {
            // A command may succeed without reading all of its input.
            let _ = stdin.write_all(line.as_bytes()).await;
        }
        let ended = child.wait().await;
        group.0 = None;
        ended
    };
    match timeout(TAKES, ran).await {
        Ok(Ok(status)) if status.success() => Ok(()),
        Ok(Ok(status)) => Err(format!("{program}: {status}")),
        Ok(Err(e)) => Err(format!("{program}: {e}")),
        Err(_) => Err(format!("{program}: stopped after {} s", TAKES.as_secs())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job(id: JobId, state: &str, ended: Option<u64>) -> JobInfo {
        let job = serde_json::json!({
            "id": id, "where": "rust", "runs": "cargo test", "state": state,
            "source": {"repo": "one", "commit": "0a".repeat(20)},
            "cpu_milli": 1000, "memory": 1, "disk": 1, "duration_secs": 60,
            "queued_at": 1, "started_at": 2, "finished_at": ended,
        });
        serde_json::from_value(job).expect("a job")
    }

    fn ids(jobs: &[JobInfo]) -> Vec<JobId> {
        jobs.iter().map(|job| job.id).collect()
    }

    #[test]
    fn runs_once_per_finished_job() {
        let now = Instant::now();
        let mut told = Told::default();
        let list = || {
            vec![
                job(1, "succeeded", Some(9)),
                job(2, "failed", Some(5)),
                job(3, "running", None),
                job(4, "queued", None),
            ]
        };
        assert_eq!(ids(&told.due(list(), now)), [2, 1]);
        told.went(2, true, now);
        assert_eq!(ids(&told.due(list(), now)), [1]);
        told.went(1, true, now);
        assert!(told.due(list(), now + MOST).is_empty());
        let mut next = list();
        next[2] = job(3, "timed_out", Some(10));
        assert_eq!(ids(&told.due(next, now)), [3]);
    }

    #[test]
    fn retry_delay_doubles() {
        let mut now = Instant::now();
        let mut told = Told::default();
        let list = || vec![job(1, "failed", Some(5))];
        let mut pauses = Vec::new();
        for _ in 0..8 {
            assert_eq!(told.due(list(), now).len(), 1);
            told.went(1, false, now);
            let mut pause = Duration::ZERO;
            while told.due(list(), now + pause).is_empty() {
                pause += Duration::from_secs(30);
            }
            pauses.push(pause.as_secs());
            now += pause;
        }
        assert_eq!(pauses, [30, 60, 120, 240, 480, 960, 1800, 1800]);
        told.went(1, true, now);
        assert!(told.due(list(), now + MOST).is_empty());
    }

    #[test]
    fn removed_jobs_are_forgotten() {
        let now = Instant::now();
        let mut told = Told::default();
        told.went(1, true, now);
        told.went(2, false, now);
        assert!(told.due(vec![job(1, "failed", Some(5))], now).is_empty());
        assert_eq!(told.0.len(), 1);
    }

    fn sh(script: &str) -> Vec<String> {
        ["sh", "-c", script].map(String::from).into()
    }

    #[tokio::test]
    async fn command_gets_job_and_exit_code_is_used() {
        let job = job(7, "failed", Some(5));
        let it =
            r#"read -r line; case $line in '{"id":7,'*'"state":"failed"'*) ;; *) exit 1;; esac"#;
        assert_eq!(give(&sh(it), &job).await, Ok(()));
        let none = give(&sh("exit 3"), &job).await.expect_err("a fault");
        assert!(none.contains("exit status: 3"), "{none}");
        let gone = give(&["/no/such".into()], &job).await;
        assert!(gone.expect_err("a fault").contains("/no/such"));
        // A command that doesn't read its input.
        assert_eq!(give(&sh("exit 0"), &job).await, Ok(()));
    }

    #[tokio::test(start_paused = true)]
    async fn command_is_killed_after_timeout() {
        let hung = give(&sh("exec sleep 1000"), &job(7, "failed", Some(5))).await;
        assert!(hung.expect_err("a fault").contains("stopped after 120 s"));
    }

    /// This applies to a timeout and to the termination of this program.
    #[tokio::test]
    async fn child_processes_are_killed_too() {
        let at = std::env::temp_dir().join(format!("botq-ended-{}", std::process::id()));
        let script = format!(
            "sleep 1000 & echo $! > {0}.new; mv {0}.new {0}; wait",
            at.display()
        );
        let (command, job) = (sh(&script), job(7, "failed", Some(5)));
        let started = async {
            loop {
                match std::fs::read_to_string(&at) {
                    Ok(id) => break id,
                    Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
                }
            }
        };
        let id = tokio::select! {
            _ = give(&command, &job) => panic!("it ended by itself"),
            id = started => id,
        };
        std::fs::remove_file(&at).expect("the file");
        // The process is gone, or it is a zombie that process 1 hasn't reaped yet.
        let stat = format!("/proc/{}/stat", id.trim());
        for _ in 0..100 {
            match std::fs::read_to_string(&stat) {
                Ok(s) if !s.contains(") Z ") => tokio::time::sleep(Duration::from_millis(20)).await,
                _ => return,
            }
        }
        panic!("{id} goes on");
    }
}
