//! The `botq` command: queues jobs, waits for them, and shows their results.
#![forbid(unsafe_code)]

use std::{
    fs,
    io::{self, Read, Write},
    path::{Path, PathBuf},
    process::ExitCode,
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use botq_contract::{
    door::{plain, Answer, Ask, Listing, Queue, LOG_LINES},
    job::{Job, Which, JOB_MOST},
    protocol::{JobInfo, Source, State},
    sink::{self, Sending},
    store::is_made,
    JobId,
};
use clap::{Args, Parser, Subcommand};

use botq_client::{
    api::{fresh, Address, Api, Fault, Fetched, Stop},
    commit::{self, Checkout},
    show,
};

/// Run jobs on botq and get their results.
///
/// Exit codes: 0 for success, which for `run` and `wait` means that the job succeeded; 1 if the job failed, timed out or
/// was cancelled; 2 if the request was invalid or refused; 3 if botq didn't respond, in which case a job may have been
/// queued.
#[derive(Parser)]
#[command(name = "botq", version)]
struct Cli {
    /// The address of botq on this machine: 127.0.0.1:PORT, or the path of a Unix socket
    #[arg(long, env = "BOTQ", global = true, hide_env_values = true)]
    botq: Option<String>,
    /// Print the full response as one line of JSON
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Queue a job, wait for it to finish, and show the end of its log
    Run {
        #[command(flatten)]
        wanted: Wanted,
        #[command(flatten)]
        sent: Sent,
        #[command(flatten)]
        end: Tail,
    },
    /// Push a commit without queueing a job, and print the repository's name and the commit's full hash
    Push {
        /// The commit to push, as a hash or any other git revision
        #[arg(default_value = "HEAD")]
        commit: String,
        /// The git checkout that has the commit
        #[arg(short = 'C', long, default_value = ".", value_name = "DIR")]
        checkout: PathBuf,
        /// The name of the repository in botq. Default: the name of the checkout's directory
        #[arg(long)]
        repo: Option<String>,
    },
    /// Queue a job, and print its number
    Queue {
        #[command(flatten)]
        wanted: Wanted,
    },
    /// Wait for a job to finish, and show the end of its log
    Wait {
        id: JobId,
        #[command(flatten)]
        sent: Sent,
        #[command(flatten)]
        end: Tail,
    },
    /// Show part of a job's log. Default: the last lines
    Log {
        id: JobId,
        /// The first line to show, starting from 1
        #[arg(long)]
        from: Option<u64>,
        /// Only show lines that contain this text
        #[arg(long)]
        search: Option<String>,
        #[command(flatten)]
        end: Tail,
    },
    /// Show the details of a job
    Status { id: JobId },
    /// List your jobs, and other clients' queued and running jobs
    List,
    /// List the output files of a job
    Files { id: JobId },
    /// Download an output file of a job. Existing files are never overwritten
    Get {
        id: JobId,
        /// The file's path, as listed by `files`. Can be omitted if the job has only one output file
        path: Option<String>,
        /// Where to save it: a new file, a directory, or `-` for stdout. Default: the current directory
        #[arg(long)]
        to: Option<PathBuf>,
    },
    /// Cancel a queued or running job
    Cancel { id: JobId },
    /// Permanently delete a finished job, with its log and its output files
    Drop {
        id: JobId,
        /// Delete only the output files. The job, its log and the files' checksums are kept
        #[arg(long)]
        files: bool,
    },
    /// Keep a finished job's output files for a day from now, even if the store is full, but not beyond the days that
    /// all files have
    Keep { id: JobId },
    /// Show the free capacity for jobs
    Capacity,
    /// Used by `git push`, in place of ssh
    #[command(hide = true)]
    Door { host: String, words: String },
}

/// How many log lines are shown by default.
const LINES: u16 = 20;

#[derive(Args)]
struct Tail {
    /// The number of log lines to show, 200 at most. Default: 20, or 1 when `run` or `wait` ends with a job that succeeded
    #[arg(long, value_parser = clap::value_parser!(u16).range(0..=LOG_LINES as i64))]
    lines: Option<u16>,
    /// Show long lines in full
    #[arg(long)]
    wide: bool,
}

#[derive(Args)]
struct Sent {
    /// Also wait until the job's output files have been sent to where they are kept. Exits with 1 if they can't be
    #[arg(long)]
    sent: bool,
}

#[derive(Args)]
struct Wanted {
    /// The name of a job in the commit's botq.yaml
    #[arg(required_unless_present = "file", conflicts_with = "file")]
    job: Option<String>,
    /// Instead of a name: a JSON file with a job definition, or `-` for stdin
    #[arg(long)]
    file: Option<PathBuf>,
    /// The commit to push and run the job with. Default: HEAD, or no commit with --file
    #[arg(long)]
    commit: Option<String>,
    /// The git checkout that has the commit
    #[arg(short = 'C', long, default_value = ".", value_name = "DIR")]
    checkout: PathBuf,
    /// The name of the repository in botq. Default: the name of the checkout's directory
    #[arg(long)]
    repo: Option<String>,
    /// A short description of the job. Visible to all botq clients
    #[arg(long)]
    name: Option<String>,
    /// The issue that the job is for. Visible to all botq clients
    #[arg(long)]
    issue: Option<String>,
    /// The request ID from a previous error, to retry safely without queueing the job twice
    #[arg(long)]
    request: Option<String>,
}

/// An exit code other than 0, and the error message.
struct Ended(u8, String);

impl From<String> for Ended {
    fn from(m: String) -> Self {
        Ended(2, m)
    }
}

impl From<Fault> for Ended {
    fn from(f: Fault) -> Self {
        Ended(
            if matches!(f, Fault::Lost(_)) { 3 } else { 2 },
            f.to_string(),
        )
    }
}

fn lost(e: Fetched, at: &str) -> Ended {
    match e {
        Fetched::Asked(f) => f.into(),
        Fetched::Here(e) => Ended(2, format!("{at}: {e}")),
    }
}

fn odd() -> Ended {
    Ended(3, "unexpected response from botq".into())
}

fn now() -> u64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.map_or(0, |d| d.as_secs())
}

/// Prints to stdout. Ignores errors, for example if the output is piped to `head`.
fn say(text: &str) {
    let _ = writeln!(io::stdout(), "{text}");
}

fn hint(text: &str) {
    let _ = writeln!(io::stderr(), "botq: {}", plain(text));
}

fn say_json(a: &Answer) {
    say(&serde_json::to_string(a).expect("an answer serialises"));
}

fn whole(file: &Path) -> Result<Job, String> {
    let bad = |e: &dyn std::fmt::Display| format!("{}: {e}", file.display());
    let from: Box<dyn Read> = match file.to_str() {
        Some("-") => Box::new(io::stdin()),
        _ => Box::new(fs::File::open(file).map_err(|e| bad(&e))?),
    };
    let mut text = String::new();
    let read = from.take(JOB_MOST as u64 + 1).read_to_string(&mut text);
    read.map_err(|e| bad(&e))?;
    if text.len() > JOB_MOST {
        return Err(bad(&"the job definition is too large"));
    }
    serde_json::from_str(&text).map_err(|e| bad(&e))
}

struct Botq {
    api: Api,
    json: bool,
}

impl Botq {
    fn push(&self, checkout: &Path, rev: &str, repo: Option<String>) -> Result<Source, Ended> {
        let (source, without) = Checkout::of(checkout)?.send(&self.api.address, rev, repo)?;
        without.iter().for_each(|n| hint(n));
        Ok(source)
    }

    fn queue(&self, w: Wanted) -> Result<JobInfo, Ended> {
        let (job, rev) = match (w.job, w.file) {
            (Some(name), _) => (Which::Named(name), Some(w.commit.unwrap_or("HEAD".into()))),
            (None, Some(file)) => (Which::Whole(Box::new(whole(&file)?)), w.commit),
            (None, None) => return Err(Ended(2, "a job's name or --file is required".into())),
        };
        let source = match rev {
            None => None,
            Some(rev) => Some(self.push(&w.checkout, &rev, w.repo)?),
        };
        let request = match w.request {
            Some(r) => r,
            None => fresh()?,
        };
        let asked = self.api.queue(Queue {
            source,
            request: request.clone(),
            job,
            name: w.name,
            issue: w.issue,
        });
        match asked {
            Ok(Answer::Queued(j)) => Ok(j),
            Ok(_) => Err(odd()),
            Err(f @ Fault::Lost(_)) => Err(Ended(
                3,
                format!("{f}\nThe job may have been queued. To retry safely, run the same command again with --request {request}: \
                     the job won't be queued twice"),
            )),
            Err(f) => Err(f.into()),
        }
    }

    /// Reports when a queued job starts. Errors are ignored here, as the wait that follows reports them.
    fn started(&self, id: JobId) {
        for pause in (1..5).chain(std::iter::repeat(5)) {
            thread::sleep(Duration::from_secs(pause));
            match self.api.ask(Ask::Status { id }) {
                Ok(Answer::Job(j)) if j.state == State::Queued => {}
                Ok(Answer::Job(j)) if j.state == State::Running => {
                    return hint(&format!("job {}", show::job(&j, now())));
                }
                _ => return,
            }
        }
    }

    /// Waits for the job, prints its result, and returns whether it succeeded. With `sent`, the output files must have
    /// been sent as well.
    fn end(&self, id: JobId, Sent { sent }: Sent, tail: Tail) -> Result<bool, Ended> {
        let (patience, pause) = (Duration::from_secs(600), Duration::from_secs(10));
        let waited = self.api.wait(id, sent, patience, pause, &Stop::default());
        let j = match waited {
            // Never cancelled here, only by stopping the program.
            Ok(j) => j.ok_or_else(odd)?,
            Err(f @ Fault::Lost(_)) => {
                return Err(Ended(3, format!("job {id} may still be running: {f}")))
            }
            Err(f) => return Err(f.into()),
        };
        let well = j.state == State::Succeeded;
        let failed = |s: &sink::Sent| s.state == Sending::Failed;
        let all_well = well && !(sent && j.sent.as_ref().is_some_and(failed));
        if self.json {
            say_json(&Answer::Job(j));
            return Ok(all_well);
        }
        let lines = tail.lines.unwrap_or(if well { 1 } else { LINES });
        if lines > 0 {
            // Report the result even if the log can't be read.
            if let Err(Ended(_, m)) = self.log(id, None, None, lines, tail.wide) {
                hint(&format!("can't read the log: {m}"));
            }
        }
        say(&show::job(&j, now()));
        if let Some(s) = &j.sent {
            hint(&show::sent(s));
        }
        if let Some(n) = &j.note {
            hint(n);
        }
        Ok(all_well)
    }

    fn log(
        &self,
        id: JobId,
        from: Option<u64>,
        search: Option<String>,
        most: u16,
        wide: bool,
    ) -> Result<(), Ended> {
        let answer = self.api.ask(Ask::Log {
            id,
            from,
            lines: Some(most.into()),
            search,
        })?;
        if self.json {
            say_json(&answer);
            return Ok(());
        }
        let Answer::Log {
            lines,
            total,
            found,
            done,
        } = answer
        else {
            return Err(odd());
        };
        for l in &lines {
            say(&show::line(l, wide));
        }
        let so_far = if done { "" } else { " so far" };
        if lines.is_empty() && most > 0 {
            hint(&match total {
                0 => format!("the log is empty{so_far}"),
                _ => format!("none of the {total} lines{so_far} match"),
            });
        } else if (lines.len() as u64) < found || !done {
            let of = if found == total {
                String::new()
            } else {
                format!("{found} found in ")
            };
            hint(&format!("{} of {of}{total} lines{so_far}", lines.len()));
        }
        Ok(())
    }

    /// Returns the path of the job's output file, if there is exactly one.
    fn only(&self, id: JobId) -> Result<String, Ended> {
        let Answer::Made(l) = self.api.ask(Ask::Made { id })? else {
            return Err(odd());
        };
        match &l.files[..] {
            [f] if !l.more => Ok(f.path.clone()),
            [] => Err(Ended(2, format!("job {id} has no output files"))),
            _ => Err(Ended(
                2,
                format!("job {id} has more than one output file: list them with `botq files {id}`"),
            )),
        }
    }

    fn get(&self, id: JobId, path: Option<String>, to: Option<PathBuf>) -> Result<(), Ended> {
        let (path, asked) = match path {
            Some(p) => (p, true),
            None => (self.only(id)?, false),
        };
        // The last part of the path becomes the local file name, so it must be valid and stay in this directory.
        if !is_made(&path) {
            return Err(Ended(
                2,
                format!("{path:?} is not a valid output file path"),
            ));
        }
        let name = path.rsplit('/').next().unwrap_or(&path).to_string();
        let to = match to {
            Some(to) if to.as_os_str() == "-" => {
                let fetched = self.api.fetch(id, path, io::stdout().lock());
                return fetched.map(drop).map_err(|e| lost(e, "stdout"));
            }
            // Check this before the download, not after it.
            Some(to) if !to.is_dir() && to.as_os_str().as_encoded_bytes().ends_with(b"/") => {
                return Err(Ended(
                    2,
                    format!("{:?} is not a directory", to.display().to_string()),
                ));
            }
            Some(to) if !to.is_dir() => to,
            // Don't create hidden files such as .envrc unless the user asked for them.
            _ if !asked && name.starts_with('.') => {
                let why = format!("the output file of job {id} is hidden: {name:?}");
                let why = format!("{why}. Give its path explicitly, or another name with --to");
                return Err(Ended(2, why));
            }
            to => to.unwrap_or_default().join(name),
        };
        let size = self.keep(id, path, &to)?;
        match self.json {
            true => say_json(&Answer::File { size }),
            false => say(&format!("{}  {}", show::size(size), to.display())),
        }
        Ok(())
    }

    /// Downloads to a temporary file, which gets its final name only once it is complete.
    fn keep(&self, id: JobId, path: String, to: &Path) -> Result<u64, Ended> {
        let at = to.display().to_string();
        let here = |e| lost(Fetched::Here(e), &at);
        if to.symlink_metadata().is_ok() {
            return Err(Ended(2, format!("{at} already exists")));
        }
        let name = fresh()?;
        let part = to.with_file_name(format!(".{name}.part"));
        let file = fs::File::create_new(&part).map_err(here)?;
        // Use a hard link, as a rename would overwrite a file created in the meantime. Not all file systems support
        // hard links, so test this before the download.
        let trial = to.with_file_name(format!(".{name}.link"));
        let done = fs::hard_link(&part, &trial)
            .and_then(|()| fs::remove_file(&trial))
            .map_err(|e| {
                Ended(
                    2,
                    format!("can't create a hard link in the directory of {at}: {e}"),
                )
            })
            .and_then(|()| self.api.fetch(id, path, &file).map_err(|e| lost(e, &at)))
            .and_then(|size| fs::hard_link(&part, to).map(|()| size).map_err(here));
        let _ = fs::remove_file(&part);
        done
    }

    fn list(&self) -> Result<(), Ended> {
        let answer = self.api.ask(Ask::List)?;
        if self.json {
            say_json(&answer);
            return Ok(());
        }
        let Answer::Jobs { jobs, others } = answer else {
            return Err(odd());
        };
        if jobs.is_empty() && others.is_empty() {
            hint("no jobs");
        }
        let now = now();
        jobs.iter().for_each(|j| say(&show::job(j, now)));
        others.iter().for_each(|o| say(&show::other(o, now)));
        Ok(())
    }

    fn does(&self, command: Cmd) -> Result<bool, Ended> {
        match command {
            Cmd::Run { wanted, sent, end } => {
                let j = self.queue(wanted)?;
                // Print the job's number immediately, so that the user can still wait for the job after interrupting
                // this command.
                hint(&format!("job {}", show::job(&j, now())));
                j.note.iter().for_each(|n| hint(n));
                if j.state == State::Queued {
                    self.started(j.id);
                }
                return self.end(j.id, sent, end);
            }
            Cmd::Push {
                commit,
                checkout,
                repo,
            } => {
                let source = self.push(&checkout, &commit, repo)?;
                say(&match self.json {
                    true => serde_json::to_string(&source).expect("a source serialises"),
                    false => format!("{} {}", source.repo, source.commit),
                });
            }
            Cmd::Queue { wanted } => {
                let j = self.queue(wanted)?;
                j.note.iter().for_each(|n| hint(n));
                match self.json {
                    true => say_json(&Answer::Queued(j)),
                    false => say(&j.id.to_string()),
                }
            }
            Cmd::Wait { id, sent, end } => return self.end(id, sent, end),
            Cmd::Log {
                id,
                from,
                search,
                end,
            } => self.log(id, from, search, end.lines.unwrap_or(LINES), end.wide)?,
            Cmd::Status { id } => match self.api.ask(Ask::Status { id })? {
                a if self.json => say_json(&a),
                Answer::Job(j) => say(&show::whole(&j, now())),
                _ => return Err(odd()),
            },
            Cmd::List => self.list()?,
            Cmd::Files { id } => {
                let answer = self.api.ask(Ask::Made { id })?;
                if self.json {
                    say_json(&answer);
                    return Ok(true);
                }
                let Answer::Made(Listing { files, more, .. }) = answer else {
                    return Err(odd());
                };
                if files.is_empty() {
                    hint("no files");
                }
                for f in &files {
                    say(&format!("{:>8}  {}", show::size(f.size), plain(&f.path)));
                    if let Some(at) = &f.at {
                        say(&format!("{:>10}{}", "", plain(&at.at)));
                    }
                }
                if more {
                    hint(&format!("only the first {} files are listed", files.len()));
                }
            }
            Cmd::Get { id, path, to } => self.get(id, path, to)?,
            Cmd::Cancel { id } => match self.api.ask(Ask::Cancel { id })? {
                a if self.json => say_json(&a),
                Answer::Cancelled { id } => say(&format!("job {id} is being cancelled")),
                _ => return Err(odd()),
            },
            Cmd::Drop { id, files } => match self.api.ask(Ask::Drop { id, files })? {
                a if self.json => say_json(&a),
                Answer::Dropped { id, freed } => {
                    let what = if files { "files of job" } else { "job" };
                    say(&format!("{what} {id} deleted, {} freed", show::size(freed)))
                }
                _ => return Err(odd()),
            },
            Cmd::Keep { id } => match self.api.ask(Ask::Keep { id })? {
                a if self.json => say_json(&a),
                Answer::Job(j) => {
                    let now = SystemTime::now().duration_since(UNIX_EPOCH);
                    let left = now.map_or(0, |n| j.keeps.unwrap_or(0).saturating_sub(n.as_secs()));
                    say(&format!(
                        "the files of job {id} are kept for {}",
                        show::span(left)
                    ))
                }
                _ => return Err(odd()),
            },
            Cmd::Capacity => match self.api.ask(Ask::Capacity)? {
                a if self.json => say_json(&a),
                Answer::Capacity(c) => say(&show::capacity(&c)),
                _ => return Err(odd()),
            },
            Cmd::Door { host, words } => {
                commit::door(&self.api.address, &host, &words).map_err(|e| e.to_string())?
            }
        }
        Ok(true)
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let address = cli.botq.unwrap_or_default();
    let done = match address.parse::<Address>() {
        Err(m) => Err(Ended(
            2,
            format!("BOTQ or --botq must be the address of botq: {m}"),
        )),
        Ok(a) => {
            let patience = Duration::from_secs(60);
            let api = Api {
                address: a,
                patience,
            };
            Botq {
                api,
                json: cli.json,
            }
            .does(cli.command)
        }
    };
    match done {
        Ok(well) => ExitCode::from(u8::from(!well)),
        Err(Ended(code, m)) => {
            m.lines().for_each(hint);
            ExitCode::from(code)
        }
    }
}
