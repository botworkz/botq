//! Asks botq for a job, waits for it, and shows how it went.
#![forbid(unsafe_code)]

mod api;
mod commit;
mod show;

use std::{
    fs,
    io::{self, Read, Write},
    path::{Path, PathBuf},
    process::ExitCode,
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use botq_contract::{
    door::{plain, Answer, Ask, Listing, Queue, LOG_LINES},
    job::{Job, Which, JOB_MOST},
    protocol::{JobInfo, Source, State},
    store::is_made,
    JobId,
};
use clap::{Args, Parser, Subcommand};

use api::{Address, Api, Fault, Fetched};
use commit::Checkout;

/// Ask botq for a job, wait for it, and see how it went.
///
/// It ends with 0 if all went well, and for `run` and `wait` that is a job that succeeded; with 1 if the job ended in
/// any other way; with 2 if botq or this program refused; and with 3 if no answer came, so that the job may be there.
#[derive(Parser)]
#[command(name = "botq", version)]
struct Cli {
    /// Where botq is heard, on this machine: 127.0.0.1:PORT, or the path of a socket
    #[arg(long, env = "BOTQ", global = true, hide_env_values = true)]
    botq: Option<String>,
    /// botq's whole answer, as one line of JSON
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Queue a job, wait until it has ended, and show the end of its log
    Run {
        #[command(flatten)]
        wanted: Wanted,
        #[command(flatten)]
        end: Tail,
    },
    /// Queue a job, and print its number
    Queue {
        #[command(flatten)]
        wanted: Wanted,
    },
    /// Wait until a job has ended, and show the end of its log
    Wait {
        id: JobId,
        #[command(flatten)]
        end: Tail,
    },
    /// Show a part of a job's log: its end, if nothing else is said
    Log {
        id: JobId,
        /// The first line wanted, counted from 1
        #[arg(long)]
        from: Option<u64>,
        /// Only lines with this text in them
        #[arg(long)]
        search: Option<String>,
        #[command(flatten)]
        end: Tail,
    },
    /// Show all that botq knows of a job
    Status { id: JobId },
    /// Show your jobs, and what others have running
    List,
    /// Show the files that a job made
    Files { id: JobId },
    /// Fetch a file that a job made. One that is here already stays as it is
    Get {
        id: JobId,
        /// The file, as `files` has it. If the job made only one, it is that one
        path: Option<String>,
        /// Where to: a new file, a directory, or `-` for stdout. Without it, the file's own name here
        #[arg(long)]
        to: Option<PathBuf>,
    },
    /// Stop a job that hasn't ended
    Cancel { id: JobId },
    /// Remove a job that has ended, for good: its files, its log, and that it was there
    Drop { id: JobId },
    /// Show how much room there is for jobs
    Capacity,
    /// What git calls in ssh's place
    #[command(hide = true)]
    Door { host: String, words: String },
}

/// Of a log, if nobody says how many.
const LINES: u16 = 20;

#[derive(Args)]
struct Tail {
    /// How many lines, 200 at most. Without it 20, but 1 of a job that succeeded, where its end is shown
    #[arg(long, value_parser = clap::value_parser!(u16).range(0..=LOG_LINES as i64))]
    lines: Option<u16>,
    /// Long lines whole
    #[arg(long)]
    wide: bool,
}

#[derive(Args)]
struct Wanted {
    /// A job by its name in the commit's botq.yaml
    #[arg(required_unless_present = "file", conflicts_with = "file")]
    job: Option<String>,
    /// A whole job, as JSON, in place of a name. `-` is stdin
    #[arg(long)]
    file: Option<PathBuf>,
    /// The commit whose files the job has, which is pushed: HEAD for a job by its name, none for a whole one
    #[arg(long)]
    commit: Option<String>,
    /// The checkout that has the commit
    #[arg(short = 'C', long, default_value = ".", value_name = "DIR")]
    checkout: PathBuf,
    /// What botq calls the repository, if not as the checkout's directory
    #[arg(long)]
    repo: Option<String>,
    /// What it is, in a few words. Every client of botq sees them
    #[arg(long)]
    name: Option<String>,
    /// The issue that it is for. Every client sees it
    #[arg(long)]
    issue: Option<String>,
    /// Only to ask again after a lost answer: the name that the error gave
    #[arg(long)]
    request: Option<String>,
}

/// Why it ends otherwise than well, and with what.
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
    Ended(3, "botq answered something else than was asked".into())
}

fn now() -> u64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.map_or(0, |d| d.as_secs())
}

/// To stdout. Who reads no further, as `head` does, is no error.
fn say(text: &str) {
    let _ = writeln!(io::stdout(), "{text}");
}

fn hint(text: &str) {
    let _ = writeln!(io::stderr(), "botq: {}", plain(text));
}

fn say_json(a: &Answer) {
    say(&serde_json::to_string(a).expect("an answer serialises"));
}

/// A name that no other request has.
fn fresh() -> Result<String, String> {
    let mut b = [0; 12];
    let read = fs::File::open("/dev/urandom").and_then(|mut f| f.read_exact(&mut b));
    read.map_err(|e| format!("/dev/urandom: {e}"))?;
    Ok(b.iter().map(|x| format!("{x:02x}")).collect())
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
        return Err(bad(&"it is too long for a job"));
    }
    serde_json::from_str(&text).map_err(|e| bad(&e))
}

struct Botq {
    api: Api,
    /// As it was said, for git's way.
    address: String,
    json: bool,
}

impl Botq {
    fn queue(&self, w: Wanted) -> Result<JobInfo, Ended> {
        let (job, rev) = match (w.job, w.file) {
            (Some(name), _) => (Which::Named(name), Some(w.commit.unwrap_or("HEAD".into()))),
            (None, Some(file)) => (Which::Whole(Box::new(whole(&file)?)), w.commit),
            (None, None) => return Err(Ended(2, "a job's name, or --file".into())),
        };
        let source = match rev {
            None => None,
            Some(rev) => {
                let from = Checkout::of(&w.checkout)?;
                let source = Source {
                    commit: from.commit(&rev)?,
                    repo: w.repo.unwrap_or_else(|| from.name()),
                };
                from.push(&self.address, &source)?;
                match from.unsaved() {
                    0 => {}
                    n => hint(&format!(
                        "{n} files here aren't as in the last commit, and the job has them as in {}",
                        &source.commit[..12]
                    )),
                }
                Some(source)
            }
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
                format!("{f}\nThe job may be there. Ask again with --request {request} and all else as before: it is the same \
                     job then, and not a second one"),
            )),
            Err(f) => Err(f.into()),
        }
    }

    /// Says when it no longer waits for its turn. If that can't be learnt, `wait` says what there is to say.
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

    /// Over a botq that starts again, for `patience` at a time.
    fn wait(&self, id: JobId, patience: Duration, pause: Duration) -> Result<JobInfo, Ended> {
        let mut lost: Option<Instant> = None;
        loop {
            match self.api.ask(Ask::Wait { id }) {
                Ok(Answer::Job(j)) => return Ok(j),
                Ok(_) => return Err(odd()),
                Err(Fault::Lost(m)) => {
                    if lost.get_or_insert_with(Instant::now).elapsed() >= patience {
                        return Err(Ended(
                            3,
                            format!("job {id} may still run: {}", Fault::Lost(m)),
                        ));
                    }
                    thread::sleep(pause);
                    // One that answers in between has its whole patience again.
                    if self.api.ask(Ask::Status { id }).is_ok() {
                        lost = None;
                    }
                }
                Err(f) => return Err(f.into()),
            }
        }
    }

    /// Whether it succeeded, once it has ended and that is said.
    fn end(&self, id: JobId, tail: Tail) -> Result<bool, Ended> {
        let j = self.wait(id, Duration::from_secs(600), Duration::from_secs(10))?;
        let well = j.state == State::Succeeded;
        if self.json {
            say_json(&Answer::Job(j));
            return Ok(well);
        }
        let lines = tail.lines.unwrap_or(if well { 1 } else { LINES });
        if lines > 0 {
            // How it ended is the news, also if its log can't be had.
            if let Err(Ended(_, m)) = self.log(id, None, None, lines, tail.wide) {
                hint(&format!("its log: {m}"));
            }
        }
        say(&show::job(&j, now()));
        if let Some(n) = &j.note {
            hint(n);
        }
        Ok(well)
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
                0 => format!("no log{so_far}"),
                _ => format!("none of its {total} lines{so_far}"),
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

    /// The one file that it made.
    fn only(&self, id: JobId) -> Result<String, Ended> {
        let Answer::Made(l) = self.api.ask(Ask::Made { id })? else {
            return Err(odd());
        };
        match &l.files[..] {
            [f] if !l.more => Ok(f.path.clone()),
            [] => Err(Ended(2, format!("job {id} made no files"))),
            _ => Err(Ended(
                2,
                format!("job {id} made more than one file: `botq files {id}` has them"),
            )),
        }
    }

    fn get(&self, id: JobId, path: Option<String>, to: Option<PathBuf>) -> Result<(), Ended> {
        let (path, asked) = match path {
            Some(p) => (p, true),
            None => (self.only(id)?, false),
        };
        // Its last name is one here too, and nothing that leads elsewhere.
        if !is_made(&path) {
            return Err(Ended(2, format!("no job makes a file {path:?}")));
        }
        let name = path.rsplit('/').next().unwrap_or(&path).to_string();
        let to = match to {
            Some(to) if to.as_os_str() == "-" => {
                let fetched = self.api.fetch(id, path, io::stdout().lock());
                return fetched.map(drop).map_err(|e| lost(e, "stdout"));
            }
            // Else all of it would come first, and find no place.
            Some(to) if !to.is_dir() && to.as_os_str().as_encoded_bytes().ends_with(b"/") => {
                return Err(Ended(
                    2,
                    format!("{:?} is no directory here", to.display().to_string()),
                ));
            }
            Some(to) if !to.is_dir() => to,
            // Such as .envrc, which would have a say in all that is done there.
            _ if !asked && name.starts_with('.') => {
                let why = format!("job {id} calls its file {name:?}");
                let why = format!("{why}: say so yourself, or name another by --to");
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

    /// It has its name only once all of it is there.
    fn keep(&self, id: JobId, path: String, to: &Path) -> Result<u64, Ended> {
        let at = to.display().to_string();
        let here = |e| lost(Fetched::Here(e), &at);
        if to.symlink_metadata().is_ok() {
            return Err(Ended(2, format!("{at} is there already")));
        }
        let name = fresh()?;
        let part = to.with_file_name(format!(".{name}.part"));
        let file = fs::File::create_new(&part).map_err(here)?;
        // Not a rename, which would put it over a file that came meanwhile. Some file systems have no such links, and
        // that is better known before the file has come.
        let trial = to.with_file_name(format!(".{name}.link"));
        let done = fs::hard_link(&part, &trial)
            .and_then(|()| fs::remove_file(&trial))
            .map_err(|e| Ended(2, format!("no hard link can be made beside {at}: {e}")))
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
            Cmd::Run { wanted, end } => {
                let j = self.queue(wanted)?;
                // At once, so that who is stopped here can still wait for it.
                hint(&format!("job {}", show::job(&j, now())));
                j.note.iter().for_each(|n| hint(n));
                if j.state == State::Queued {
                    self.started(j.id);
                }
                return self.end(j.id, end);
            }
            Cmd::Queue { wanted } => {
                let j = self.queue(wanted)?;
                j.note.iter().for_each(|n| hint(n));
                match self.json {
                    true => say_json(&Answer::Queued(j)),
                    false => say(&j.id.to_string()),
                }
            }
            Cmd::Wait { id, end } => return self.end(id, end),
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
                }
                if more {
                    hint(&format!(
                        "these are {} of its files, and it has more",
                        files.len()
                    ));
                }
            }
            Cmd::Get { id, path, to } => self.get(id, path, to)?,
            Cmd::Cancel { id } => match self.api.ask(Ask::Cancel { id })? {
                a if self.json => say_json(&a),
                Answer::Cancelled { id } => say(&format!("{id} is being stopped")),
                _ => return Err(odd()),
            },
            Cmd::Drop { id } => match self.api.ask(Ask::Drop { id })? {
                a if self.json => say_json(&a),
                Answer::Dropped { id, freed } => {
                    say(&format!("{id} is gone, and had {}", show::size(freed)))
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
            format!("BOTQ or --botq says where botq is heard: {m}"),
        )),
        Ok(a) => {
            let patience = Duration::from_secs(60);
            let api = Api {
                address: a,
                patience,
            };
            Botq {
                api,
                address,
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
