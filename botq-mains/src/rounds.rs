//! One round for a repository: builds, tests and publishes what is due, using jobs.
//!
//! A round can be interrupted at any point and started again. It then sends the same request IDs to botq, so a job that
//! was queued before is found and not queued twice.

use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, Read},
    sync::{
        atomic::{AtomicBool, Ordering::Relaxed},
        Mutex,
    },
    thread,
    time::{Duration, Instant},
};

use botq_contract::{
    job::{Job, Jobs, FILE as JOBS},
    protocol::{JobInfo, State, Use},
    JobId,
};
use sha2::{Digest, Sha256};

use crate::{
    due::due,
    form::{Mains, Makes, FILE},
    git::Git,
    place::hex,
    shop::{Made, Shop, Step, PASS, TRIES},
    Image,
};

/// Why a job couldn't be queued.
pub enum Fails {
    /// botq rejected it, for example because it uses a job whose files were deleted.
    Refused(String),
    Away(String),
}

/// The interval between cleanups.
const CLEAR: Duration = Duration::from_secs(3600);

/// The functions of botq that this program needs.
pub trait Botq: Sync {
    /// Pushes a commit from this bare repository to botq.
    fn push(&self, git: &std::path::Path, repo: &str, commit: &str) -> Result<(), String>;
    fn queue(&self, asks: Asks) -> Result<JobId, Fails>;
    /// Waits for the job and returns its final state.
    fn wait(&self, id: JobId) -> Result<JobInfo, String>;
    /// Tells botq that the job isn't needed anymore. With `files`, only its output files are deleted, and its checksums
    /// are still available.
    fn forget(&self, id: JobId, files: bool);
    /// The finished jobs of this repository that still have their files, each with its commit.
    fn left(&self, repo: &str) -> Vec<(JobId, String)>;
    /// The jobs whose files were deleted more than a day ago. They count towards the client's job limit.
    fn old(&self, repo: &str) -> Vec<(JobId, String)>;
    /// Asks botq to keep the job's files for a while, even if the store is full.
    fn keep(&self, id: JobId);
    fn log(&self, id: JobId) -> io::Result<Box<dyn Read + Send>>;
    /// Fails with NotFound, on opening or while reading, if the job has no such file.
    fn file(&self, id: JobId, path: &str) -> io::Result<Box<dyn Read + Send>>;
}

/// A complete job from a commit's `botq.yaml`, with the files of earlier jobs filled in.
#[derive(Debug, Clone, PartialEq)]
pub struct Asks {
    pub repo: String,
    pub commit: String,
    pub request: String,
    pub name: String,
    pub job: Job,
}

pub struct Rounds<'a> {
    pub git: &'a Git,
    pub shop: Shop<'a>,
    pub botq: &'a dyn Botq,
    pub now: fn() -> u64,
}

/// Why an image has no result. `Not`: the image itself failed, which is published as its result. `Later`: a problem
/// that isn't related to the image, such as botq being unreachable. The image stays due. `Broke`: botq rejected a job
/// or couldn't run it. Repeating the same request would give the same answer, so all jobs are requested again with new
/// IDs, a limited number of times.
#[derive(Debug, PartialEq)]
enum Why {
    Not(String),
    Later(String),
    Broke(String),
}

fn later(e: impl ToString) -> Why {
    Why::Later(e.to_string())
}

/// An image that is being built.
struct Making<'a> {
    image: &'a Image,
    makes: &'a Makes,
    jobs: &'a Jobs,
    /// The timestamp that its request IDs are derived from.
    at: u64,
    /// The images that it depends on, with the jobs that built them.
    first: BTreeMap<String, JobId>,
}

impl Making<'_> {
    /// Creates the request for a job. It is the same each time.
    fn asks(
        &self,
        step: &str,
        job_name: &str,
        uses: &BTreeMap<String, JobId>,
    ) -> Result<Asks, Why> {
        let found = self.jobs.jobs.get(job_name);
        let mut job = found
            .cloned()
            .ok_or_else(|| Why::Not(format!("{JOBS} has no job {job_name:?}")))?;
        if step == "build" && job.ask.is_none() && !self.makes.asks.is_empty() {
            let why = format!("{FILE} has `asks` for {job_name}, which has no `ask` in {JOBS}");
            return Err(Why::Not(why));
        }
        // The job can also use other files, by checksum.
        for (name, id) in uses {
            if let Some(ask) = &mut job.ask {
                // A job with `ask` can't have `uses`. Its input is given in a field instead.
                let fields = self.makes.asks.iter().filter(|(_, i)| *i == name);
                let mut fields = fields.map(|(f, _)| f).peekable();
                if step != "build" || fields.peek().is_none() {
                    let why = format!("{job_name}: `asks` in {FILE} has no field for {name:?}");
                    return Err(Why::Not(why));
                }
                for f in fields {
                    if ask.fields.insert(f.clone(), (*id).into()).is_some() {
                        let why = format!("{JOBS}: {job_name} already sets {f:?}");
                        return Err(Why::Not(why));
                    }
                }
                continue;
            }
            if job.uses.insert(name.clone(), Use::Job(*id)).is_some() {
                let why = format!("{JOBS}: a job already uses something named {name:?}, which is the name of an image");
                return Err(Why::Not(why));
            }
        }
        let i = self.image;
        // A request ID can have at most 64 characters, from a limited set, so use a hash.
        let sum = Sha256::digest(format!("{i} {} {step}", self.at));
        Ok(Asks {
            repo: i.repo.clone(),
            commit: i.commit.clone(),
            request: hex(sum),
            name: format!("main's {}: {step}", i.name),
            job,
        })
    }
}

impl Rounds<'_> {
    /// Builds what is due in a repository that was already fetched. Returns a line for each image.
    pub fn round(&self, repo: &str) -> Result<Vec<String>, String> {
        let text = |e: io::Error| e.to_string();
        let commits = self.git.newest(repo).map_err(text)?;
        let (mains, waves) = due(self.git, &self.shop, repo, &commits, (self.now)())?;
        if waves.is_empty() {
            return Ok(Vec::new());
        }
        let head = &commits[0];
        let jobs = self.git.file(repo, head, JOBS).map_err(text)?;
        let jobs: Jobs = serde_saphyr::from_str(&jobs.ok_or(format!("{repo} has no {JOBS}"))?)
            .map_err(|e| format!("{JOBS}: {e}"))?;
        jobs.check().map_err(|e| format!("{JOBS}: {e}"))?;
        self.botq.push(&self.git.at(repo), repo, head)?;
        // A round in which something had to wait deletes nothing, and main may have moved on since then.
        for (id, commit) in self.botq.left(repo) {
            if commit != *head {
                self.botq.forget(id, true);
            }
        }
        // The checksums of these jobs aren't needed anymore, and botq limits the number of jobs for each client.
        for (id, commit) in self.botq.old(repo) {
            if commit != *head {
                self.botq.forget(id, false);
            }
        }
        let (said, waits) = (Mutex::new(Vec::new()), AtomicBool::new(false));
        for wave in &waves {
            thread::scope(|s| {
                for name in wave {
                    let (mains, jobs, said, waits) = (&mains, &jobs, &said, &waits);
                    s.spawn(move || {
                        let i = Image {
                            repo: repo.into(),
                            name: name.clone(),
                            commit: head.clone(),
                        };
                        let line = match self.image(&i, mains, jobs) {
                            Ok(result) => format!("{i}: {result}"),
                            Err(e) => {
                                waits.store(true, Relaxed);
                                format!("{i}: later: {e}")
                            }
                        };
                        said.lock().unwrap_or_else(|e| e.into_inner()).push(line);
                    });
                }
            });
        }
        // Keep the files until all jobs of this commit have finished, as other images may need them.
        if !waits.into_inner() {
            let names = waves.iter().flatten().flat_map(|n| mains.with_first(n));
            let (mut done, mut kept) = (Vec::new(), BTreeSet::new());
            for name in names.collect::<BTreeSet<_>>() {
                let i = Image {
                    repo: repo.into(),
                    name: name.into(),
                    commit: head.clone(),
                };
                let Some(made) = self.shop.made(&i).map_err(text)? else {
                    continue;
                };
                // Keep the files if an image failed. It can be requested `again`, and then needs its dependencies.
                if made.result != PASS {
                    kept.extend(&mains.images[name].first);
                }
                let steps = made.steps.into_iter();
                done.extend(steps.map(|s| (name, s.step == "build", s.id)));
            }
            for (name, builds, id) in done {
                if !(builds && kept.contains(&name.to_string())) {
                    self.botq.forget(id, builds);
                }
            }
        }
        Ok(said.into_inner().unwrap_or_else(|e| e.into_inner()))
    }

    /// Checks a repository once, and deletes old files if that wasn't done in the last hour. Files are deleted even if
    /// the round fails. Returns what was done, and any error.
    pub fn turn(
        &self,
        repo: &str,
        mains: &BTreeMap<String, String>,
        cleared: &mut Option<Instant>,
    ) -> (Vec<String>, Option<String>) {
        let fetched = self.git.fetch(repo, &mains[repo]);
        let made = fetched
            .map_err(|e| e.to_string())
            .and_then(|()| self.round(repo));
        let (mut did, wrong) = match made {
            Ok(did) => (did, None),
            Err(e) => (Vec::new(), Some(e)),
        };
        if cleared.is_none_or(|c| c.elapsed() >= CLEAR) {
            match self.clear(repo, mains) {
                Ok(gone) => did.extend(gone.iter().map(|i| format!("{i}: its file was deleted"))),
                Err(e) => did.push(format!("{repo}: no files were deleted: {e}")),
            }
            // Otherwise a server that hangs would block every check.
            *cleared = Some(Instant::now());
        }
        (did, wrong)
    }

    /// Deletes the files of a repository's old images, and returns which. `mains` has the URLs of all repositories that
    /// can refer to an image. If one of them can't be fetched, nothing is deleted.
    pub fn clear(
        &self,
        repo: &str,
        mains: &BTreeMap<String, String>,
    ) -> Result<Vec<Image>, String> {
        let text = |e: io::Error| e.to_string();
        for (main, url) in mains {
            let fetched = self.git.fetch(main, url);
            fetched.map_err(|e| format!("{main}: {e}"))?;
        }
        let commits = self.git.newest(repo).map_err(text)?;
        let named = |words: &[String]| -> io::Result<bool> {
            // Check every repository, even if an earlier one already matched, so that one that can't be read is always
            // noticed.
            let all = mains.keys().map(|m| self.git.names(m, words));
            Ok(all.collect::<io::Result<Vec<bool>>>()?.contains(&true))
        };
        let mut gone = Vec::new();
        for name in self.shop.names(repo).map_err(text)? {
            let of = self.shop.prune(repo, &name, &commits, (self.now)(), named);
            gone.extend(of.map_err(text)?);
        }
        Ok(gone)
    }

    /// Builds one image, up to its result.
    fn image(&self, i: &Image, mains: &Mains, jobs: &Jobs) -> Result<String, String> {
        let text = |e: io::Error| e.to_string();
        let makes = &mains.images[&i.name];
        let at = self.shop.begin(i, (self.now)()).map_err(text)?;
        let mut steps = Vec::new();
        let result = match self.first(i, makes) {
            Err(why) => Err(why),
            Ok(first) => {
                let making = Making {
                    image: i,
                    makes,
                    jobs,
                    at,
                    first,
                };
                self.make(&making, &mut steps)
            }
        };
        let result = match result {
            Err(Why::Broke(why)) => match self.shop.broke(i, (self.now)()).map_err(text)? {
                true => Err(Why::Later(why)),
                false => Err(Why::Not(format!("{why}, {TRIES} times"))),
            },
            other => other,
        };
        let result = match result {
            Ok(()) => PASS.to_string(),
            Err(Why::Not(why)) => format!("fail: {}", why.replace(char::is_control, " ")),
            Err(Why::Later(why) | Why::Broke(why)) => return Err(why),
        };
        let made = Made {
            repo: i.repo.clone(),
            name: i.name.clone(),
            commit: i.commit.clone(),
            result: result.clone(),
            steps,
            asked_at: at,
            ended_at: (self.now)(),
        };
        self.shop.end(i, &made).map_err(text)?;
        Ok(result)
    }

    /// The jobs that built the image's dependencies, at the same commit.
    fn first(&self, i: &Image, makes: &Makes) -> Result<BTreeMap<String, JobId>, Why> {
        let mut first = BTreeMap::new();
        for name in &makes.first {
            let f = Image {
                name: name.clone(),
                ..i.clone()
            };
            let Some(made) = self.shop.made(&f).map_err(later)? else {
                return Err(Why::Later(format!(
                    "{name}, which it depends on, has no result"
                )));
            };
            if made.result != PASS {
                return Err(Why::Not(format!("{name}, which it depends on, failed")));
            }
            let built = made.steps.iter().find(|s| s.step == "build");
            let id =
                built.ok_or_else(|| later(format!("the record of {name} has no build job")))?;
            first.insert(name.clone(), id.id);
        }
        Ok(first)
    }

    fn make(&self, m: &Making, steps: &mut Vec<Step>) -> Result<(), Why> {
        let built = self.step(m, "build", &m.makes.build, &m.first, steps)?;
        let uses = BTreeMap::from([(m.image.name.clone(), built)]);
        let ended: Vec<_> = thread::scope(|s| {
            let test = |job: &'_ String| {
                let (uses, job) = (&uses, job.clone());
                s.spawn(move || {
                    let mut steps = Vec::new();
                    let ended = self.step(m, &format!("test-{job}"), &job, uses, &mut steps);
                    (ended, steps)
                })
            };
            let all: Vec<_> = m.makes.tests.iter().map(test).collect();
            all.into_iter()
                .map(|t| {
                    t.join()
                        .unwrap_or((Err(later("a thread panicked")), vec![]))
                })
                .collect()
        });
        // Wait for all tests and log all results. A temporary problem takes precedence over a failed test, because a
        // failure is published as the image's result, and the image isn't built again right away.
        let mut why = None;
        for (ended, mut of) in ended {
            steps.append(&mut of);
            match (ended, &why) {
                (Err(e @ (Why::Later(_) | Why::Broke(_))), _) => return Err(e),
                (Err(e), None) => why = Some(e),
                _ => {}
            }
        }
        if let Some(why) = why {
            return Err(why);
        }
        let open = || self.botq.file(built, &m.makes.file);
        let file = m.makes.file_name();
        let put = self.shop.file(m.image, m.makes.is, file, open);
        put.map_err(later)?.map(drop).map_err(Why::Not)
    }

    /// Runs one job to its end, and publishes its log.
    fn step(
        &self,
        m: &Making,
        step: &str,
        job: &str,
        uses: &BTreeMap<String, JobId>,
        steps: &mut Vec<Step>,
    ) -> Result<JobId, Why> {
        let asks = m.asks(step, job, uses)?;
        let id = self.botq.queue(asks).map_err(|e| match e {
            Fails::Refused(why) => Why::Broke(format!("{step}: rejected by botq: {why}")),
            Fails::Away(why) => Why::Later(why),
        })?;
        let ended = self.botq.wait(id).map_err(Why::Later)?;
        let mut log = self.botq.log(id).map_err(later)?;
        self.shop.log(m.image, step, &mut log).map_err(later)?;
        let passed = ended.state == State::Succeeded;
        if passed && step == "build" {
            // The request can return an earlier job whose files were deleted in the meantime to make room for others.
            if ended.emptied.is_some() {
                let why = format!("{step}: the files of job {id} were deleted in botq");
                return Err(Why::Broke(why));
            }
            self.botq.keep(id);
        }
        steps.push(Step {
            step: step.into(),
            id,
            job: job.into(),
            passed,
            state: ended.state,
            exit_code: ended.exit_code,
            image: ended.ran.map(|r| r.image),
            uses: uses.iter().map(|(n, id)| (n.clone(), *id)).collect(),
        });
        match (passed, ended.exit_code) {
            (true, _) => Ok(id),
            (_, Some(code)) => Err(Why::Not(format!(
                "{step}: job {id} failed with exit code {code}"
            ))),
            _ => {
                let how = match ended.state {
                    State::TimedOut => "timed out",
                    // Repeating the request would return the same job, so there is no point in waiting.
                    State::Cancelled => "was cancelled",
                    _ => {
                        let why = format!("{step}: job {id} ended without an exit code");
                        return Err(Why::Broke(why));
                    }
                };
                Err(Why::Not(format!("{step}: job {id} {how}")))
            }
        }
    }
}

#[cfg(test)]
#[path = "rounds_tests.rs"]
mod tests;
