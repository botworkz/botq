//! A job's life, from its Job to its record: one task for each, which begins again for the Jobs that
//! are there when the API starts.

use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
        Arc, Mutex, MutexGuard, Weak,
    },
    time::Duration,
};

use botq_contract::{
    door::{plain, Made},
    environment::FILES_MOST,
    parcel::Next,
    pod::{self, HAS, LEAVE, PUT, TAKE, WAIT},
    protocol::{JobInfo, Ran, State},
    sink::{Sending, Sent},
    store, End, JobId, Record, Work,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader},
    sync::watch,
    time::{sleep, timeout, Instant},
};

use crate::{
    cluster::{Cluster, Exec, Pod},
    config::Config,
    now,
    repos::Repos,
    results::Results,
    sinks::Sinks,
    still::Still,
    summed::Summed,
};

/// In seconds.
pub const DAY: u64 = 24 * 3600;

/// How many files one job may leave, its log with them and whatever its environment says, and how many bytes their
/// names may have together: those of all jobs are in memory.
const FILES: usize = FILES_MOST as usize + 1;
const NAMES: usize = 256 << 10;

/// What isn't mended by asking again: after how many tries, and why.
#[derive(Debug)]
struct Refused(u32, String);

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.1.fmt(f)
    }
}

impl std::error::Error for Refused {}

pub fn refused(why: String) -> io::Error {
    io::Error::other(Refused(1, why))
}

fn for_good(e: &io::Error, tries: u32) -> bool {
    let refused = e.get_ref().and_then(|e| e.downcast_ref::<Refused>());
    refused.is_some_and(|r| tries >= r.0)
}

/// 50 minutes, by `every`: a pod has an hour more than its job (`pod::SPARE_SECS`).
const GIVES_UP: u32 = 1500;

/// A wait is asked again after so long, as a stream on which nothing comes is ended after hours.
const ASKED_AGAIN: Duration = Duration::from_secs(20 * 60);

pub struct Entry {
    pub record: Record,
    /// Why there is no log in the store.
    pub note: Option<String>,
    cancel: watch::Sender<bool>,
    /// Notifies waiting clients. It is dropped with the entry, which also wakes them.
    progress: watch::Sender<Progress>,
}

/// The part of a record that clients can wait for.
#[derive(Clone, Copy, PartialEq)]
pub struct Progress {
    state: State,
    sends: bool,
}

impl Progress {
    pub fn of(job: &JobInfo) -> Progress {
        Progress {
            state: job.state,
            sends: job.sent.as_ref().is_some_and(|s| s.state == Sending::Waits),
        }
    }

    /// Whether the job has finished. With `sent`, also whether no more files are being sent.
    pub fn is_over(self, sent: bool) -> bool {
        self.state.is_done() && !(sent && self.sends)
    }
}

pub struct Api<R, C> {
    pub config: Config,
    pub repos: Repos,
    pub results: R,
    pub cluster: C,
    pub sinks: Sinks,
    /// The interval between two checks of a pod.
    pub every: Duration,
    jobs: Mutex<BTreeMap<JobId, Entry>>,
    /// One queues at a time: of two with the same request the second finds the first.
    pub queueing: tokio::sync::Mutex<()>,
    /// The highest number that a job has or had.
    pub last: AtomicU64,
    /// Whether the last read of other pods' requests succeeded. Used to log only changes.
    pub knows_others: AtomicBool,
}

/// How a job came out. An error of `run` is one that the job isn't to blame for, in words.
struct Outcome {
    state: State,
    exit_code: Option<i32>,
    made: Vec<Made>,
    /// What its owner had better know.
    note: Option<String>,
}

/// What the store has of a job.
#[derive(Default)]
pub struct Kept {
    pub made: Vec<Made>,
    /// How many files there were for which it had not asked.
    pub others: usize,
}

fn args(words: &[&str]) -> Vec<String> {
    words.iter().map(|w| w.to_string()).collect()
}

/// All that a program says, up to `most` bytes, once it has ended well.
async fn heard(x: Exec, most: u64) -> io::Result<Vec<u8>> {
    let mut said = Vec::new();
    x.stdout.take(most).read_to_end(&mut said).await?;
    match x.code.await? {
        0 => Ok(said),
        n => Err(io::Error::other(format!("exit code {n}"))),
    }
}

impl<R: Results + 'static, C: Cluster> Api<R, C> {
    /// Reads what there is, and goes on with every job that hasn't ended.
    pub async fn start(
        config: Config,
        repos: Repos,
        results: R,
        cluster: C,
        every: Duration,
    ) -> io::Result<Arc<Self>> {
        let ended = results.records().await?;
        let last = match results.get(store::LAST).await? {
            Some(f) => {
                let mut text = String::new();
                f.bytes.take(20).read_to_string(&mut text).await?;
                text.parse().unwrap_or(0)
            }
            None => 0,
        };
        let there = cluster.jobs().await?;
        let api = Arc::new(Api {
            config,
            repos,
            results,
            cluster,
            sinks: Sinks::new().map_err(io::Error::other)?,
            every,
            jobs: Mutex::default(),
            queueing: tokio::sync::Mutex::default(),
            last: AtomicU64::new(last),
            knows_others: AtomicBool::new(true),
        });
        for record in ended {
            let (id, now) = (record.job.id, Progress::of(&record.job));
            api.add(record);
            if now.sends {
                let api = api.clone();
                tokio::spawn(async move { api.send(id).await });
            }
        }
        for record in there {
            let id = record.job.id;
            if api.jobs().contains_key(&id) {
                let api = api.clone();
                tokio::spawn(async move { api.clean(id).await });
            } else {
                api.add(record);
                tokio::spawn(api.clone().live(id));
            }
        }
        tokio::spawn(Api::release(Arc::downgrade(&api)));
        Ok(api)
    }

    /// Releases waiting jobs periodically, for as long as the API runs.
    async fn release(api: Weak<Self>) {
        let mut said = String::new();
        while let Some(api) = api.upgrade() {
            let queued = |e: &Entry| e.record.job.state == State::Queued;
            let some = api.jobs().values().any(queued);
            let why = match some {
                true => api.cluster.release().await.err().map(|e| e.to_string()),
                false => None,
            };
            // Log each error only once.
            let why = why.unwrap_or_default();
            if !why.is_empty() && why != said {
                eprintln!("who is next: {why}");
            }
            said = why;
            let every = api.every;
            drop(api);
            sleep(every).await;
        }
    }

    pub fn jobs(&self) -> MutexGuard<'_, BTreeMap<JobId, Entry>> {
        let mut jobs = self.jobs.lock().unwrap_or_else(|e| e.into_inner());
        let old = now().saturating_sub(self.config.times.kept_days * DAY);
        jobs.retain(|_, e| e.record.job.finished_at.is_none_or(|t| t > old));
        jobs
    }

    pub fn add(&self, record: Record) {
        self.last.fetch_max(record.job.id, Relaxed);
        let entry = Entry {
            progress: watch::Sender::new(Progress::of(&record.job)),
            record,
            note: None,
            cancel: watch::Sender::new(false),
        };
        self.jobs().insert(entry.record.job.id, entry);
    }

    pub fn next_id(&self) -> JobId {
        let floor = self.config.numbers.map_or(1, |n| n.floor(now()));
        floor.max(self.last.load(Relaxed) + 1)
    }

    /// True if there is such a job, which then ends as cancelled if it hasn't ended by itself.
    pub fn cancel(&self, id: JobId) -> bool {
        let jobs = self.jobs();
        jobs.get(&id).is_some_and(|e| {
            e.cancel.send_replace(true);
            true
        })
    }

    /// Changes a job's record. All changes have to be made here, so that waiting clients are notified.
    pub fn change(&self, id: JobId, f: impl FnOnce(&mut Entry)) {
        if let Some(e) = self.jobs().get_mut(&id) {
            f(e);
            let is = Progress::of(&e.record.job);
            e.progress
                .send_if_modified(|was| std::mem::replace(was, is) != is);
        }
    }

    pub fn progress(&self, id: JobId) -> Option<watch::Receiver<Progress>> {
        self.jobs().get(&id).map(|e| e.progress.subscribe())
    }

    /// Handles a job after its Job has been created. Only this ends the job and sends its output files.
    pub async fn live(self: Arc<Self>, id: JobId) {
        self.to_its_end(id).await;
        self.send(id).await;
    }

    async fn to_its_end(&self, id: JobId) {
        let Some((record, mut cancel)) = self
            .jobs()
            .get(&id)
            .map(|e| (e.record.clone(), e.cancel.subscribe()))
        else {
            return;
        };
        let ended = tokio::select! {
            ended = self.run(&record) => ended,
            _ = cancel.wait_for(|c| *c) => Ok(Outcome {
                state: State::Cancelled,
                exit_code: None,
                made: Vec::new(),
                note: None,
            }),
        };
        let mut note = None;
        let out = match ended {
            Ok(out) if out.state != State::Cancelled => out,
            other => {
                let cancelled = other.is_ok();
                let (mut out, why) = match other {
                    Ok(out) => (out, "cancelled".to_string()),
                    Err(why) => (
                        Outcome {
                            state: State::Failed,
                            exit_code: None,
                            made: Vec::new(),
                            note: None,
                        },
                        why,
                    ),
                };
                // Another API may have ended it, as this one's time was over or its own begins.
                let mut theirs = self.written(id).await;
                let mut tries = 0;
                while theirs.is_err() && !cancelled && tries < 12 {
                    tries += 1;
                    sleep(self.every * 15).await;
                    theirs = self.written(id).await;
                }
                if let Ok(Some(theirs)) = theirs {
                    self.change(id, |e| e.record = theirs);
                    return;
                }
                let why = plain(&why);
                if !cancelled {
                    out.note = Some(why.clone());
                }
                let why = format!("botq-api: {why}");
                // What was kept of it goes, which also makes room in a store that is full. If it can't be
                // told whether another API ended it, it stays for its days.
                let removed = match theirs {
                    Err(e) if !cancelled => Err(e),
                    _ => self.results.remove(id).await.map(drop),
                };
                if let Err(e) = removed {
                    eprintln!("job {id}: {e}");
                }
                // What the container said is all there is.
                let mut log = self.cluster.said(id).await.unwrap_or_default();
                if !log.is_empty() && !log.ends_with('\n') {
                    log.push('\n');
                }
                log.push_str(&format!("{why}\n"));
                let (name, size) = (store::log(id), log.len() as u64);
                if let Err(e) = self.results.put(&name, size, log.as_bytes()).await {
                    note = Some(format!("{why}; and the store took no log: {e}"));
                }
                out
            }
        };
        let mut record = record;
        self.change(id, |e| {
            let job = &mut e.record.job;
            job.state = out.state;
            job.exit_code = out.exit_code;
            job.finished_at = Some(now());
            job.waits = None;
            if let Some(n) = out.note {
                job.note = Some(job.note.take().map_or(n.clone(), |o| format!("{o}; {n}")));
            }
            let to = job.ran.as_ref().and_then(|r| r.to.as_ref());
            let goes = to.filter(|_| out.state == State::Succeeded && !out.made.is_empty());
            job.sent = goes.map(|place| Sent {
                to: place.to.sink.clone(),
                state: Sending::Waits,
                files: 0,
                note: None,
            });
            e.record.made = out.made;
            e.note = note;
            record = e.record.clone();
        });
        // Its owner has the answer by now. Until the store has it too, the Job stays, so that an API
        // that starts again finds it. A cancelled one would run on then, so its Job goes at once.
        let written = async {
            while let Err(e) = self.results.end(&record).await {
                eprintln!("job {id}: its record isn't written: {e}");
                sleep(self.every * 15).await;
            }
        };
        if record.job.state == State::Cancelled {
            tokio::join!(written, self.clean(id));
        } else {
            written.await;
            self.clean(id).await;
        }
        // Dropped before its record was there, it would be back at the next start, without its files.
        if !self.jobs().contains_key(&id) {
            let _ = self.results.remove(id).await;
        }
    }

    /// The record that the store has of a job.
    async fn written(&self, id: JobId) -> io::Result<Option<Record>> {
        let Some(mut file) = self.results.get(&store::record(id)).await? else {
            return Ok(None);
        };
        let mut text = Vec::new();
        file.bytes.read_to_end(&mut text).await?;
        serde_json::from_slice(&text)
            .map(Some)
            .map_err(io::Error::other)
    }

    /// The pod may end, and its Job goes: as long as it is there, its room is taken.
    async fn clean(&self, id: JobId) {
        let leave = async {
            let x = self.cluster.exec(id, &args(&[LEAVE])).await?;
            heard(x, 1024).await
        };
        let _ = timeout(Duration::from_secs(10), leave).await;
        while let Err(e) = self.cluster.delete(id).await {
            eprintln!("job {id}: its Job isn't deleted: {e}");
            sleep(self.every * 15).await;
        }
    }

    async fn run(&self, record: &Record) -> Result<Outcome, String> {
        let id = record.job.id;
        let (since, node) = loop {
            match self.cluster.pod(id).await {
                Ok(Pod::Runs(since, node)) => break (since, node),
                Ok(Pod::Over(why)) => return Err(format!("its pod didn't start: {why}")),
                Ok(Pod::Waits(why)) => {
                    let why = why.map(|w| plain(&w));
                    self.change(id, |e| e.record.job.waits = why);
                }
                Err(e) => eprintln!("job {id}: {e}"),
            }
            sleep(self.every).await;
        };
        self.change(id, |e| {
            let job = &mut e.record.job;
            job.state = State::Running;
            job.started_at = Some(since);
            job.node = node;
            job.waits = None;
        });
        self.often(id, "its files didn't get to it", None, || self.put(record))
            .await?;
        // With the days it would go by itself.
        let _ = self.results.forget(&store::tree(record)).await;
        let end = self
            .often(id, "its end isn't known", None, || self.wait(id))
            .await?;
        let mut state = end.state();
        let Kept { made, others } = self.kept(record, state == State::Succeeded).await?;
        let mut notes = Vec::new();
        let file = record.job.ran.as_ref().and_then(|r| r.file.as_ref());
        if let Some(file) = file.filter(|f| !made.iter().any(|m| m.path == **f)) {
            if state == State::Succeeded {
                state = State::Failed;
                notes.push(format!("it left no {file}, which it has to"));
            }
        }
        if others > 0 {
            notes.push(format!(
                "it left {others} files for which it didn't ask by `out`, and they aren't kept"
            ));
        }
        Ok(Outcome {
            state,
            exit_code: end.exit_code,
            made,
            note: (!notes.is_empty()).then(|| notes.join("; ")),
        })
    }

    /// Tries again for as long as the pod is there, most of the hour that it has beyond its job's: the
    /// API server or the store may be away. With `from` that time counts from there, however long one try
    /// took: the pod may be what draws them out.
    pub async fn often<T, F: std::future::Future<Output = io::Result<T>>>(
        &self,
        id: JobId,
        what: &str,
        from: Option<Instant>,
        f: impl Fn() -> F,
    ) -> Result<T, String> {
        let mut tries = 0;
        let mut since = from.unwrap_or_else(Instant::now);
        loop {
            let began = Instant::now();
            let e = match f().await {
                Ok(t) => return Ok(t),
                Err(e) => e,
            };
            // One that went well for minutes is a new trouble.
            if from.is_none() && began.elapsed() > self.every * 150 {
                (tries, since) = (0, began);
            }
            if let Ok(Pod::Over(why)) = self.cluster.pod(id).await {
                return Err(format!("its pod ended: {why}"));
            }
            tries += 1;
            if since.elapsed() > self.every * GIVES_UP || for_good(&e, tries) {
                return Err(format!("{what}: {e}"));
            }
            eprintln!("job {id}: {what}: {e}");
            sleep(self.every * tries.min(12) * 5).await;
        }
    }

    async fn put(&self, record: &Record) -> io::Result<()> {
        let x = self.cluster.exec(record.job.id, &args(&[PUT])).await?;
        let fed = self.feed(record, &mut self.moves(x.stdin)).await;
        // One that has started takes nothing more, so feeding it fails, and its code says why. A
        // parcel that was cut off for another reason has no code to wait for, nor has a line that is dead.
        let soon = Duration::from_secs(match &fed {
            Ok(()) => 600,
            Err(e) if e.kind() == io::ErrorKind::TimedOut => 0,
            Err(_) => 10,
        });
        let code = timeout(soon, x.code).await;
        match (fed, code) {
            (_, Ok(Ok(HAS))) => Ok(()),
            (Ok(()), Ok(Ok(0))) => Ok(()),
            (Err(e), _) | (_, Ok(Err(e))) => Err(e),
            (_, Ok(Ok(n))) => Err(io::Error::other(Refused(12, format!("exit code {n}")))),
            (_, Err(_)) => Err(io::ErrorKind::TimedOut.into()),
        }
    }

    /// For what goes to a pod or comes from it: some of it does, all the time. A minute without is none.
    fn moves<S: Unpin>(&self, stream: S) -> Still<S> {
        Still::new(stream, self.every * 30)
    }

    async fn feed(&self, record: &Record, to: &mut (impl AsyncWriteExt + Unpin)) -> io::Result<()> {
        let job = &record.job;
        let ran = ran(record)?;
        let work = Work {
            id: job.id,
            command: ran.command().to_vec(),
            asked: ran.job.ask.clone(),
            source: job.source.clone(),
            cpu_milli: job.cpu_milli,
            memory: job.memory,
            disk: job.disk,
            timeout_secs: job.duration_secs,
        };
        let work = serde_json::to_vec(&work)?;
        self.one(to, "job.json", work.len() as u64, &work[..])
            .await?;
        let mut from = Vec::new();
        if job.source.is_some() {
            from.push((store::tree(record), "tree.tar".to_string()));
        }
        for (dir, &used) in &ran.uses {
            // Its files as they were when this one was queued: they are its owner's, and an ended
            // job's don't change.
            let made = self.jobs().get(&used).map(|e| e.record.made.clone());
            for m in made.ok_or_else(|| gone(&format!("job {used}")))? {
                let name = store::made(used, &m.path).ok_or_else(|| gone(&m.path))?;
                from.push((name, format!("uses/{dir}/{}", m.path)));
            }
        }
        for (name, path) in from {
            let file = self.results.get(&name).await?.ok_or_else(|| gone(&name))?;
            self.one(to, &path, file.size, file.bytes).await?;
        }
        for (dir, kept) in &ran.kept {
            self.hand(&record.owner, dir, kept, to).await?;
        }
        to.write_all(Next::End.line().as_bytes()).await?;
        to.shutdown().await
    }

    pub async fn one(
        &self,
        to: &mut (impl AsyncWriteExt + Unpin),
        path: &str,
        size: u64,
        bytes: impl AsyncRead + Unpin,
    ) -> io::Result<()> {
        let path = path.to_string();
        to.write_all(Next::File { path, size }.line().as_bytes())
            .await?;
        match tokio::io::copy(&mut bytes.take(size), to).await? {
            n if n == size => Ok(()),
            _ => Err(io::ErrorKind::UnexpectedEof.into()),
        }
    }

    async fn wait(&self, id: JobId) -> io::Result<End> {
        let mut cut_off = false;
        loop {
            let x = self.cluster.exec(id, &args(&[WAIT])).await?;
            match timeout(ASKED_AGAIN, heard(x, 4096)).await {
                Ok(Ok(said)) => return serde_json::from_slice(&said).map_err(io::Error::other),
                Ok(Err(e)) if cut_off => return Err(e),
                // The program ends all in the pod with the job, this wait too, and knows the end then.
                Ok(Err(_)) => cut_off = true,
                Err(_) => continue,
            }
            sleep(self.every).await;
        }
    }

    /// Everything here was written by whatever the job ran: it names no file but the log and what
    /// it made, and has no more room in the store than it had disk. If the store hasn't the room, the
    /// inner error is how much all of it takes: the rest is read for its size alone.
    /// Of what it made only that is kept for which it asked.
    /// `again`: what an earlier try has left goes first. Not at this API's first, as another that
    /// is about to end may have just put it there.
    pub async fn take(&self, record: &Record, again: bool) -> io::Result<Result<Kept, u64>> {
        let id = record.job.id;
        let ran = ran(record)?;
        if again {
            // This one's names may be others, and then each try would leave its own.
            let made = format!("{}made/", store::job(id));
            for (name, _) in self.results.list(&store::job(id)).await? {
                if name == store::log(id) || name.starts_with(&made) {
                    self.results.forget(&name).await?;
                }
            }
        }
        let x = self.cluster.exec(id, &args(&[TAKE])).await?;
        let mut from = BufReader::new(self.moves(x.stdout));
        let (mut kept, mut names) = (Kept::default(), BTreeSet::new());
        let mut out = 0;
        let mut named = 0;
        let mut left = record.job.disk + pod::BESIDE;
        // Looked at before a file is written, as the store itself says no only after it.
        let free = self.free(&record.owner, id).await?;
        let (mut need, mut full) = (0, false);
        loop {
            let mut line = String::new();
            (&mut from).take(8 * 1024).read_line(&mut line).await?;
            let line = line
                .strip_suffix('\n')
                .ok_or(io::ErrorKind::UnexpectedEof)?;
            let (path, size) = match Next::read(line).map_err(|e| refused(e.to_string()))? {
                Next::End if full => return Ok(Err(need)),
                Next::End => return Ok(Ok(kept)),
                Next::File { path, size } => (path, size),
            };
            let name = match path.strip_prefix("made/") {
                Some(p) => store::made(id, p),
                None => (path == "log").then(|| store::log(id)),
            };
            let name = name.filter(|_| is_new(&mut names, &path));
            let name = name.ok_or_else(|| refused(format!("it sent {path:?}")))?;
            named += path.len();
            if names.len() > FILES || named > NAMES {
                return Err(refused(format!(
                    "a job may leave {} files, with {} KiB of names",
                    FILES - 1,
                    NAMES >> 10
                )));
            }
            let over = || refused("it made more than the disk that it asked for".into());
            left = left.checked_sub(size).ok_or_else(over)?;
            if let Some(p) = path.strip_prefix("made/") {
                if ran.file.as_ref().map_or(ran.files == 0, |f| f != p) {
                    kept.others += 1;
                    let mut bytes = (&mut from).take(size);
                    tokio::io::copy(&mut bytes, &mut tokio::io::sink()).await?;
                    if bytes.limit() > 0 {
                        return Err(io::ErrorKind::UnexpectedEof.into());
                    }
                    continue;
                }
                out += size;
                if kept.made.len() >= ran.files as usize || out > ran.out {
                    return Err(refused(format!(
                        "it left more than it may here: {} files, with {} bytes",
                        ran.files, ran.out
                    )));
                }
            }
            need += size;
            full |= free.is_some_and(|f| f < need);
            let mut bytes = Summed::new((&mut from).take(size));
            if !full {
                match self.results.put(&name, size, &mut bytes).await {
                    // Others took it meanwhile, or it isn't known how much there is.
                    Err(e) if e.kind() == io::ErrorKind::StorageFull => {
                        full = true;
                        need = need.max(self.free(&record.owner, id).await?.unwrap_or(0) + 1);
                    }
                    put => put?,
                }
            }
            if full {
                tokio::io::copy(&mut bytes, &mut tokio::io::sink()).await?;
            }
            let (bytes, sum) = bytes.sum();
            if bytes.limit() > 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            if let Some(path) = path.strip_prefix("made/") {
                let path = path.to_string();
                kept.made.push(Made {
                    path,
                    size,
                    sha256: Some(sum),
                    at: None,
                });
            }
        }
    }
}

fn ran(record: &Record) -> io::Result<&Ran> {
    let ran = record.job.ran.as_deref();
    ran.ok_or_else(|| refused("its record doesn't say what it is".into()))
}

fn gone(what: &str) -> io::Error {
    refused(format!("{what} isn't in the store"))
}

/// Whether a path is neither there already nor a directory of one that is, nor under one.
fn is_new(names: &mut BTreeSet<String>, path: &str) -> bool {
    let above = path
        .match_indices('/')
        .any(|(i, _)| names.contains(&path[..i]));
    let under = format!("{path}/");
    let below = names
        .range(under.clone()..)
        .next()
        .is_some_and(|n| n.starts_with(&under));
    !above && !below && names.insert(path.to_string())
}
