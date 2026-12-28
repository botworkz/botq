//! The clients' calls. To anybody but its owner a job isn't there.

use std::{
    collections::BTreeMap,
    io,
    sync::{atomic::Ordering::Relaxed, Arc},
    time::Duration,
};

use botq_contract::{
    door::{plain, Answer, Ask, Line, Listing, Part, Queue, LISTED, LOG_BYTES, LOG_LINES},
    environment::Environment,
    job::{Job, Jobs, Which, FILE, FILE_MOST},
    pod,
    protocol::{Capacity, JobInfo, Node, Ran, Seen, Source, State, OTHER},
    store, validate, JobId, Record,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader},
    time::{sleep, timeout},
};

use crate::{
    cluster::Cluster,
    config::Config,
    life::Api,
    now,
    results::{File, Results},
    yaml,
};

pub type Said = Result<Answer, String>;

fn none(id: JobId) -> String {
    format!("no job {id}")
}

/// A store or a cluster that doesn't answer.
pub fn trouble(e: io::Error) -> String {
    format!("botq's own trouble, ask again: {e}")
}

fn unpushed(s: &Source) -> String {
    format!("{} has no commit {} here: push it first", s.repo, s.commit)
}

/// The form of a request, and whether its repository is one of those here.
pub fn checked(config: &Config, q: &Queue) -> Result<(), String> {
    validate::queue(q, config.issues)?;
    match &q.source {
        Some(s) if !config.repos.contains(&s.repo) => {
            let there = config.repos.join(", ");
            Err(format!("no repository {}; there are: {there}", s.repo))
        }
        _ => Ok(()),
    }
}

impl<R: Results + 'static, C: Cluster> Api<R, C> {
    /// The record of one of the owner's jobs, and what stands for its log if there is none.
    fn mine(&self, owner: &str, id: JobId) -> Result<(Record, Option<String>), String> {
        let jobs = self.jobs();
        let entry = jobs.get(&id).filter(|e| e.record.owner == owner);
        entry
            .map(|e| (e.record.clone(), e.note.clone()))
            .ok_or_else(|| none(id))
    }

    pub fn ended(&self, owner: &str, id: JobId) -> Result<Record, String> {
        let (record, _) = self.mine(owner, id)?;
        if record.job.state.is_done() {
            Ok(record)
        } else {
            Err(format!("job {id} hasn't ended"))
        }
    }

    /// Every call but `fetch`, which has bytes behind its answer. A wait writes to `w` too.
    pub async fn answer(
        self: &Arc<Self>,
        owner: &str,
        ask: Ask,
        w: &mut (impl AsyncWriteExt + Unpin),
    ) -> Answer {
        let said = match ask {
            Ask::Queue(q) => self.queue(owner, q).await,
            Ask::Status { id } => self.mine(owner, id).map(|(r, _)| Answer::Job(r.job)),
            Ask::Wait { id } => self.waited(owner, id, w).await,
            Ask::Log {
                id,
                from,
                lines,
                search,
            } => self.log(owner, id, from, lines, search).await,
            Ask::Cancel { id } => self.stop(owner, id),
            Ask::List => Ok(self.list(owner)),
            Ask::Capacity => self.capacity().await.map(Answer::Capacity),
            Ask::Made { id } => self.ended(owner, id).map(|r| {
                let more = r.made.len() > LISTED;
                Answer::Made(Listing {
                    files: r.made.into_iter().take(LISTED).collect(),
                    unread: Vec::new(),
                    more,
                })
            }),
            Ask::Drop { id } => self.dropped(owner, id).await,
            Ask::Fetch { .. } => Err("not by this way".into()),
        };
        said.unwrap_or_else(|message| Answer::Error { message })
    }

    /// The bytes of what a job uses, which come on top of the disk that it asked for.
    async fn weight(&self, owner: &str, uses: &BTreeMap<String, JobId>) -> Result<u64, String> {
        let mut sum = 0;
        for id in uses.values().copied() {
            let r = self.ended(owner, id)?;
            if r.job.state != State::Succeeded {
                return Err(format!("job {id} didn't succeed"));
            }
            // By the bucket's own rule they may have gone before their record.
            let there = self.results.list(&format!("{}made/", store::job(id))).await;
            let there = there.map_err(trouble)?;
            let has = |m: &botq_contract::door::Made| {
                let name = store::made(id, &m.path);
                there.iter().any(|(n, _)| Some(n) == name.as_ref())
            };
            if let Some(m) = r.made.iter().find(|m| !has(m)) {
                return Err(format!("job {id}'s {} is gone: build it again", m.path));
            }
            sum += r.made.iter().map(|m| m.size).sum::<u64>();
        }
        Ok(sum)
    }

    /// Whether this client may have one more job.
    fn within(&self, owner: &str) -> Result<(), String> {
        let most = self.config.each.jobs;
        let jobs = self.jobs();
        let has = jobs.values().filter(|e| e.record.owner == owner).count();
        if has < most {
            return Ok(());
        }
        Err(format!(
            "you have {has} jobs here, ended ones with them, and may have {most}: `drop` some"
        ))
    }

    /// The job that this client's request has made already. One that asks for something else by the same
    /// name would take that one's end for its own.
    fn known(&self, owner: &str, q: &Queue) -> Result<Option<JobInfo>, String> {
        let jobs = self.jobs();
        let again = |r: &&Record| r.owner == owner && r.request == q.request;
        let Some(r) = jobs.values().map(|e| &e.record).find(again) else {
            return Ok(None);
        };
        let job = &r.job;
        let same = match &q.job {
            Which::Named(n) => job.named.as_ref() == Some(n),
            Which::Whole(j) => {
                job.named.is_none() && job.ran.as_ref().is_some_and(|r| r.job == **j)
            }
        };
        if same && job.source == q.source {
            return Ok(Some(job.clone()));
        }
        let of = job.source.as_ref();
        let of = of.map_or(String::new(), |s| format!(" of {} at {}", s.repo, s.commit));
        Err(format!(
            "the request {} was for job {}, {}{of}, and this one asks for something else: \
             give it a name of its own",
            q.request,
            job.id,
            job.named.as_ref().unwrap_or(&job.runs),
        ))
    }

    /// The job that a call names or says, and the environment for it. A commit is only looked at if it has to be.
    async fn wanted(&self, owner: &str, q: &Queue) -> Result<(Job, &Environment), String> {
        let job = match (&q.job, &q.source) {
            (Which::Whole(job), _) => (**job).clone(),
            (Which::Named(_), None) => return Err("no commit".into()),
            (Which::Named(name), Some(s)) => {
                let file = self.repos.file(owner, &s.repo, &s.commit, FILE, FILE_MOST);
                let text = file.await.map_err(trouble)?.ok_or_else(|| unpushed(s))??;
                let jobs = yaml::read::<Jobs>(&text, FILE_MOST).and_then(|j| j.check().map(|()| j));
                let mut jobs = jobs.map_err(|e| format!("{FILE}: {}", plain(&e)))?.jobs;
                match jobs.remove(name) {
                    Some(job) => job,
                    None => {
                        let there: Vec<_> = jobs.into_keys().collect();
                        let there = plain(&there.join(", "));
                        return Err(format!("{FILE} has no job {name}; there are: {there}"));
                    }
                }
            }
        };
        let on = self.config.environments.find(&job.on)?;
        Ok((job, on))
    }

    pub async fn queue(self: &Arc<Self>, owner: &str, q: Queue) -> Said {
        // Its form first: what follows takes its words for names.
        checked(&self.config, &q)?;
        if let Some(job) = self.known(owner, &q)? {
            return Ok(Answer::Queued(job));
        }
        let (job, on) = self.wanted(owner, &q).await?;
        let settled = on.takes(&job, q.source.is_some())?;
        // Of `uses` the file's own check says it, but which fields are jobs is only known here.
        if matches!(q.job, Which::Named(_)) && !settled.uses.is_empty() {
            return Err(format!(
                "{FILE}: a job's number means nothing in a commit: ask for it in the call"
            ));
        }
        let mut size = settled.size;
        self.config.policy().holds(&size)?;
        // Before the lock, as a commit may take its time.
        let tree = match &q.source {
            None => None,
            Some(s) => {
                let tree = self.repos.tree(owner, &s.repo, &s.commit).await;
                Some(tree.map_err(trouble)?.ok_or_else(|| unpushed(s))?)
            }
        };
        let _alone = self.queueing.lock().await;
        if let Some(job) = self.known(owner, &q)? {
            return Ok(Answer::Queued(job));
        }
        self.within(owner)?;
        let bytes = match &tree {
            None => 0,
            Some(t) => t.file.metadata().map_err(trouble)?.len(),
        };
        self.has_share(owner, bytes).await?;
        size.disk += self.weight(owner, &settled.uses).await? + bytes;
        if size.disk > self.config.most.disk {
            return Err(format!(
                "with the files that it is given it needs {} MiB of disk, and a job has {} at most",
                size.disk >> 20,
                self.config.most.disk >> 20
            ));
        }
        let mut ran = Ran {
            job,
            image: settled.image,
            run: Vec::new(),
            uses: settled.uses,
            file: settled.file,
            files: settled.files,
            out: settled.out,
        };
        if on.closed.is_some() {
            ran.run = settled.run;
        }
        let mut id = self.next_id();
        loop {
            let record = Record {
                owner: owner.into(),
                request: q.request.clone(),
                job: JobInfo {
                    id,
                    on: on.name.clone(),
                    named: match &q.job {
                        Which::Named(n) => Some(n.clone()),
                        Which::Whole(_) => None,
                    },
                    runs: ran.line(),
                    source: q.source.clone(),
                    ran: Some(Box::new(ran.clone())),
                    name: q.name.clone(),
                    issue: q.issue.clone(),
                    state: State::Queued,
                    cpu_milli: size.cpu_milli,
                    memory: size.memory,
                    disk: size.disk,
                    duration_secs: size.timeout_secs,
                    queued_at: now(),
                    started_at: None,
                    finished_at: None,
                    exit_code: None,
                    node: None,
                    waits: None,
                    note: None,
                },
                made: Vec::new(),
            };
            let note = self.short(&record).await;
            let names = &self.config.names;
            let mut job = pod::job(id, on, owner, size, &ran.image, self.config.given(), names);
            let text = serde_json::to_string(&record).map_err(|e| e.to_string())?;
            job["metadata"]["annotations"] = serde_json::json!({ names.record(): text });
            // Before the Job, which an API that starts again goes on with.
            let name = store::tree(&record);
            if let Some(tree) = &tree {
                use std::io::Seek;
                let mut file = tree.file.try_clone().map_err(trouble)?;
                file.rewind().map_err(trouble)?;
                let file = tokio::fs::File::from_std(file);
                self.results
                    .put(&name, bytes, file)
                    .await
                    .map_err(trouble)?;
            }
            // Before the Job too: one in a namespace that a later API doesn't see keeps its number all the same.
            if let Err(e) = self.numbered(id).await {
                if tree.is_some() {
                    let _ = self.results.forget(&name).await;
                }
                return Err(trouble(e));
            }
            match self.created(job, &record).await {
                Ok(true) => {
                    let job = JobInfo {
                        note,
                        ..record.job.clone()
                    };
                    self.add(record);
                    tokio::spawn(self.clone().live(id));
                    return Ok(Answer::Queued(job));
                }
                made => {
                    // Its own file alone: the number may be another job's.
                    if tree.is_some() {
                        let _ = self.results.forget(&name).await;
                    }
                    // An id that is taken is a job that this API doesn't know. After an error there
                    // may still come to be one, so the number isn't given again either.
                    self.last.fetch_max(id, Relaxed);
                    made.map_err(trouble)?;
                    id += 1;
                }
            }
        }
    }

    /// Makes the Job. False if its number is another's.
    async fn created(&self, job: serde_json::Value, record: &Record) -> io::Result<bool> {
        let made = self.cluster.create(job).await;
        if let Ok(true) = made {
            return made;
        }
        // The Job may be there all the same, and then it is this one's.
        let mut tries = 0;
        loop {
            match self.cluster.has(record).await {
                Ok(true) => return Ok(true),
                Ok(false) => return made,
                Err(e) if tries == 2 => return Err(e),
                Err(_) => tries += 1,
            }
            sleep(self.every).await;
        }
    }

    /// An empty line at each look: a client that has gone fails it, and the wait ends.
    async fn waited(&self, owner: &str, id: JobId, w: &mut (impl AsyncWriteExt + Unpin)) -> Said {
        loop {
            let (record, _) = self.mine(owner, id)?;
            if record.job.state.is_done() {
                return Ok(Answer::Job(record.job));
            }
            let alive = async {
                w.write_all(b"\n").await?;
                w.flush().await
            };
            alive
                .await
                .map_err(|e| format!("nobody waits any more: {e}"))?;
            sleep(self.every).await;
        }
    }

    async fn log(
        &self,
        owner: &str,
        id: JobId,
        from: Option<u64>,
        lines: Option<usize>,
        search: Option<String>,
    ) -> Said {
        let (record, note) = self.mine(owner, id)?;
        match record.job.state {
            State::Queued => Ok(Part::new(from, lines, search).answer(false)),
            State::Running => self.running_log(id, from, lines, search).await,
            _ => {
                let mut part = Part::new(from, lines, search);
                match self.results.get(&store::log(id)).await {
                    Ok(Some(file)) => read_lines(file.bytes, &mut part).await.map_err(trouble)?,
                    Ok(None) => part.take(&note.unwrap_or("its log is gone from the store".into())),
                    Err(e) => return Err(trouble(e)),
                }
                Ok(part.answer(true))
            }
        }
    }

    /// The program in the pod answers, and the job may have written over it: only its form is
    /// believed, and its lines are made plain again.
    async fn running_log(
        &self,
        id: JobId,
        from: Option<u64>,
        lines: Option<usize>,
        search: Option<String>,
    ) -> Said {
        let mut args = vec![
            pod::LOG_OF.to_string(),
            from.unwrap_or(0).to_string(),
            lines.unwrap_or(50).clamp(1, LOG_LINES).to_string(),
        ];
        args.extend(search);
        let ask = async {
            let x = self.cluster.exec(id, &args).await?;
            let mut said = Vec::new();
            x.stdout
                .take(16 * LOG_BYTES as u64)
                .read_to_end(&mut said)
                .await?;
            io::Result::Ok(said)
        };
        let said = timeout(Duration::from_secs(20), ask)
            .await
            .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()))
            .map_err(trouble)?;
        match serde_json::from_slice(&said) {
            Ok(Answer::Log {
                lines,
                total,
                found,
                ..
            }) => Ok(Answer::Log {
                lines: lines
                    .into_iter()
                    .take(LOG_LINES)
                    .map(|l| Line {
                        n: l.n,
                        text: plain(&l.text),
                    })
                    .collect(),
                total,
                found,
                done: false,
            }),
            _ => Err(format!("job {id} gives no log now: ask again")),
        }
    }

    fn stop(&self, owner: &str, id: JobId) -> Said {
        let (record, _) = self.mine(owner, id)?;
        if record.job.state.is_done() || !self.cancel(id) {
            return Err(format!("job {id} has ended"));
        }
        Ok(Answer::Cancelled { id })
    }

    fn list(&self, owner: &str) -> Answer {
        let (mut jobs, mut others) = (Vec::new(), Vec::new());
        for Record { owner: of, job, .. } in self.jobs().values().map(|e| &e.record) {
            if of == owner {
                jobs.push(JobInfo {
                    ran: None,
                    ..job.clone()
                });
            } else if !job.state.is_done() {
                others.push(Seen {
                    id: job.id,
                    owner: of.clone(),
                    on: job.on.clone(),
                    issue: job.issue.clone().unwrap_or(OTHER.into()),
                    name: job.name.clone(),
                    state: job.state,
                    memory: Some(job.memory),
                    since: job.started_at.unwrap_or(job.queued_at),
                    node: job.node.clone(),
                    waits: job.waits.clone(),
                });
            }
        }
        Answer::Jobs { jobs, others }
    }

    /// Of what jobs may have on the nodes. What else runs there isn't known here.
    async fn capacity(&self) -> Result<Capacity, String> {
        let nodes = match &self.config.nodes {
            Some(n) => n.clone(),
            None => self.cluster.nodes().await.map_err(|e| {
                eprintln!("the build nodes: {e}");
                "the cluster doesn't say what its build nodes have".to_owned()
            })?,
        };
        let mut c = Capacity::default();
        let mut on = BTreeMap::<String, (u64, u64, u64)>::new();
        for e in self.jobs().values() {
            let job = &e.record.job;
            match job.state {
                State::Running => {
                    c.running += 1;
                    c.committed_cpu_milli += job.cpu_milli;
                    c.committed_memory += job.memory;
                    let there = on.entry(job.node.clone().unwrap_or_default()).or_default();
                    *there = (there.0 + job.cpu_milli, there.1 + job.memory, there.2 + 1);
                }
                State::Queued => c.queued += 1,
                _ => {}
            }
        }
        for n in nodes {
            let (cpu, memory, running) = on.get(&n.name).copied().unwrap_or_default();
            let node = Node {
                name: n.name,
                capacity_cpu_milli: n.cpu_milli,
                capacity_memory: n.memory,
                free_cpu_milli: n.cpu_milli.saturating_sub(cpu),
                free_memory: n.memory.saturating_sub(memory),
                running,
            };
            c.capacity_cpu_milli += node.capacity_cpu_milli;
            c.capacity_memory += node.capacity_memory;
            c.free_cpu_milli += node.free_cpu_milli;
            c.free_memory += node.free_memory;
            c.nodes.push(node);
        }
        Ok(c)
    }

    async fn dropped(&self, owner: &str, id: JobId) -> Said {
        self.ended(owner, id)?;
        let _alone = self.queueing.lock().await;
        let user = self.user(&self.jobs(), id);
        if let Some(user) = user {
            return Err(format!(
                "job {user} uses what job {id} made, and hasn't ended"
            ));
        }
        let freed = self.remove(id).await.map_err(trouble)?;
        Ok(Answer::Dropped { id, freed })
    }

    /// All of an ended job's, for good. What holds `queueing` calls this.
    pub async fn remove(&self, id: JobId) -> io::Result<u64> {
        let freed = self.results.remove(id).await?;
        self.jobs().remove(&id);
        Ok(freed)
    }

    /// Keeps in the store that this number is given.
    async fn numbered(&self, id: JobId) -> io::Result<()> {
        let last = id.to_string();
        let put = self
            .results
            .put(store::LAST, last.len() as u64, last.as_bytes());
        put.await
    }

    /// A file of an ended job.
    pub async fn file(&self, owner: &str, id: JobId, path: &str) -> Result<File<R::Bytes>, String> {
        let record = self.ended(owner, id)?;
        let name = store::made(id, path).filter(|_| record.made.iter().any(|m| m.path == path));
        let name = name.ok_or(format!("job {id} has no file {path:?}: `made` lists them"))?;
        let file = self.results.get(&name).await.map_err(trouble)?;
        file.ok_or(format!("{path:?} of job {id} is gone from the store"))
    }
}

/// Each line into the part, and of a line without an end no more than a start.
pub async fn read_lines(from: impl AsyncRead + Unpin, part: &mut Part) -> io::Result<()> {
    const MOST: usize = 64 * 1024;
    let mut from = BufReader::new(from);
    let mut line = Vec::new();
    let mut open = false;
    loop {
        let got = from.fill_buf().await?;
        if got.is_empty() {
            break;
        }
        let end = got.iter().position(|b| *b == b'\n');
        let text = &got[..end.unwrap_or(got.len())];
        line.extend_from_slice(&text[..text.len().min(MOST - line.len())]);
        let used = text.len() + usize::from(end.is_some());
        from.consume(used);
        open = end.is_none();
        if !open {
            part.take(&String::from_utf8_lossy(&line));
            line.clear();
        }
    }
    if open {
        part.take(&String::from_utf8_lossy(&line));
    }
    Ok(())
}
