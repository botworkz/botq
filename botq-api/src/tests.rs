//! The API as a client sees it, by its socket, with a stand-in for the cluster and one for the store.

use std::{
    collections::BTreeMap,
    future::Future,
    io::{self, Cursor},
    path::PathBuf,
    process::Command,
    sync::{Arc, Mutex},
    time::Duration,
};

use botq_contract::{
    door::{request, Answer, Ask, Line, Queue, ASK},
    job::Which,
    parcel, pod,
    protocol::{Amount, JobInfo, Source, State},
    store, JobId, Record,
};
use serde_json::{json, Value};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
};

use crate::{
    cluster::{Cluster, Exec, Node, Pod},
    config::Config,
    life::{Api, DAY},
    now,
    repos::Repos,
    results::{File, Results},
};

pub fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("botq-api-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).expect("a directory");
    d
}

pub type Files = BTreeMap<String, Vec<u8>>;

/// The store: its files, and how many bytes it takes.
#[derive(Clone)]
pub struct Shelf(pub Arc<Mutex<Files>>, pub usize);

impl Shelf {
    fn names(&self) -> Vec<String> {
        self.0.lock().expect("files").keys().cloned().collect()
    }

    /// While a file has this name the store takes and gives nothing.
    fn there(&self) -> io::Result<()> {
        match self.0.lock().expect("files").contains_key(AWAY) {
            true => Err(io::Error::other("the store is away")),
            false => Ok(()),
        }
    }

    fn away(&self, is: bool) {
        let mut files = self.0.lock().expect("files");
        match is {
            true => files.insert(AWAY.into(), Vec::new()),
            false => files.remove(AWAY),
        };
    }
}

const AWAY: &str = "away";
/// While a file with this name exists, no file can be deleted.
const STUCK: &str = "stuck";

impl Results for Shelf {
    type Bytes = Cursor<Vec<u8>>;

    async fn put(
        &self,
        name: &str,
        size: u64,
        bytes: impl AsyncRead + Send + Unpin,
    ) -> io::Result<()> {
        self.there()?;
        let mut all = Vec::new();
        bytes.take(size).read_to_end(&mut all).await?;
        if all.len() as u64 != size {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        let mut files = self.0.lock().expect("files");
        if files.values().map(Vec::len).sum::<usize>() + all.len() > self.1 {
            return Err(io::ErrorKind::StorageFull.into());
        }
        files.insert(name.into(), all);
        Ok(())
    }

    async fn end(&self, record: &Record) -> io::Result<()> {
        self.there()?;
        let text = serde_json::to_vec(record)?;
        let name = store::record(record.job.id);
        self.0.lock().expect("files").insert(name, text);
        Ok(())
    }

    async fn records(&self) -> io::Result<Vec<Record>> {
        let files = self.0.lock().expect("files");
        let of = files.iter().filter(|(n, _)| n.ends_with("/record.json"));
        Ok(of
            .map(|(_, t)| serde_json::from_slice(t).expect("a record"))
            .collect())
    }

    async fn get(&self, name: &str) -> io::Result<Option<File<Self::Bytes>>> {
        self.there()?;
        let found = self.0.lock().expect("files").get(name).cloned();
        Ok(found.map(|b| File {
            size: b.len() as u64,
            bytes: Cursor::new(b),
        }))
    }

    fn address(&self, name: &str) -> io::Result<String> {
        Ok(format!("http://store/{name}?signed"))
    }

    async fn list(&self, prefix: &str) -> io::Result<Vec<(String, u64)>> {
        let files = self.0.lock().expect("files");
        let of = files.iter().filter(|(n, _)| n.starts_with(prefix));
        Ok(of.map(|(n, b)| (n.clone(), b.len() as u64)).collect())
    }

    async fn forget(&self, name: &str) -> io::Result<()> {
        if self.0.lock().expect("files").contains_key(STUCK) {
            return Err(io::Error::other("the store deletes nothing"));
        }
        self.0.lock().expect("files").remove(name);
        Ok(())
    }

    async fn remove(&self, id: JobId) -> io::Result<u64> {
        self.there()?;
        let mut freed = 0;
        self.0.lock().expect("files").retain(|n, b| {
            let of = n.starts_with(&store::job(id));
            freed += if of { b.len() as u64 } else { 0 };
            !of
        });
        Ok(freed)
    }
}

/// What the job in a pod comes to.
#[derive(Clone, Default)]
pub struct Plan {
    /// The jobs are there, in a namespace that the API doesn't know: no list has them, and their names are free.
    unseen: bool,
    /// It never gets room.
    waits: bool,
    /// Nor does this one, whatever the others get.
    held: Option<JobId>,
    /// It runs until it is told to end.
    holds: bool,
    /// The pod dies once the job has started.
    dies: bool,
    /// So many of the next waits are ended with the job, and don't say how it was.
    cut: usize,
    /// So many of the next streams, to it or from it, stand still in the middle.
    stands: usize,
    /// So many of the next times that it is asked for its files, it breaks off after one, whose name is
    /// another each time.
    torn: usize,
    /// It breaks off each time, after eleven minutes in which something came all the while.
    drips: bool,
    /// The next Job's answer is lost: the call fails, or finds its own Job when it is made again. With
    /// `None` for the Job, there is none.
    lost: Option<Lost>,
    /// So many of the next deletes find no API server.
    undeleted: usize,
    /// The command's output, if it isn't the default two lines.
    says: Option<&'static str>,
    made: Files,
    /// The published totals of what other pods request.
    sums: Option<String>,
    /// Reading the totals never returns.
    slow_sums: bool,
}

#[derive(Clone, Copy, PartialEq)]
enum Lost {
    Made,
    MadeTwice,
    NotMade,
}

#[derive(Default)]
pub struct Inside {
    jobs: BTreeMap<JobId, Value>,
    /// What each pod was sent.
    pub given: BTreeMap<JobId, Files>,
    /// How often a pod was asked for what it made.
    takes: usize,
    /// And how often for its end.
    waits: usize,
    plan: Plan,
}

/// The cluster: a Job runs at once, and its pod has a program that does as CONTRACT.md says.
#[derive(Clone, Default)]
pub struct Ship(Arc<Mutex<Inside>>);

impl Ship {
    pub fn inside<T>(&self, f: impl FnOnce(&mut Inside) -> T) -> T {
        f(&mut self.0.lock().expect("inside"))
    }

    /// For ever, if it is this one's turn.
    async fn stands(&self) {
        let turn = self.inside(|i| {
            let turn = i.plan.stands > 0;
            i.plan.stands -= usize::from(turn);
            turn
        });
        if turn {
            std::future::pending::<()>().await;
        }
    }
}

impl Cluster for Ship {
    async fn create(&self, job: Value) -> io::Result<bool> {
        let name = job["metadata"]["name"].as_str().expect("a name");
        let id = name
            .strip_prefix("job-")
            .expect("job-ID")
            .parse()
            .expect("an id");
        self.inside(|i| {
            let lost = i.plan.lost.take();
            if i.jobs.contains_key(&id) && !i.plan.unseen {
                return Ok(false);
            }
            if lost != Some(Lost::NotMade) {
                i.jobs.insert(id, job);
            }
            match lost {
                None => Ok(true),
                Some(Lost::MadeTwice) => Ok(false),
                Some(_) => Err(io::ErrorKind::ConnectionReset.into()),
            }
        })
    }

    async fn has(&self, r: &Record) -> io::Result<bool> {
        let all = self.jobs().await?;
        let mut all = all.iter().filter(|t| t.job.id == r.job.id);
        Ok(all.any(|t| t.owner == r.owner && t.request == r.request))
    }

    async fn jobs(&self) -> io::Result<Vec<Record>> {
        let record = |j: &Value| {
            let text = j["metadata"]["annotations"][pod::Names::default().record()]
                .as_str()
                .expect("a record");
            serde_json::from_str(text).expect("its form")
        };
        Ok(self.inside(|i| match i.plan.unseen {
            true => Vec::new(),
            false => i.jobs.values().map(record).collect(),
        }))
    }

    async fn release(&self) -> io::Result<()> {
        Ok(())
    }

    async fn pod(&self, id: JobId) -> io::Result<Pod> {
        Ok(self.inside(|i| match i.jobs.contains_key(&id) {
            false => Pod::Over("its Job was removed".into()),
            true if i.plan.waits || i.plan.held == Some(id) => {
                Pod::Waits(Some("Insufficient memory".into()))
            }
            true if i.plan.dies && i.given.contains_key(&id) => {
                Pod::Over("exit code 137, OOMKilled".into())
            }
            true => Pod::Runs(1000, Some("node-1".into())),
        }))
    }

    async fn nodes(&self) -> io::Result<Vec<Node>> {
        let of = |name: &str, memory| Node {
            name: name.into(),
            cpu_milli: 4000,
            memory,
        };
        Ok(vec![of("node-1", 20 << 30), of("node-2", 8 << 30)])
    }

    async fn others(&self, namespace: &str) -> io::Result<String> {
        assert_eq!(namespace, "node-room");
        let (sums, slow) = self.inside(|i| (i.plan.sums.clone(), i.plan.slow_sums));
        if slow {
            std::future::pending::<()>().await;
        }
        sums.ok_or_else(|| io::Error::other("there are none"))
    }

    async fn exec(&self, id: JobId, args: &[String]) -> io::Result<Exec> {
        let (stdin, mut input) = tokio::io::duplex(4096);
        let (mut output, stdout) = tokio::io::duplex(4096);
        let (me, args) = (self.clone(), args.to_vec());
        let ran = tokio::spawn(async move {
            match args[0].as_str() {
                pod::PUT => {
                    if me.inside(|i| i.given.contains_key(&id)) {
                        return pod::HAS;
                    }
                    let mut all = vec![0; 100];
                    input.read_exact(&mut all).await.expect("its beginning");
                    me.stands().await;
                    input.read_to_end(&mut all).await.expect("a parcel");
                    let mut files = Files::new();
                    let whole = parcel::unpack(&all[..], |path, _, bytes| {
                        let mut b = Vec::new();
                        bytes.read_to_end(&mut b)?;
                        files.insert(path.into(), b);
                        Ok(())
                    });
                    if whole.is_err() {
                        return 1;
                    }
                    me.inside(|i| i.given.insert(id, files));
                }
                pod::WAIT => {
                    while me.inside(|i| i.plan.holds) {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    let cut = me.inside(|i| {
                        let cut = i.plan.cut > 0;
                        i.plan.cut -= usize::from(cut);
                        i.waits += 1;
                        cut || i.plan.dies
                    });
                    if cut {
                        return 137;
                    }
                    let end = br#"{"exit_code":0,"timed_out":false}"#;
                    output.write_all(end).await.expect("stdout");
                }
                pod::TAKE => {
                    let mut all = Vec::new();
                    let says = me.inside(|i| i.plan.says).unwrap_or("one\ntwo\n");
                    let size = says.len() as u64;
                    parcel::pack(&mut all, "log", size, says.as_bytes()).expect("log");
                    let (torn, drips) = me.inside(|i| {
                        i.takes += 1;
                        let torn = i.plan.torn > 0;
                        i.plan.torn -= usize::from(torn);
                        (torn.then_some(i.takes), i.plan.drips)
                    });
                    if let Some(n) = torn {
                        parcel::pack(&mut all, &format!("made/try-{n}"), 1, &b"x"[..])
                            .expect("made");
                        let _ = output.write_all(&all).await;
                        return 1;
                    }
                    if drips {
                        for b in &all[..17] {
                            let _ = output.write_all(&[*b]).await;
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                        return 1;
                    }
                    for (path, b) in me.inside(|i| i.plan.made.clone()) {
                        parcel::pack(&mut all, &path, b.len() as u64, &b[..]).expect("made");
                    }
                    all.extend(parcel::Next::End.line().as_bytes());
                    let _ = output.write_all(&all[..20]).await;
                    me.stands().await;
                    let _ = output.write_all(&all[20..]).await;
                }
                pod::LOG_OF => {
                    let text = format!("{}\u{1b}[31m of now", args[1..].join(" "));
                    let lines = vec![Line { n: 1, text }];
                    let said = Answer::Log {
                        lines,
                        total: 1,
                        found: 1,
                        done: true,
                    };
                    let said = serde_json::to_vec(&said).expect("json");
                    output.write_all(&said).await.expect("stdout");
                }
                _ => {}
            }
            0
        });
        Ok(Exec {
            stdin: Box::pin(stdin),
            stdout: Box::pin(stdout),
            code: Box::pin(async move { ran.await.map_err(io::Error::other) }),
        })
    }

    async fn said(&self, _: JobId) -> io::Result<String> {
        Ok("the last words".into())
    }

    async fn delete(&self, id: JobId) -> io::Result<()> {
        self.inside(|i| {
            if i.plan.undeleted > 0 {
                i.plan.undeleted -= 1;
                return Err(io::Error::other("connection refused"));
            }
            i.jobs.remove(&id);
            Ok(())
        })
    }
}

pub struct Place {
    pub home: PathBuf,
    pub shelf: Shelf,
    pub ship: Ship,
    /// The commit that alice has pushed.
    commit: String,
    /// What the configuration says of the store's size.
    most: Option<u64>,
    /// What each client may have.
    each: Option<Value>,
    /// Clients whose jobs are hidden.
    pub hidden: &'static [&'static str],
    /// How much all pushed repositories may have, if it isn't the usual.
    repos: Option<u64>,
    /// The operator has taken the environment `shut` away.
    open: bool,
    /// Additional configuration.
    pub config: Value,
    /// The interval between two checks of a pod.
    every: Duration,
    /// The API's own runtime: with it all that the API was doing ends.
    served: Option<tokio::runtime::Runtime>,
}

const PLAIN: &str = "
botq: 1
name: plain
says: Any program
needs: [kvm]
loosens: [kvm]
image: a.example/plain@sha256:0000000000000000000000000000000000000000000000000000000000000000
images: [a.example/]
size:
  usual: {cpu: 4, memory: 5Gi, disk: 8Gi, minutes: 60}
  most: {cpu: 8, memory: 16Gi, disk: 40Gi, minutes: 240}
out: {files: 1999, most: 20Gi}
";

const SHUT: &str = "
botq: 1
name: shut
says: The operator's own program
image: a.example/shut@sha256:0000000000000000000000000000000000000000000000000000000000000000
size:
  usual: {cpu: 1, memory: 1Gi, disk: 1Gi, minutes: 1}
  most: {cpu: 1, memory: 1Gi, disk: 1Gi, minutes: 1}
out: {files: 1, most: 1Mi}
closed:
  run: [/bin/make-it, now]
  file: it.tar
  ask:
    text: {fields: {text: {is: text, most: 1Ki}}}
    job: {fields: {image: {is: job}}}
    both: {source: pushed, fields: {image: {is: job}}}
";

const JOBS: &str = "
botq: 1
jobs:
  test: {where: plain, run: [cargo, test], size: {minutes: 5}}
  image: {where: shut, ask: {way: text, fields: {text: a}}}
  tried: {where: shut, ask: {way: both, fields: {image: 1}}}
";

pub fn git(at: &std::path::Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(at)
        .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
        .args(args)
        .output()
        .expect("git");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().into()
}

impl Drop for Place {
    fn drop(&mut self) {
        if let Some(s) = self.served.take() {
            s.shutdown_background();
        }
        let _ = std::fs::remove_dir_all(&self.home);
    }
}

impl Place {
    /// The API, with a commit of alice's pushed as mcp-botq does it.
    pub async fn new(name: &str, room: usize, plan: Plan) -> Place {
        let home = dir(name);
        let work = home.join("work");
        std::fs::create_dir_all(&work).expect("work");
        git(&work, &["init", "-q"]);
        std::fs::write(work.join("Makefile"), "all:\n").expect("a file");
        std::fs::write(work.join("botq.yaml"), JOBS).expect("a file");
        git(&work, &["add", "."]);
        git(&work, &["commit", "-q", "-m", "x"]);
        let ship = Ship::default();
        ship.inside(|i| i.plan = plan);
        let mut p = Place {
            commit: git(&work, &["rev-parse", "HEAD"]),
            shelf: Shelf(Arc::default(), room),
            ship,
            most: None,
            each: None,
            hidden: &[],
            repos: None,
            open: false,
            config: json!({}),
            every: Duration::from_millis(5),
            served: None,
            home,
        };
        p.start().await;
        let pushed = p.push("alice", "kh").await;
        assert!(
            pushed.status.success(),
            "{}",
            String::from_utf8_lossy(&pushed.stderr)
        );
        p
    }

    /// Or starts it again, with nothing but the store and the cluster left.
    pub async fn start(&mut self) {
        if let Some(s) = self.served.take() {
            s.shutdown_background();
        }
        // This socket is opened last.
        let last = self.home.join("page.sock");
        let _ = std::fs::remove_file(&last);
        let mut config = json!({
            "clients": ["alice", "bob"], "hidden": self.hidden, "lookers": ["page"], "repos": ["kh"],
            "most": {"cpu_milli": 4000, "memory": 8u64 << 30, "disk": 20u64 << 30},
            "store": {"address": "http://store", "region": "garage", "results": self.most},
            "each": self.each.clone().unwrap_or(json!({})),
        });
        for (name, value) in self.config.as_object().expect("an object") {
            config[name] = value.clone();
        }
        let mut config = Config::parse(config.to_string().as_bytes()).expect("a configuration");
        let all = [("plain", PLAIN), ("shut", SHUT)];
        for (name, text) in all.into_iter().take(if self.open { 1 } else { 2 }) {
            config.environments.add(name, text.as_bytes());
            config.environments.find(name).expect("an environment");
        }
        let mut repos = Repos::new(self.home.join("api")).expect("a home");
        repos.most = self.repos.unwrap_or(repos.most);
        let every = self.every;
        let (shelf, ship) = (self.shelf.clone(), self.ship.clone());
        let home = self.home.clone();
        let served = tokio::runtime::Runtime::new().expect("a runtime");
        served.spawn(async move {
            let api = Api::start(config, repos, shelf, ship, every).await;
            let api = api.expect("a start");
            let e = crate::door::serve(api, &home).await;
            panic!("{e:?}");
        });
        self.served = Some(served);
        until(|| last.exists()).await;
    }

    pub async fn push(&self, who: &str, repo: &str) -> std::process::Output {
        let refs = format!("{0}:refs/jobs/{0}", self.commit);
        self.push_refs(who, repo, &[&refs]).await
    }

    fn has_no_tree(&self, id: JobId) -> bool {
        let at = store::job(id) + "tree/";
        !self.shelf.names().iter().any(|n| n.starts_with(&at))
    }

    async fn push_refs(&self, who: &str, repo: &str, refs: &[&str]) -> std::process::Output {
        // What mcp-botq's `door` is to git: the words in one line, then both ways.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a port");
        let port = listener.local_addr().expect("its address").port();
        let sock = self.home.join(format!("{who}.sock"));
        let relay = tokio::spawn(async move {
            let (mut a, _) = listener.accept().await.expect("git");
            let mut b = UnixStream::connect(sock).await.expect("the door");
            let _ = tokio::io::copy_bidirectional(&mut a, &mut b).await;
        });
        let ssh = self.home.join("ssh");
        let script = format!(
            "#!/bin/bash\nshift\nexec 3<>/dev/tcp/127.0.0.1/{port}\necho \"$*\" >&3\ncat <&3 &\ncat >&3\nwait\n"
        );
        std::fs::write(&ssh, script).expect("a script");
        let out = tokio::process::Command::new("git")
            .arg("-C")
            .arg(self.home.join("work"))
            .args(["push", "-q", "--receive-pack=botq-door git-receive-pack"])
            .arg(format!("node:{repo}"))
            .args(refs)
            .env("GIT_SSH_COMMAND", format!("bash {}", ssh.display()))
            .env("GIT_SSH_VARIANT", "simple")
            .output()
            .await
            .expect("git");
        relay.abort();
        out
    }

    pub async fn raw(&self, who: &str, bytes: &[u8]) -> Vec<u8> {
        let sock = self.home.join(format!("{who}.sock"));
        let mut s = UnixStream::connect(sock).await.expect("the door");
        s.write_all(bytes).await.expect("a request");
        s.shutdown().await.expect("its end");
        let mut said = Vec::new();
        s.read_to_end(&mut said).await.expect("an answer");
        said
    }

    /// The last line of the answer: a wait has empty ones before it.
    pub async fn ask(&self, who: &str, ask: Ask) -> Answer {
        let said = self
            .raw(who, format!("{ASK}\n{}", request(ask)).as_bytes())
            .await;
        let said = String::from_utf8(said).expect("text");
        serde_json::from_str(said.trim()).expect("one answer")
    }

    pub async fn refused(&self, who: &str, ask: Ask) -> String {
        match self.ask(who, ask).await {
            Answer::Error { message } => message,
            other => panic!("not refused: {other:?}"),
        }
    }

    /// A whole job, with this in place of what it has there.
    pub fn whole(&self, request: &str, more: Value) -> Queue {
        let mut job = json!({"where": "plain", "run": ["build", "disk"], "out": {"files": 1999}});
        for (key, v) in more.as_object().expect("an object") {
            job[key] = v.clone();
        }
        Queue {
            source: Some(Source {
                repo: "kh".into(),
                commit: self.commit.clone(),
            }),
            request: request.into(),
            job: serde_json::from_value(job).expect("a job"),
            name: Some("alice's image".into()),
            issue: Some("77".into()),
        }
    }

    pub fn job(&self, request: &str) -> Queue {
        self.whole(request, json!({}))
    }

    /// One of the commit's own.
    fn named(&self, request: &str, name: &str) -> Queue {
        Queue {
            job: Which::Named(name.into()),
            ..self.job(request)
        }
    }

    pub async fn queue(&self, q: Queue) -> JobInfo {
        match self.ask("alice", Ask::Queue(q)).await {
            Answer::Queued(j) => j,
            other => panic!("not queued: {other:?}"),
        }
    }

    pub async fn wait(&self, id: JobId) -> JobInfo {
        let wait = self.ask("alice", Ask::Wait { id, sent: false });
        match tokio::time::timeout(Duration::from_secs(10), wait).await {
            Ok(Answer::Job(j)) => j,
            other => panic!("no end: {other:?}"),
        }
    }

    async fn log(&self, id: JobId) -> Vec<String> {
        let ask = Ask::Log {
            id,
            from: None,
            lines: None,
            search: None,
        };
        match self.ask("alice", ask).await {
            Answer::Log { lines, .. } => lines.into_iter().map(|l| l.text).collect(),
            other => panic!("no log: {other:?}"),
        }
    }
}

impl Place {
    fn text(&self, name: &str) -> Option<String> {
        let files = self.shelf.0.lock().expect("files");
        files.get(name).map(|b| String::from_utf8_lossy(b).into())
    }
}

pub async fn until(f: impl Fn() -> bool) {
    let looks = async {
        while !f() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let done = tokio::time::timeout(Duration::from_secs(10), looks).await;
    done.expect("it didn't come");
}

pub fn run(f: impl Future<Output = ()>) {
    tokio::runtime::Runtime::new()
        .expect("a runtime")
        .block_on(f);
}

pub const ROOM: usize = 1 << 20;

pub fn makes(files: &[(&str, &str)]) -> Plan {
    let made = files
        .iter()
        .map(|(p, t)| (p.to_string(), t.as_bytes().to_vec()));
    Plan {
        made: made.collect(),
        ..Plan::default()
    }
}

#[test]
fn from_a_push_to_the_files_that_it_made() {
    run(async {
        let mut p = Place::new("life", ROOM, makes(&[("made/disk/disk.img", "an image")])).await;
        let used = p.home.join("api/repos/alice/kh.git/used");
        let used = std::fs::File::options().write(true).open(used);
        let used = used.expect("a push marks the use");
        let old = std::time::SystemTime::UNIX_EPOCH;
        used.set_modified(old).expect("a time");
        let j = p.queue(p.job("request-1")).await;
        // A new store's first.
        assert_eq!((j.id, j.state), (1, State::Queued));
        // A job is a use of what was pushed, too.
        assert!(used.metadata().and_then(|m| m.modified()).expect("a time") > old);
        let ended = p.wait(j.id).await;
        assert_eq!((ended.state, ended.exit_code), (State::Succeeded, Some(0)));
        assert_eq!(ended.started_at, Some(1000));
        // Asked again, it is the same job.
        assert_eq!(p.queue(p.job("request-1")).await.id, j.id);
        assert_eq!(p.log(j.id).await, ["one", "two"]);
        let made = p.ask("alice", Ask::Made { id: j.id }).await;
        assert!(matches!(&made, Answer::Made(l) if l.files.len() == 1 && l.files[0].size == 8));
        let path = "disk/disk.img".to_string();
        let fetch = format!("{ASK}\n{}", request(Ask::Fetch { id: j.id, path }));
        let got = p.raw("alice", fetch.as_bytes()).await;
        assert_eq!(got, b"{\"r\":\"file\",\"size\":8}\nan image");
        // What the pod was given.
        let given = p.ship.inside(|i| i.given[&j.id].clone());
        assert!(given["tree.tar"].windows(8).any(|w| w == b"Makefile"));
        let work: botq_contract::Work =
            serde_json::from_slice(&given["job.json"]).expect("the work");
        assert_eq!(
            (work.command, work.asked),
            (vec!["build".into(), "disk".into()], None)
        );
        assert!(work.source.is_some_and(|s| s.repo == "kh"));
        // Its Job and its tree go; its files stay until they are dropped.
        until(|| p.ship.inside(|i| i.jobs.is_empty())).await;
        let mut left = p.shelf.names();
        assert_eq!(left.pop().as_deref(), Some(store::LAST));
        let own = ["log", "made/disk/disk.img", "record.json"];
        assert_eq!(left, own.map(|n| format!("jobs/{}/{n}", j.id)));
        let dropped = p
            .ask(
                "alice",
                Ask::Drop {
                    id: j.id,
                    files: false,
                },
            )
            .await;
        assert!(matches!(dropped, Answer::Dropped { freed, .. } if freed > 16));
        assert_eq!(p.shelf.names(), [store::LAST]);
        assert!(p
            .refused("alice", Ask::Status { id: j.id })
            .await
            .contains("no job"));
        // Nor is its number another's, whether the API was started again or not.
        let next = p.queue(p.job("request-2")).await.id;
        assert!(next > j.id);
        until(|| p.ship.inside(|i| i.jobs.is_empty())).await;
        p.ask(
            "alice",
            Ask::Drop {
                id: next,
                files: false,
            },
        )
        .await;
        p.start().await;
        assert!(p.queue(p.job("request-3")).await.id > next);
    });
}

#[test]
fn a_job_is_its_owners_alone() {
    run(async {
        let plan = Plan {
            holds: true,
            ..Plan::default()
        };
        let p = Place::new("owner", ROOM, plan).await;
        let id = p.queue(p.job("request-1")).await.id;
        let none = p
            .refused("bob", Ask::Status { id: 7 })
            .await
            .replace('7', &id.to_string());
        for ask in [
            Ask::Status { id },
            Ask::Wait { id, sent: false },
            Ask::Cancel { id },
            Ask::Made { id },
            Ask::Drop { id, files: false },
            Ask::Fetch {
                id,
                path: "log".into(),
            },
            Ask::Log {
                id,
                from: None,
                lines: None,
                search: None,
            },
        ] {
            assert_eq!(p.refused("bob", ask).await, none);
        }
        let uses = p.whole("request-2", json!({"uses": {"disk": {"job": id}}}));
        assert!(p.push("bob", "kh").await.status.success());
        assert_eq!(p.refused("bob", Ask::Queue(uses)).await, none);
        let Answer::Jobs { jobs, others } = p.ask("bob", Ask::List).await else {
            panic!("no list")
        };
        assert!(jobs.is_empty());
        let said = serde_json::to_string(&others).expect("json");
        assert!(
            said.contains("77") && !said.contains("kh") && !said.contains("disk\""),
            "{said}"
        );
        // What runs is taken off the room, and who asks isn't told whose it is.
        until(|| p.ship.inside(|i| i.given.contains_key(&id))).await;
        let Answer::Job(j) = p.ask("alice", Ask::Status { id }).await else {
            panic!("no job")
        };
        assert_eq!(j.node.as_deref(), Some("node-1"));
        let Answer::Capacity(c) = p.ask("bob", Ask::Capacity).await else {
            panic!("no capacity")
        };
        assert_eq!((c.running, c.free_memory), (1, (28 << 30) - j.memory));
        let of = c.nodes.iter().map(|n| (&*n.name, n.running, n.free_memory));
        let nodes = [("node-1", 1, (20 << 30) - j.memory), ("node-2", 0, 8 << 30)];
        assert_eq!(of.collect::<Vec<_>>(), nodes);
        // The same request of another's is a job of its own.
        let q = p.ask("bob", Ask::Queue(p.job("request-1"))).await;
        assert!(matches!(q, Answer::Queued(j) if j.id == id + 1));
    });
}

/// Returns the nodes' capacity with these totals.
async fn nodes(p: &Place, sums: Option<String>) -> Vec<botq_contract::protocol::Node> {
    p.ship.inside(|i| i.plan.sums = sums);
    let Answer::Capacity(c) = p.ask("bob", Ask::Capacity).await else {
        panic!("no capacity")
    };
    assert_eq!(
        c.free_memory,
        c.nodes.iter().map(|n| n.free_memory).sum::<u64>()
    );
    c.nodes
}

/// What other pods request is subtracted from the free capacity, but only if it is known.
#[test]
fn requests_of_other_pods_are_not_free() {
    run(async {
        let plan = Plan {
            holds: true,
            ..Plan::default()
        };
        let mut p = Place::new("others", ROOM, plan).await;
        p.config = json!({"room": "node-room"});
        p.start().await;
        let id = p.queue(p.job("request-1")).await.id;
        until(|| p.ship.inside(|i| i.given.contains_key(&id))).await;
        let Answer::Job(j) = p.ask("alice", Ask::Status { id }).await else {
            panic!("no job")
        };
        let sums = |at: u64, memory: u64| {
            let a = json!({"cpu_milli": 1500, "memory": memory, "disk": 7});
            let whole = json!({"cpu_milli": 4000, "memory": 20u64 << 30, "disk": 100u64 << 30});
            let node = json!({"whole": whole, "others": a});
            Some(json!({"at": at, "nodes": {"node-1": node}}).to_string())
        };
        let of = |cpu_milli, memory, disk| Amount {
            cpu_milli,
            memory,
            disk,
        };
        let jobs = of(j.cpu_milli, j.memory, j.disk);

        // node-2 isn't in the totals. Its values are unknown, so they are omitted.
        let n = nodes(&p, sums(crate::now(), 3 << 30)).await;
        assert_eq!(n[0].whole, Some(of(4000, 20 << 30, 100 << 30)));
        assert_eq!(n[0].jobs, Some(jobs));
        assert_eq!(n[0].others, Some(of(1500, 3 << 30, 7)));
        assert_eq!(n[0].free_cpu_milli, 2500u64.saturating_sub(j.cpu_milli));
        assert_eq!(n[0].free_memory, (17 << 30) - j.memory);
        assert_eq!((n[1].others, n[1].free_memory), (None, 8 << 30));
        assert!(n[1].whole.is_none() && n[1].jobs == Some(Amount::default()));

        // Without current and valid totals, only botq's own jobs are subtracted.
        for bad in [
            None,
            sums(crate::now() - 100, 1),
            sums(crate::now(), 21 << 30),
            Some("{".into()),
        ] {
            let n = nodes(&p, bad.clone()).await;
            assert_eq!(n[0].others, None, "{bad:?}");
            assert_eq!(n[0].free_memory, (20 << 30) - j.memory, "{bad:?}");
            assert_eq!(n[0].jobs, Some(jobs), "{bad:?}");
        }
        // A cluster that doesn't answer causes no long wait.
        p.ship.inside(|i| i.plan.slow_sums = true);
        let asked = nodes(&p, sums(crate::now(), 1));
        let n = tokio::time::timeout(Duration::from_secs(10), asked).await;
        assert_eq!(n.expect("an answer")[0].others, None);
        p.ship.inside(|i| i.plan.slow_sums = false);
        // If jobs and other pods together request more than the node has, nothing is free. This isn't an error.
        let n = nodes(&p, sums(crate::now(), 20 << 30)).await;
        assert_eq!(n[0].free_memory, 0);

        // If jobs may use only part of the node, other pods use the rest first.
        let share = json!([{"name": "node-1", "cpu_milli": 2000, "memory": 8u64 << 30}]);
        p.config["nodes"] = share;
        p.start().await;
        let n = nodes(&p, sums(crate::now(), 3 << 30)).await;
        assert_eq!((n.len(), n[0].capacity_memory), (1, 8 << 30));
        assert_eq!(n[0].free_memory, (8 << 30) - j.memory);
        assert_eq!(n[0].whole, Some(of(4000, 20 << 30, 100 << 30)));
        let n = nodes(&p, sums(crate::now(), 15 << 30)).await;
        assert_eq!(n[0].free_memory, (5 << 30) - j.memory);

        // Without the configuration, no values are shown.
        p.config = json!({});
        p.start().await;
        let n = nodes(&p, sums(crate::now(), 3 << 30)).await;
        assert!(n[0].whole.is_none() && n[0].jobs.is_none() && n[0].others.is_none());
    });
}

/// Checks of the pod are so far apart here that only a notification can end the waits in time.
#[test]
fn waiting_client_is_notified() {
    run(async {
        let plan = Plan {
            holds: true,
            ..Plan::default()
        };
        let mut p = Place::new("told", ROOM, plan).await;
        p.every = Duration::from_secs(60);
        p.start().await;
        let cancelled = p.queue(p.job("request-1")).await.id;
        let ends = p.queue(p.job("request-2")).await.id;
        let both = |i: &mut Inside| [cancelled, ends].iter().all(|id| i.given.contains_key(id));
        until(|| p.ship.inside(both)).await;
        let (a, b, ()) = tokio::join!(p.wait(cancelled), p.wait(ends), async {
            // Both are waiting by now.
            tokio::time::sleep(Duration::from_millis(300)).await;
            p.ask("alice", Ask::Cancel { id: cancelled }).await;
            p.ship.inside(|i| i.plan.holds = false);
        });
        assert_eq!((a.state, b.state), (State::Cancelled, State::Succeeded));
    });
}

/// Every request type that concerns a job.
fn calls(p: &Place, id: JobId) -> Vec<Ask> {
    vec![
        Ask::List,
        Ask::Capacity,
        Ask::Status { id },
        Ask::Log {
            id,
            from: Some(1),
            lines: Some(200),
            search: None,
        },
        Ask::Made { id },
        Ask::Queue(p.whole("looks-1", json!({"uses": {"disk": {"job": id}}}))),
        Ask::Cancel { id },
        Ask::Wait { id, sent: false },
        Ask::Fetch {
            id,
            path: "log".into(),
        },
        Ask::Drop { id, files: false },
        Ask::Drop { id, files: true },
    ]
}

#[test]
fn read_only_client_sees_all_jobs_and_changes_none() {
    run(async {
        let plan = Plan {
            holds: true,
            ..makes(&[("made/a", "1")])
        };
        let p = Place::new("looker", ROOM, plan).await;
        assert!(p.push("bob", "kh").await.status.success());
        let id = p.queue(p.job("request-1")).await.id;
        let bobs = p.ask("bob", Ask::Queue(p.job("request-1"))).await;
        assert!(matches!(bobs, Answer::Queued(j) if j.id == id + 1));
        until(|| p.ship.inside(|i| i.given.len() == 2)).await;

        // All but the first five are refused, both while the job runs and after it has finished.
        let refused = || async {
            for ask in calls(&p, id).into_iter().skip(5) {
                let said = p.refused("page", ask).await;
                assert!(said.starts_with("this only looks"), "{said}");
            }
        };
        let early = p.refused("page", Ask::Made { id }).await;
        assert!(early.contains("hasn't ended"), "{early}");
        refused().await;
        let push = p.push("page", "kh").await;
        let said = String::from_utf8_lossy(&push.stderr).into_owned();
        assert!(
            !push.status.success() && said.contains("this only looks"),
            "{said}"
        );
        // git was never started.
        assert!(!p.home.join("api/repos/page").exists() && p.home.join("api/repos/bob").exists());
        let log = |id| Ask::Log {
            id,
            from: None,
            lines: None,
            search: None,
        };
        let now = p.ask("page", log(id)).await;
        assert!(
            matches!(&now, Answer::Log { lines, done: false, .. } if lines.len() == 1),
            "{now:?}"
        );

        p.ship.inside(|i| i.plan.holds = false);
        assert_eq!(p.wait(id).await.state, State::Succeeded);
        until(|| p.ship.inside(|i| i.jobs.is_empty())).await;
        refused().await;
        let Answer::Jobs { jobs, others } = p.ask("page", Ask::List).await else {
            panic!("no list")
        };
        let whose: Vec<_> = jobs.iter().map(|j| (j.id, j.owner.as_deref())).collect();
        assert_eq!(whose, [(id, Some("alice")), (id + 1, Some("bob"))]);
        assert!(others.is_empty());
        let Answer::Job(j) = p.ask("page", Ask::Status { id }).await else {
            panic!("no job")
        };
        assert_eq!(j, jobs[0]);
        assert!(j.ran.is_none() && j.source.is_some_and(|s| s.commit == p.commit));
        let Answer::Log { lines, done, .. } = p.ask("page", log(id + 1)).await else {
            panic!("no log")
        };
        assert!(done && lines.iter().map(|l| &*l.text).eq(["one", "two"]));
        // The checksum of the output file is shown, but the file can't be downloaded.
        let made = p.ask("page", Ask::Made { id: id + 1 }).await;
        assert_eq!(made, p.ask("bob", Ask::Made { id: id + 1 }).await);
        assert!(matches!(&made, Answer::Made(l) if l.files[0].sha256.is_some()));
        // The owner is shown only to the read-only client and is not in any record.
        let bytes = format!("{ASK}\n{}", request(Ask::Status { id }));
        let own = p.raw("alice", bytes.as_bytes()).await;
        assert!(!String::from_utf8_lossy(&own).contains("\"owner\""));
        let record: Record =
            serde_json::from_str(&p.text(&store::record(id)).expect("a record")).expect("its form");
        assert!(record.job.owner.is_none() && !record.hidden);
    });
}

/// No answer to another client contains anything of a hidden job, in any state.
#[test]
fn hidden_job_reveals_nothing_to_others() {
    let plans = [
        ("waits", State::Queued),
        ("runs", State::Running),
        ("passes", State::Succeeded),
        ("dies", State::Failed),
    ];
    for (how, state) in plans {
        run(async {
            let plan = Plan {
                waits: how == "waits",
                holds: how == "runs",
                dies: how == "dies",
                says: Some("zebra-log\n"),
                ..makes(&[("made/zebra-file", "zebra-bytes")])
            };
            let mut p = Place::new(&format!("hidden-{how}"), ROOM, plan).await;
            p.hidden = &["alice"];
            p.start().await;
            assert!(p.push("alice", "kh").await.status.success());
            let q = Queue {
                name: Some("zebra name".into()),
                issue: Some("987654321".into()),
                ..p.whole("zebra-request", json!({"run": ["zebra-command"]}))
            };
            let id = p.queue(q).await.id;
            let is = || async {
                match p.ask("alice", Ask::Status { id }).await {
                    Answer::Job(j) => j,
                    other => panic!("{other:?}"),
                }
            };
            while is().await.state != state || (how == "waits") != is().await.waits.is_some() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            // The owner sees everything.
            let own = serde_json::to_string(&is().await).expect("JSON");
            assert!(own.contains("zebra name") && own.contains("zebra-command"));
            if how == "passes" {
                assert_eq!(p.log(id).await, ["zebra-log"]);
                let made = p.ask("alice", Ask::Made { id }).await;
                assert!(format!("{made:?}").contains("zebra-file"), "{made:?}");
            }

            nothing_of_it(&p, id, state).await;
            // Neither a later change of the configuration nor a restart changes this.
            p.hidden = &[];
            p.start().await;
            nothing_of_it(&p, id, state).await;
        });
    }
}

async fn nothing_of_it(p: &Place, id: JobId, state: State) {
    let commit = p.commit.clone();
    for who in ["page", "bob"] {
        for ask in calls(p, id) {
            // The answer would contain the client's own request.
            if matches!(ask, Ask::Queue(_)) {
                continue;
            }
            let bytes = format!("{ASK}\n{}", request(ask));
            let said = String::from_utf8(p.raw(who, bytes.as_bytes()).await).expect("text");
            for word in ["zebra", "Insufficient", "987654321", "alice", "kh", &commit] {
                assert!(
                    !said.contains(word),
                    "{who} is told {word}, {state:?}: {said}"
                );
            }
        }
        // The error doesn't list the repositories.
        let push = p.push(who, "other").await;
        let mut said = String::from_utf8_lossy(&push.stderr).into_owned();
        assert!(!push.status.success() && !said.is_empty());
        let mut other = p.job("other-1");
        other.source.as_mut().expect("a source").repo = "other".into();
        said += &p.refused(who, Ask::Queue(other)).await;
        assert!(!said.contains("kh"), "{who}: {said}");
        let none = p.refused(who, Ask::Status { id: 7000 }).await;
        assert_eq!(
            p.refused(who, Ask::Status { id }).await,
            none.replace("7000", &id.to_string())
        );
        let Answer::Jobs { jobs, others } = p.ask(who, Ask::List).await else {
            panic!("no list")
        };
        assert!(jobs.is_empty());
        let seen: Vec<_> = others
            .iter()
            .map(|s| (s.id, &*s.owner, &*s.issue, &s.name))
            .collect();
        match state.is_done() {
            true => assert!(seen.is_empty()),
            false => assert_eq!(seen, [(id, "another", "other work", &None)]),
        }
    }
}

#[test]
fn a_push_is_the_pushers_and_of_a_known_repository() {
    run(async {
        let p = Place::new("push", ROOM, Plan::default()).await;
        let said = p.refused("bob", Ask::Queue(p.job("request-1"))).await;
        assert!(said.contains("push it first"), "{said}");
        let other = p.push("alice", "secret").await;
        assert!(String::from_utf8_lossy(&other.stderr).contains("no such repository"));
        assert!(p.raw("alice", b"GET / HTTP/1.1\n").await.is_empty());
    });
}

#[test]
fn what_it_refuses() {
    run(async {
        let p = Place::new("refuses", ROOM, Plan::default()).await;
        let q = |more: Value| p.whole("request-1", more);
        let mut other = q(json!({}));
        other.source.as_mut().expect("a commit").repo = "other".into();
        for (ask, why) in [
            (q(json!({"where": "none"})), "there are: plain, shut"),
            (q(json!({"run": [""]})), "plain: run"),
            (q(json!({"where": "shut"})), "shut: run is the operator's"),
            (q(json!({"image": {"registry": "x"}})), "plain: image"),
            (other, "no repository"),
            (q(json!({"size": {"memory": "17Gi"}})), "16384Mi at most"),
            (q(json!({"size": {"memory": "9Gi"}})), "8192 at most here"),
            (q(json!({"size": {"disk": "20Gi"}})), "of disk"),
            (q(json!({"uses": {"a": {"job": 1}}})), "no job 1"),
            (
                p.named("request-1", "none"),
                "there are: image, test, tried",
            ),
            (p.named("request-1", "tried"), "nothing in a commit"),
            (asks_for(1), "no job 1"),
        ] {
            let said = p.refused("alice", Ask::Queue(ask)).await;
            assert!(said.contains(why), "{said}");
        }
        assert!(p.ship.inside(|i| i.jobs.is_empty()) && p.shelf.names().is_empty());
    });
}

#[test]
fn an_api_that_starts_again_goes_on() {
    run(async {
        let plan = Plan {
            holds: true,
            ..makes(&[("made/a", "1")])
        };
        let mut p = Place::new("again", ROOM, plan).await;
        let first = p.queue(p.job("request-1")).await.id;
        until(|| p.ship.inside(|i| i.given.contains_key(&first))).await;
        p.start().await;
        assert_eq!(p.queue(p.job("request-1")).await.id, first);
        p.ship.inside(|i| i.plan.holds = false);
        assert_eq!(p.wait(first).await.state, State::Succeeded);
        until(|| p.ship.inside(|i| i.jobs.is_empty())).await;
        p.start().await;
        assert_eq!(p.log(first).await, ["one", "two"]);
        assert!(p.push("alice", "kh").await.status.success());
        assert!(p.queue(p.job("request-2")).await.id > first);
    });
}

/// As when the node's kubelet starts anew: nothing comes, and nothing says so.
#[test]
fn a_stream_that_stands_still_is_begun_again() {
    run(async {
        let plan = Plan {
            stands: 1,
            ..makes(&[("made/a", "1")])
        };
        let p = Place::new("still", ROOM, plan).await;
        // The first was its files', the second is what it made.
        for request in ["request-1", "request-2"] {
            let id = p.queue(p.job(request)).await.id;
            assert_eq!(p.wait(id).await.state, State::Succeeded);
            assert_eq!(p.log(id).await, ["one", "two"]);
            assert_eq!(p.ship.inside(|i| i.plan.stands), 0);
            p.ship.inside(|i| i.plan.stands = 1);
        }
    });
}

#[test]
fn one_that_waits_says_why_and_can_be_cancelled() {
    run(async {
        let plan = Plan {
            waits: true,
            ..Plan::default()
        };
        let p = Place::new("cancel", ROOM, plan).await;
        let id = p.queue(p.job("request-1")).await.id;
        let waits = || async {
            match p.ask("alice", Ask::Status { id }).await {
                Answer::Job(j) => j.waits,
                other => panic!("{other:?}"),
            }
        };
        while waits().await.is_none() {}
        assert_eq!(waits().await.as_deref(), Some("Insufficient memory"));
        assert_eq!(
            p.ask("alice", Ask::Cancel { id }).await,
            Answer::Cancelled { id }
        );
        assert_eq!(p.wait(id).await.state, State::Cancelled);
        assert_eq!(p.log(id).await, ["the last words", "botq-api: cancelled"]);
        until(|| p.ship.inside(|i| i.jobs.is_empty())).await;
        assert!(p
            .refused("alice", Ask::Cancel { id })
            .await
            .contains("has ended"));
    });
}

#[test]
fn a_pod_that_dies_leaves_its_last_words() {
    run(async {
        let plan = Plan {
            dies: true,
            ..Plan::default()
        };
        let p = Place::new("dies", ROOM, plan).await;
        let id = p.queue(p.job("request-1")).await.id;
        assert_eq!(p.wait(id).await.state, State::Failed);
        let log = p.log(id).await;
        assert_eq!(log[0], "the last words");
        assert!(log[1].contains("OOMKilled"), "{log:?}");
    });
}

#[test]
fn a_wait_that_ends_with_its_job_is_asked_again() {
    run(async {
        let plan = Plan {
            cut: 1,
            ..Plan::default()
        };
        let p = Place::new("cut", ROOM, plan).await;
        let id = p.queue(p.job("request-1")).await.id;
        assert_eq!(p.wait(id).await.state, State::Succeeded);
        assert_eq!(p.ship.inside(|i| i.waits), 2);
    });
}

#[test]
fn a_full_store_is_said_and_keeps_nothing_of_the_job() {
    run(async {
        let big = "x".repeat(20_000);
        let p = Place::new("full", 20_000, makes(&[("made/a", "1"), ("made/b", &big)])).await;
        let id = p.queue(p.job("request-1")).await.id;
        assert_eq!(p.wait(id).await.state, State::Failed);
        assert!(p.log(id).await[1].contains("the store is full"));
        let made = p.ask("alice", Ask::Made { id }).await;
        assert!(matches!(made, Answer::Made(l) if l.files.is_empty()));
        assert!(!p.shelf.names().iter().any(|n| n.contains("made")));
    });
}

/// A place whose store takes `most` bytes of jobs' files, and whose jobs make 10,000.
async fn small(name: &str, most: u64) -> Place {
    let mut p = Place::new(name, 1 << 20, makes(&[("made/a", &"x".repeat(10_000))])).await;
    p.most = Some(most);
    p.start().await;
    assert!(p.push("alice", "kh").await.status.success());
    p
}

impl Place {
    async fn one(&self, n: u32, target: &str) -> JobId {
        let ask = self.whole(&format!("request-{n}"), json!({"run": ["build", target]}));
        self.queue(ask).await.id
    }

    async fn passes(&self, n: u32, target: &str) -> JobInfo {
        let id = self.one(n, target).await;
        let job = self.wait(id).await;
        assert_eq!(job.state, State::Succeeded, "{n}");
        until(|| self.text(&store::record(id)).is_some()).await;
        job
    }

    /// Whether the job's output files still exist. Its log always does.
    fn has(&self, id: JobId) -> bool {
        assert!(self.text(&store::log(id)).is_some(), "{id}");
        let made = format!("{}made/", store::job(id));
        self.shelf.names().iter().any(|n| n.starts_with(&made))
    }

    /// Moves the end of these jobs two hours back, and restarts the API.
    async fn aged(&mut self, ids: &[JobId]) {
        for id in ids {
            self.changed(*id, |r| {
                r.job.finished_at = r.job.finished_at.map(|t| t - 7200)
            })
            .await;
        }
        self.start().await;
    }

    async fn changed(&self, id: JobId, f: impl FnOnce(&mut Record)) {
        let text = self.text(&store::record(id)).expect("a record");
        let mut r: Record = serde_json::from_str(&text).expect("one");
        f(&mut r);
        self.shelf.end(&r).await.expect("a record");
    }
}

#[test]
fn a_full_store_loses_the_oldest_like_it_that_nobody_uses() {
    run(async {
        let p = small("older", 60_000).await;
        let other = p.passes(1, "other").await.id;
        let used = p.passes(2, "disk").await.id;
        let old = p.passes(3, "disk").await.id;
        let new = p.passes(4, "disk").await;
        assert_eq!(new.note, None);
        // One that waits for its pod uses the oldest.
        p.ship.inside(|i| i.plan.held = Some(new.id + 1));
        let user = p.whole(
            "request-5",
            json!({"run": ["test"], "uses": {"a": {"job": used}}}),
        );
        assert_eq!(p.queue(user).await.id, new.id + 1);
        let last = p.passes(6, "disk").await;
        let note = last.note.unwrap_or_default();
        assert!(note.ends_with(&format!("went, your jobs {old}")), "{note}");
        let there = [other, used, old, new.id, last.id].map(|id| p.has(id));
        assert_eq!(there, [true, true, false, true, true]);
        assert!(p.known("alice", old).await.emptied.is_some());
    });
}

/// As with one in the namespace of an environment that is off by then.
#[test]
fn the_number_of_a_job_that_is_out_of_sight_is_not_given_again() {
    run(async {
        let mut p = small("unseen", 60_000).await;
        p.ship.inside(|i| i.plan.waits = true);
        let first = p.one(1, "disk").await;
        p.ship.inside(|i| i.plan.unseen = true);
        p.start().await;
        p.refused("alice", Ask::Status { id: first }).await;
        assert_eq!(p.one(2, "disk").await, first + 1);
    });
}

#[test]
fn none_goes_if_all_of_them_are_not_enough() {
    run(async {
        let p = small("enough", 30_000).await;
        let old = p.passes(1, "disk").await.id;
        // The first fits once the old one is gone, and the two together don't.
        let big = ["made/a", "made/b"].map(|n| (n.to_string(), vec![b'x'; 17_000]));
        p.ship.inside(|i| i.plan.made = big.into());
        let id = p.one(2, "disk").await;
        assert_eq!(p.wait(id).await.state, State::Failed);
        assert!(p.has(old));
        let log = p.log(id).await.join(" ");
        assert!(log.contains("it waited for 0.0 GB of room"), "{log}");
    });
}

#[test]
fn neither_a_newer_one_goes_nor_another_command() {
    run(async {
        // A slow one, whose commit is in the store until its pod has it, and a newer of the same target
        // that has passed before it.
        let p = small("newer", 24_000).await;
        p.ship.inside(|i| i.plan.held = Some(1));
        let slow = p.one(1, "disk").await;
        assert_eq!(slow, 1);
        let newer = p.passes(2, "disk").await.id;
        p.ship.inside(|i| {
            i.plan.made = [("made/a".to_string(), vec![b'x'; 16_000])].into();
            i.plan.held = None;
        });
        assert_eq!(p.wait(slow).await.state, State::Failed);
        assert!(p.has(newer));

        // A test of the target isn't a build of it, nor is a build in another image.
        let p = small("kinds", 38_000).await;
        let ask = |n: u32, (what, image): (&str, &str)| {
            let image = format!("a.example/{image}@sha256:{}", format!("{n}").repeat(64));
            let more = json!({"run": [what, "disk"], "image": {"registry": image}});
            p.whole(&format!("request-{n}"), more)
        };
        let mut ids = Vec::new();
        for (n, kind) in [
            (1, ("test", "a")),
            (2, ("build", "a")),
            (3, ("build", "b")),
            (4, ("build", "a")),
        ] {
            let id = p.queue(ask(n, kind)).await.id;
            assert_eq!(p.wait(id).await.state, State::Succeeded, "{kind:?}");
            until(|| p.text(&store::record(id)).is_some()).await;
            ids.push(id);
        }
        let there: Vec<_> = ids.iter().map(|id| p.has(*id)).collect();
        assert_eq!(there, [true, false, true, true]);
    });
}

#[test]
fn a_job_waits_for_room_and_keeps_what_it_made() {
    run(async {
        let p = small("waits", 18_000).await;
        let other = p.passes(1, "other").await.id;
        let id = p.one(2, "disk").await;
        loop {
            let Answer::Job(j) = p.ask("alice", Ask::Status { id }).await else {
                panic!("no status")
            };
            if let (State::Running, Some(w)) = (j.state, &j.waits) {
                assert!(w.contains("of room in the store"), "{w}");
                break;
            }
            assert!(!j.state.is_done(), "{j:?}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(p.has(other));
        p.ask(
            "alice",
            Ask::Drop {
                id: other,
                files: false,
            },
        )
        .await;
        let j = p.wait(id).await;
        assert_eq!((j.state, j.waits), (State::Succeeded, None));
        assert!(p.has(id));
    });
}

#[test]
fn a_pod_names_no_file_but_its_own() {
    run(async {
        for (i, bad) in [
            "record.json",
            "made/../record.json",
            "/made/x",
            "log",
            "made/a/b",
        ]
        .iter()
        .enumerate()
        {
            let p = Place::new(
                &format!("names{i}"),
                ROOM,
                makes(&[("made/a", "1"), (bad, "{}")]),
            )
            .await;
            let id = p.queue(p.job("request-1")).await.id;
            let ended = p.wait(id).await;
            assert_eq!(ended.state, State::Failed, "{bad}");
        }
    });
}

#[test]
fn a_running_jobs_log_is_the_pods_made_plain() {
    run(async {
        let plan = Plan {
            holds: true,
            ..Plan::default()
        };
        let p = Place::new("log", ROOM, plan).await;
        let id = p.queue(p.job("request-1")).await.id;
        until(|| p.ship.inside(|i| i.given.contains_key(&id))).await;
        let ask = Ask::Log {
            id,
            from: Some(3),
            lines: Some(9999),
            search: Some("a b".into()),
        };
        let Answer::Log { lines, done, .. } = p.ask("alice", ask).await else {
            panic!("no log")
        };
        assert_eq!((lines[0].text.as_str(), done), ("3 200 a b of now", false));
    });
}

#[test]
fn a_job_finds_what_it_uses() {
    run(async {
        let p = Place::new("uses", ROOM, makes(&[("made/deck/deck.tar", "deck")])).await;
        let first = p.queue(p.job("request-1")).await.id;
        p.wait(first).await;
        let q = p.whole("request-2", json!({"uses": {"a": {"job": first}}}));
        let id = p.queue(q).await.id;
        assert_eq!(p.wait(id).await.state, State::Succeeded);
        let given = p.ship.inside(|i| i.given[&id].clone());
        assert_eq!(given["uses/a/deck/deck.tar"], b"deck");
    });
}

/// In the closed environment, by the number of the job whose files it wants.
fn asks_for(id: JobId) -> Queue {
    let ask = json!({"way": "job", "fields": {"image": id}});
    Queue {
        source: None,
        request: format!("asks-for-{id}"),
        job: serde_json::from_value(json!({"where": "shut", "ask": ask})).expect("a job"),
        name: None,
        issue: None,
    }
}

/// Which fields are jobs is only said by the environment, and that may be gone when the API starts again.
#[test]
fn a_job_that_is_asked_for_is_used_whatever_becomes_of_the_environment() {
    run(async {
        let mut p = Place::new("asked", ROOM, makes(&[("made/it.tar", "it")])).await;
        let first = p.passes(1, "deck").await.id;
        assert_eq!(
            p.refused("bob", Ask::Queue(asks_for(first))).await,
            format!("no job {first}")
        );
        p.ship.inside(|i| i.plan.held = Some(first + 1));
        let next = p.queue(asks_for(first)).await.id;
        p.open = true;
        p.start().await;
        let said = p
            .refused(
                "alice",
                Ask::Drop {
                    id: first,
                    files: false,
                },
            )
            .await;
        assert!(said.contains(&format!("job {next} uses")), "{said}");
        p.ship.inside(|i| i.plan.held = None);
        assert_eq!(p.wait(next).await.state, State::Succeeded);
        let given = p.ship.inside(|i| i.given[&next].clone());
        assert_eq!(given["uses/image/it.tar"], b"it");
        let dropped = p
            .ask(
                "alice",
                Ask::Drop {
                    id: first,
                    files: false,
                },
            )
            .await;
        assert!(matches!(dropped, Answer::Dropped { .. }), "{dropped:?}");
    });
}

#[test]
fn dropping_files_keeps_checksums() {
    run(async {
        let mut p = Place::new(
            "emptied",
            ROOM,
            makes(&[("made/a", "one"), ("made/b/c", "2")]),
        )
        .await;
        let id = p.queue(p.job("request-1")).await.id;
        assert_eq!(p.wait(id).await.state, State::Succeeded);
        until(|| p.ship.inside(|i| i.jobs.is_empty())).await;
        let made = p.ask("alice", Ask::Made { id }).await;
        for freed in [4, 0] {
            let said = p.ask("alice", Ask::Drop { id, files: true }).await;
            assert_eq!(said, Answer::Dropped { id, freed });
        }
        assert!(!p.shelf.names().iter().any(|n| n.contains("made")));
        let uses = p.whole("request-2", json!({"uses": {"disk": {"job": id}}}));
        let said = p.refused("alice", Ask::Queue(uses)).await;
        assert!(said.contains("is gone: build it again"), "{said}");
        // This also works after a restart of the API.
        p.start().await;
        assert_eq!(p.ask("alice", Ask::Made { id }).await, made);
        assert!(matches!(
            p.ask("page", Ask::Made { id }).await,
            Answer::Made(_)
        ));
        assert!(!p.log(id).await.is_empty());
        p.ask("alice", Ask::Drop { id, files: false }).await;
        assert!(p.refused("page", Ask::Made { id }).await.contains("no job"));
    });
}

#[test]
fn a_request_is_one_job_though_the_clusters_answer_is_lost() {
    run(async {
        let p = Place::new("lost", ROOM, makes(&[("made/a", "1")])).await;
        for (n, lost) in [Lost::Made, Lost::MadeTwice].into_iter().enumerate() {
            p.ship.inside(|i| i.plan.lost = Some(lost));
            let id = p.queue(p.job(&format!("request-{n}"))).await.id;
            assert_eq!(id, n as u64 + 1);
            assert_eq!(p.wait(id).await.state, State::Succeeded);
        }
        // With none made the owner is told, and the number isn't another's: a Job may still come.
        p.ship.inside(|i| i.plan.lost = Some(Lost::NotMade));
        let said = p.refused("alice", Ask::Queue(p.job("request-7"))).await;
        assert!(said.contains("ask again"), "{said}");
        assert!(!p.shelf.names().iter().any(|n| n.contains("tree")));
        // The same for a number that a job has of which this API doesn't know.
        until(|| p.ship.inside(|i| i.jobs.is_empty())).await;
        let record = json!({"owner": "bob", "request": "request-8", "made": [], "job": {
            "id": 4, "uid": 0, "where": "plain", "runs": "x", "state": "queued", "cpu_milli": 1, "memory": 1,
            "disk": 1, "duration_secs": 1, "queued_at": 1}});
        let named = pod::Names::default().record();
        let taken = json!({"metadata": {"annotations": {named: record.to_string()}}});
        p.ship.inside(|i| i.jobs.insert(4, taken));
        assert_eq!(p.queue(p.job("request-7")).await.id, 5);
    });
}

/// As long as a call may be held up by what another client does.
const HELD: Duration = Duration::from_secs(20);

/// A push that says what it wants, and then nothing.
async fn silent(p: &Place, who: &str) -> UnixStream {
    let sock = p.home.join(format!("{who}.sock"));
    let mut s = UnixStream::connect(sock).await.expect("the door");
    let line = format!("{} 'kh'\n", botq_contract::door::PUSH);
    s.write_all(line.as_bytes()).await.expect("its line");
    // git has begun to answer: this one has its place.
    s.read_u8().await.expect("git's first word");
    s
}

#[test]
fn a_tree_without_an_end_holds_up_nobody_else() {
    run(async {
        let mut p = Place::new("tree", ROOM, makes(&[])).await;
        assert!(p.push("bob", "kh").await.status.success());
        let bobs = p.job("request-2");
        let work = p.home.join("work");
        let write = |tree: &[u8]| {
            std::fs::write(work.join("tree"), tree).expect("a tree");
            git(&work, &["hash-object", "-t", "tree", "-w", "tree"])
        };
        let mut tree = write(b"");
        for _ in 0..10 {
            let id: Vec<u8> = (0..20)
                .map(|i| u8::from_str_radix(&tree[2 * i..2 * i + 2], 16).expect("hex"))
                .collect();
            let mut all = Vec::new();
            for n in 0..100 {
                all.extend(format!("40000 {n:02}\0").as_bytes());
                all.extend(&id);
            }
            tree = write(&all);
        }
        p.commit = git(&work, &["commit-tree", &tree, "-m", "x"]);
        // It may be refused here already.
        p.push("alice", "kh").await;
        let held = async {
            p.ask("alice", Ask::Queue(p.job("request-1"))).await;
            std::future::pending::<()>().await
        };
        let other = async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            tokio::time::timeout(HELD, p.ask("bob", Ask::Queue(bobs))).await
        };
        let said = tokio::select! { _ = held => None, said = other => said.ok() };
        assert!(matches!(said, Some(Answer::Queued(_))), "bob: {said:?}");
    });
}

#[test]
fn a_silent_push_and_full_repositories_hold_up_no_queue() {
    run(async {
        let mut p = Place::new("room", ROOM, makes(&[])).await;
        p.repos = Some(4 << 20);
        p.start().await;
        assert!(p.push("bob", "kh").await.status.success());
        let _held = silent(&p, "alice").await;
        // More than all repositories may have: the next push makes room.
        let old = p.home.join("api/repos/alice/old.git");
        std::fs::create_dir_all(&old).expect("a directory");
        std::fs::write(old.join("pack"), vec![1; 5 << 20]).expect("a pack");
        let next = async {
            p.push("bob", "kh").await;
            std::future::pending::<()>().await
        };
        let other = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            tokio::time::timeout(HELD, p.ask("bob", Ask::Queue(p.job("request-1")))).await
        };
        let said = tokio::select! { _ = next => None, said = other => said.ok() };
        assert!(matches!(said, Some(Answer::Queued(_))), "bob: {said:?}");
    });
}

#[test]
fn a_repository_has_some_hundred_refs_and_begins_anew_by_itself() {
    run(async {
        let p = Place::new("refs", ROOM, makes(&[])).await;
        let refs = |from: usize, to: usize| -> Vec<String> {
            let all = from..to;
            all.map(|n| format!("{}:refs/jobs/n{n}", p.commit))
                .collect()
        };
        let there = || {
            let at = p.home.join("api/repos/alice/kh.git/refs/jobs");
            std::fs::read_dir(at).map_or(0, Iterator::count)
        };
        let push = async |refs: Vec<String>| {
            let refs: Vec<_> = refs.iter().map(String::as_str).collect();
            let out = p.push_refs("alice", "kh", &refs).await;
            let said = String::from_utf8_lossy(&out.stderr).into_owned();
            (out.status.success(), said)
        };
        let (went, said) = push(refs(0, 401)).await;
        assert!(!went && said.contains("400 refs at most"), "{said}");
        assert_eq!(there(), 1);
        let long = format!("{}:refs/jobs/{}", p.commit, "n/".repeat(130) + "n");
        assert!(!push(vec![long]).await.0);
        let (went, said) = push(refs(0, 250)).await;
        assert!(went, "{said}");
        assert_eq!(there(), 251);
        let (went, said) = push(refs(300, 301)).await;
        assert!(went, "{said}");
        assert_eq!(there(), 1);
    });
}

#[test]
fn a_job_has_the_files_of_the_commit_that_it_names() {
    run(async {
        let p = Place::new("replace", ROOM, makes(&[])).await;
        let work = p.home.join("work");
        std::fs::write(work.join("Makefile"), "another:\n").expect("a file");
        git(&work, &["commit", "-q", "-a", "-m", "y"]);
        let other = git(&work, &["rev-parse", "HEAD"]);
        let refs = format!("{other}:refs/replace/{}", p.commit);
        // It may be refused here already.
        p.push_refs("alice", "kh", &[&refs]).await;
        let id = p.queue(p.job("request-1")).await.id;
        p.wait(id).await;
        let given = p.ship.inside(|i| i.given[&id]["tree.tar"].clone());
        let given = String::from_utf8_lossy(&given);
        assert!(given.contains("all:") && !given.contains("another:"));
    });
}

/// A file of 200 MiB, some 200 kB as pushed. git's own processes for a push are in the repository.
#[test]
fn a_small_push_takes_little_memory() {
    run(async {
        let mut p = Place::new("push", ROOM, Plan::default()).await;
        let work = p.home.join("work");
        let big = std::fs::File::create(work.join("big")).expect("a file");
        big.set_len(200 << 20).expect("its size");
        git(&work, &["add", "."]);
        git(&work, &["commit", "-q", "-m", "big"]);
        p.commit = git(&work, &["rev-parse", "HEAD"]);
        let over = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (stop, seen) = (over.clone(), p.home.join("api/repos/alice/kh.git"));
        let look = std::thread::spawn(move || {
            let seen = seen.canonicalize().expect("the repository");
            let mut most = 0;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                for e in std::fs::read_dir("/proc").expect("/proc").flatten() {
                    if std::fs::read_link(e.path().join("cwd")).ok().as_ref() != Some(&seen) {
                        continue;
                    }
                    let text = std::fs::read_to_string(e.path().join("status"));
                    let text = text.unwrap_or_default();
                    let peak = text.lines().find_map(|l| l.strip_prefix("VmHWM:"));
                    let kb = peak.and_then(|l| l.split_whitespace().next()?.parse::<u64>().ok());
                    most = most.max(kb.unwrap_or(0));
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            most
        });
        // Taken or refused: either is well.
        p.push("alice", "kh").await;
        over.store(true, std::sync::atomic::Ordering::Relaxed);
        let most = look.join().expect("a look") >> 10;
        assert!(most > 0, "no git was seen");
        assert!(most < 150, "one push took {most} MiB");
    });
}

/// Whatever becomes of a Job whose making had no answer, it never gets another's files.
#[test]
fn a_lost_answer_gives_nobody_anothers_files() {
    run(async {
        let plan = Plan {
            held: Some(1),
            lost: Some(Lost::Made),
            ..Plan::default()
        };
        let mut p = Place::new("lost", ROOM, plan).await;
        // An error now, or a job, once that is mended.
        p.ask("alice", Ask::Queue(p.job("request-1"))).await;
        let work = p.home.join("work");
        std::fs::write(work.join("secret"), "it is bob's alone\n").expect("a file");
        git(&work, &["add", "."]);
        git(&work, &["commit", "-q", "-m", "bob's"]);
        p.commit = git(&work, &["rev-parse", "HEAD"]);
        assert!(p.push("bob", "kh").await.status.success());
        let bobs = p.ask("bob", Ask::Queue(p.job("request-2"))).await;
        assert!(matches!(bobs, Answer::Queued(_)), "{bobs:?}");
        p.start().await;
        p.ship.inside(|i| i.plan.held = None);
        let told = || {
            p.ship
                .inside(|i| i.given.contains_key(&1) || !i.jobs.contains_key(&1))
        };
        until(told).await;
        let tree = p
            .ship
            .inside(|i| i.given.get(&1).map(|f| f["tree.tar"].clone()));
        let tree = tree.unwrap_or_default();
        let tree = String::from_utf8_lossy(&tree);
        assert!(!tree.contains("bob's alone"), "alice's job has bob's files");
    });
}

#[test]
fn one_client_has_no_more_than_its_own_share() {
    run(async {
        let mut p = Place::new("each", ROOM, makes(&[("made/a", &"x".repeat(30_000))])).await;
        assert!(p.push("bob", "kh").await.status.success());
        p.each = Some(json!({"jobs": 2}));
        p.start().await;
        let first = p.queue(p.job("request-1")).await.id;
        p.wait(first).await;
        let second = p.queue(p.job("request-2")).await.id;
        p.wait(second).await;
        let said = p.refused("alice", Ask::Queue(p.job("request-3"))).await;
        assert!(said.contains("may have 2: `drop` some"), "{said}");
        // Another's share is another's.
        let bobs = p.ask("bob", Ask::Queue(p.job("request-1"))).await;
        assert!(matches!(bobs, Answer::Queued(_)), "{bobs:?}");
        p.each = Some(json!({"jobs": 9, "bytes": 50_000}));
        p.start().await;
        let said = p.refused("alice", Ask::Queue(p.job("request-3"))).await;
        assert!(said.contains("files have"), "{said}");
        p.ask(
            "alice",
            Ask::Drop {
                id: first,
                files: false,
            },
        )
        .await;
        p.queue(p.job("request-3")).await;
    });
}

/// The store itself has room for all of them.
async fn shared(name: &str, bytes: u64) -> Place {
    let mut p = Place::new(name, ROOM, makes(&[("made/a", &"x".repeat(20_000))])).await;
    p.each = Some(json!({"bytes": bytes}));
    p.start().await;
    assert!(p.push("alice", "kh").await.status.success());
    p
}

#[test]
fn what_a_job_makes_is_held_to_its_owners_share() {
    run(async {
        let p = shared("share", 55_000).await;
        let old = p.passes(1, "leaf").await.id;
        let new = p.passes(2, "leaf").await.id;
        let last = p.passes(3, "leaf").await;
        assert!(last
            .note
            .is_some_and(|n| n.ends_with(&format!("went, your jobs {old}"))));
        assert_eq!([old, new, last.id].map(|id| p.has(id)), [false, true, true]);
    });
}

impl Place {
    async fn known(&self, who: &str, id: JobId) -> JobInfo {
        match self.ask(who, Ask::Status { id }).await {
            Answer::Job(j) => j,
            other => panic!("{other:?}"),
        }
    }

    /// Runs a job of bob's to its end. It produces the same file as alice's jobs.
    async fn bobs(&self, n: u32) -> JobInfo {
        let ask = self.whole(
            &format!("request-bob-{n}"),
            json!({"run": ["build", "leaf"]}),
        );
        let job = match self.ask("bob", Ask::Queue(ask)).await {
            Answer::Queued(job) => job,
            other => panic!("{other:?}"),
        };
        let wait = Ask::Wait {
            id: job.id,
            sent: false,
        };
        let Answer::Job(end) = self.ask("bob", wait).await else {
            panic!("no job");
        };
        end
    }
}

/// The last job to finish loses its output after waiting for room, and the reason is reported. Files of jobs that have
/// just finished aren't deleted for it.
#[test]
fn full_store_keeps_fresh_files() {
    run(async {
        let p = small("others", 28_000).await;
        assert!(p.push("bob", "kh").await.status.success());
        let alices = [p.passes(1, "leaf").await.id, p.passes(2, "leaf").await.id];
        let end = p.bobs(3).await;
        assert_eq!((end.state, end.exit_code), (State::Failed, None));
        let note = end.note.expect("why");
        assert!(note.starts_with("the store is full"), "{note}");
        assert!(p.known("page", end.id).await.note == Some(note));
        assert_eq!(alices.map(|id| p.has(id)), [true, true]);
    });
}

#[test]
fn oldest_files_make_room_for_any_client() {
    run(async {
        let mut p = small("oldest", 28_000).await;
        assert!(p.push("bob", "kh").await.status.success());
        let kept = p.passes(1, "one").await.id;
        let old = p.passes(2, "two").await.id;
        p.aged(&[kept, old]).await;
        p.refused("bob", Ask::Keep { id: old }).await;
        p.refused("page", Ask::Keep { id: old }).await;
        let Answer::Job(j) = p.ask("alice", Ask::Keep { id: kept }).await else {
            panic!("not kept");
        };
        assert!(j.keeps.is_some_and(|t| t > now() + DAY - 60));
        // Files can't be kept beyond `kept_days`.
        let ended = now() - 2 * DAY - DAY / 2;
        p.changed(kept, |r| r.job.finished_at = Some(ended)).await;
        p.start().await;
        let Answer::Job(j) = p.ask("alice", Ask::Keep { id: kept }).await else {
            panic!("not kept");
        };
        assert_eq!(j.keeps, Some(ended + 3 * DAY));
        // This also holds after a restart of the API.
        p.start().await;
        let end = p.bobs(3).await;
        assert_eq!(end.state, State::Succeeded, "{end:?}");
        let note = end.note.expect("a note");
        assert!(note.ends_with("went, 1 of other clients"), "{note}");
        assert_eq!([kept, old, end.id].map(|id| p.has(id)), [true, false, true]);
        assert!(p.known("alice", old).await.emptied.is_some());
        let said = p.refused("alice", Ask::Keep { id: old }).await;
        assert!(said.contains("are gone"), "{said}");
        p.start().await;
        assert!(p.known("alice", old).await.emptied.is_some());
    });
}

/// Otherwise an incomplete set of files could be mistaken for the complete output.
#[test]
fn files_are_marked_deleted_even_if_deleting_fails() {
    run(async {
        let mut p = small("stuck", 60_000).await;
        let id = p.passes(1, "one").await.id;
        p.shelf
            .0
            .lock()
            .expect("files")
            .insert(STUCK.into(), vec![]);
        p.refused("alice", Ask::Drop { id, files: true }).await;
        assert!(p.has(id));
        p.start().await;
        assert!(p.known("alice", id).await.emptied.is_some());
        // They can be deleted later.
        p.shelf.0.lock().expect("files").remove(STUCK);
        let said = p.ask("alice", Ask::Drop { id, files: true }).await;
        assert!(
            matches!(said, Answer::Dropped { freed: 10_000, .. }),
            "{said:?}"
        );
    });
}

#[test]
fn deletable_files_do_not_block_new_jobs() {
    run(async {
        let mut p = shared("goes", 48_000).await;
        let ids = [p.passes(1, "one").await.id, p.passes(2, "two").await.id];
        let said = p.refused("alice", Ask::Queue(p.job("request-3"))).await;
        assert!(said.contains("`drop` some"), "{said}");
        p.aged(&ids).await;
        let new = p.passes(4, "four").await.id;
        assert_eq!(
            [ids[0], ids[1], new].map(|id| p.has(id)),
            [false, true, true]
        );
    });
}

/// The commit of one that waits is in the store too, and what it will leave comes.
#[test]
fn jobs_that_have_not_ended_count_for_the_share() {
    run(async {
        let p = shared("to-come", 48_000).await;
        p.passes(1, "leaf").await;
        p.ship.inside(|i| i.plan.waits = true);
        p.one(2, "leaf").await;
        let said = p.refused("alice", Ask::Queue(p.job("request-3"))).await;
        assert!(said.contains("those that haven't ended"), "{said}");
    });
}

#[test]
fn each_try_takes_away_what_the_last_one_left() {
    run(async {
        let p = Place::new("tries", ROOM, makes(&[("made/a", "1")])).await;
        p.ship.inside(|i| i.plan.torn = 2);
        let id = p.passes(1, "leaf").await.id;
        assert_eq!(p.ship.inside(|i| i.takes), 3);
        let made = format!("{}made/", store::job(id));
        let names = p.shelf.names();
        let names: Vec<_> = names.iter().filter(|n| n.starts_with(&made)).collect();
        assert_eq!(names, [&format!("{made}a")]);
    });
}

/// By 5 ms for each 2 s, 7.5 s for its fifty minutes.
#[test]
fn a_pod_that_draws_its_files_out_is_given_up() {
    run(async {
        let p = Place::new("drips", ROOM, makes(&[])).await;
        p.ship.inside(|i| i.plan.drips = true);
        let id = p.one(1, "leaf").await;
        let end = tokio::time::timeout(Duration::from_secs(25), p.wait(id)).await;
        assert_eq!(end.expect("an end").state, State::Failed);
    });
}

#[test]
fn a_request_that_asks_for_something_else_is_no_answer() {
    run(async {
        let p = Place::new("else", ROOM, makes(&[])).await;
        let job = p.queue(p.job("request-1")).await;
        assert_eq!(p.queue(p.job("request-1")).await.id, job.id);
        let mut commit = p.job("request-1");
        commit.source.as_mut().expect("a commit").commit = "0".repeat(40);
        let mut none = p.job("request-1");
        none.source = None;
        let other = p.whole("request-1", json!({"run": ["build", "other"]}));
        let sized = p.whole("request-1", json!({"size": {"minutes": 3}}));
        for q in [other, sized, commit, none, p.named("request-1", "test")] {
            let said = p.refused("alice", Ask::Queue(q)).await;
            assert!(said.contains(&format!("was for job {}", job.id)), "{said}");
        }
    });
}

/// Three days of such records are held in memory for every job, and are read again at a start.
#[test]
fn the_names_of_what_a_job_made_have_a_limit() {
    run(async {
        let deep = format!("made/{}", format!("{}/", "a".repeat(200)).repeat(4));
        let name = |n: usize| (format!("{deep}{}{n:04}", "b".repeat(87)), Vec::new());
        let plan = Plan {
            made: (0..1999).map(name).collect(),
            ..Plan::default()
        };
        let p = Place::new("names", ROOM, plan).await;
        let id = p.queue(p.job("request-1")).await.id;
        p.wait(id).await;
        until(|| p.text(&store::record(id)).is_some()).await;
        let has = p.text(&store::record(id)).expect("a record").len();
        assert!(has <= 512 << 10, "one job's record has {has} bytes");
    });
}

#[test]
fn what_a_job_may_not_keep_is_asked_for_once() {
    run(async {
        let made = (0..2001).map(|n| (format!("made/f{n}"), b"x".to_vec()));
        let plan = Plan {
            made: made.collect(),
            ..Plan::default()
        };
        let p = Place::new("many", ROOM, plan).await;
        let id = p.queue(p.job("request-1")).await.id;
        p.wait(id).await;
        let takes = p.ship.inside(|i| i.takes);
        assert_eq!(takes, 1, "it has too many files each time");
    });
}

/// As when the API's pod is deleted: the next one is there before it has ended.
#[test]
fn a_second_api_removes_nothing_of_a_job_that_passed() {
    run(async {
        let plan = Plan {
            holds: true,
            ..makes(&[("made/a", "1")])
        };
        let p = Place::new("two", ROOM, plan).await;
        let id = p.queue(p.job("request-1")).await.id;
        until(|| p.ship.inside(|i| i.given.contains_key(&id))).await;
        let mut second = Place {
            home: dir("two-b"),
            shelf: p.shelf.clone(),
            ship: p.ship.clone(),
            commit: p.commit.clone(),
            most: None,
            each: None,
            hidden: &[],
            repos: None,
            open: false,
            config: json!({}),
            every: Duration::from_millis(5),
            served: None,
        };
        second.start().await;
        // One of the two is slower to take the files, and the other has ended the job meanwhile.
        p.ship.inside(|i| {
            i.plan.stands = 1;
            i.plan.holds = false;
        });
        until(|| p.text(&store::record(id)).is_some()).await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        let record = p.text(&store::record(id)).expect("a record");
        let record: Record = serde_json::from_str(&record).expect("its form");
        assert_eq!(record.job.state, State::Succeeded);
        let made = store::made(id, "a").expect("a name");
        assert_eq!(p.text(&made).as_deref(), Some("1"));
    });
}

/// Its pod still has it all, and an hour to live.
#[test]
fn a_store_that_is_away_a_while_loses_nothing() {
    run(async {
        let plan = Plan {
            holds: true,
            ..makes(&[("made/a", "1")])
        };
        let p = Place::new("away", ROOM, plan).await;
        let id = p.queue(p.job("request-1")).await.id;
        until(|| p.ship.inside(|i| i.given.contains_key(&id))).await;
        // Until its tree is forgotten, and it is waited for.
        until(|| p.has_no_tree(id)).await;
        p.shelf.away(true);
        p.ship.inside(|i| i.plan.holds = false);
        // Twelve tries, with 5 ms for each 2 s: 1.7 s for the eleven minutes.
        tokio::time::sleep(Duration::from_secs(3)).await;
        p.shelf.away(false);
        assert_eq!(p.wait(id).await.state, State::Succeeded);
    });
}

/// Else the pod runs on to its deadline, and its room is shown as free.
#[test]
fn a_cancelled_job_goes_though_the_api_server_was_away() {
    run(async {
        let plan = Plan {
            holds: true,
            undeleted: 1,
            ..Plan::default()
        };
        let p = Place::new("stays", ROOM, plan).await;
        let id = p.queue(p.job("request-1")).await.id;
        until(|| p.ship.inside(|i| i.given.contains_key(&id))).await;
        p.ask("alice", Ask::Cancel { id }).await;
        assert_eq!(p.wait(id).await.state, State::Cancelled);
        // 10 s at the most, for a pause of 75 ms.
        until(|| p.ship.inside(|i| i.jobs.is_empty())).await;
    });
}

#[test]
fn a_cancelled_job_is_not_alive_again() {
    run(async {
        let plan = Plan {
            holds: true,
            ..Plan::default()
        };
        let mut p = Place::new("revived", ROOM, plan).await;
        let id = p.queue(p.job("request-1")).await.id;
        until(|| p.ship.inside(|i| i.given.contains_key(&id))).await;
        until(|| p.has_no_tree(id)).await;
        p.shelf.away(true);
        p.ask("alice", Ask::Cancel { id }).await;
        assert_eq!(p.wait(id).await.state, State::Cancelled);
        // The API ends while the store is still away.
        if let Some(s) = p.served.take() {
            s.shutdown_background();
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        p.shelf.away(false);
        p.start().await;
        p.ship.inside(|i| i.plan.holds = false);
        let wait = p.ask("alice", Ask::Wait { id, sent: false });
        let end = tokio::time::timeout(Duration::from_secs(10), wait).await;
        let end = end.expect("an end");
        assert!(
            !matches!(&end, Answer::Job(j) if j.state == State::Succeeded),
            "{end:?}"
        );
    });
}

/// A file that is gone doesn't come back, and the job's memory is wanted by others.
#[test]
fn a_job_whose_used_files_are_gone_fails_at_once() {
    run(async {
        let p = Place::new("used-gone", ROOM, makes(&[("made/a", "1")])).await;
        let id = p.passes(1, "deck").await.id;
        // They go while it waits: at its queueing they were looked for.
        p.ship.inside(|i| i.plan.held = Some(id + 1));
        let q = p.whole("request-2", json!({"uses": {"a": {"job": id}}}));
        let next = p.queue(q).await.id;
        let gone = |n: &String| n.contains("/made/");
        p.shelf.0.lock().expect("files").retain(|n, _| !gone(n));
        let began = tokio::time::Instant::now();
        p.ship.inside(|i| i.plan.held = None);
        assert_eq!(p.wait(next).await.state, State::Failed);
        // Twelve tries take 1.7 s here, and all of them 7.5.
        assert!(began.elapsed() < Duration::from_millis(1500));
    });
}

/// CONTRACT.md, "The store": a record whose files are gone is a job that is gone.
#[test]
fn a_job_whose_files_the_store_removed_is_not_used() {
    run(async {
        let p = Place::new("removed", ROOM, makes(&[("made/a", "1")])).await;
        let id = p.passes(1, "deck").await.id;
        // As the bucket's rule does, if it has fewer days than `kept_days`.
        p.shelf
            .0
            .lock()
            .expect("files")
            .retain(|n, _| !n.contains("/made/"));
        let q = p.whole("request-2", json!({"uses": {"a": {"job": id}}}));
        let said = p.ask("alice", Ask::Queue(q)).await;
        assert!(
            matches!(&said, Answer::Error { message } if message.contains("is gone")),
            "{said:?}"
        );
    });
}

#[test]
fn a_job_by_its_name_is_the_commits() {
    run(async {
        let p = Place::new("named", ROOM, makes(&[("made/a", "1")])).await;
        let j = p.queue(p.named("request-1", "test")).await;
        assert_eq!((j.on.as_str(), j.runs.as_str()), ("plain", "cargo test"));
        assert_eq!((j.named.as_deref(), j.duration_secs), (Some("test"), 300));
        assert_eq!(p.queue(p.named("request-1", "test")).await.id, j.id);
        let ended = p.wait(j.id).await;
        // It asked for no file, and one that it left is no failure.
        assert_eq!(ended.state, State::Succeeded);
        assert!(ended.note.is_some_and(|n| n.starts_with("it left 1 files")));
        assert!(!p.shelf.names().iter().any(|n| n.contains("/made/")));
        // The whole of it is its owner's to see, by `status` and not in a list.
        let ran = ended.ran.expect("what ran");
        assert_eq!(ran.command(), ["cargo", "test"]);
        assert!(ran.image.starts_with("a.example/plain@sha256:"));
        let Answer::Jobs { jobs, .. } = p.ask("alice", Ask::List).await else {
            panic!("no list")
        };
        assert_eq!(
            (jobs[0].ran.as_ref(), jobs[0].runs.as_str()),
            (None, "cargo test")
        );
    });
}

#[test]
fn a_closed_environment_is_only_asked() {
    run(async {
        let p = Place::new(
            "shut",
            ROOM,
            makes(&[("made/it.tar", "it"), ("made/b", "2")]),
        )
        .await;
        let ask = |request: &str| Queue {
            source: None,
            job: serde_json::from_value(json!({"where": "shut",
                "ask": {"way": "text", "fields": {"text": "$(x)"}}}))
            .expect("a job"),
            ..p.job(request)
        };
        let id = p.queue(ask("request-1")).await.id;
        let ended = p.wait(id).await;
        assert_eq!(
            (ended.state, ended.runs.as_str()),
            (State::Succeeded, "asked: text")
        );
        let given = p.ship.inside(|i| i.given[&id].clone());
        assert!(!given.contains_key("tree.tar"), "it has no commit");
        let work: botq_contract::Work =
            serde_json::from_slice(&given["job.json"]).expect("the work");
        assert_eq!(work.command, ["/bin/make-it", "now"]);
        assert_eq!(work.asked.expect("asked").fields["text"], "$(x)");
        let Answer::Made(l) = p.ask("alice", Ask::Made { id }).await else {
            panic!("no list")
        };
        assert_eq!(
            l.files.iter().map(|m| &*m.path).collect::<Vec<_>>(),
            ["it.tar"]
        );

        // Without its one file it has failed, whatever it says itself.
        p.ship.inside(|i| i.plan.made = Default::default());
        let id = p.queue(ask("request-2")).await.id;
        let ended = p.wait(id).await;
        assert_eq!((ended.state, ended.exit_code), (State::Failed, Some(0)));
        assert!(ended.note.is_some_and(|n| n.contains("it left no it.tar")));
    });
}

#[test]
fn a_job_leaves_no_more_than_it_may() {
    run(async {
        let p = Place::new("more", ROOM, makes(&[("made/a", "12"), ("made/b", "34")])).await;
        for (n, out, state) in [
            (1, json!({"files": 2, "most": 4}), State::Succeeded),
            (2, json!({"files": 1}), State::Failed),
            (3, json!({"files": 2, "most": 3}), State::Failed),
        ] {
            let q = p.whole(&format!("request-{n}"), json!({"out": out}));
            let id = p.queue(q).await.id;
            assert_eq!(p.wait(id).await.state, state, "{n}");
        }
    });
}

/// The commit's file is a stranger's.
#[test]
fn a_commits_file_is_read_with_care() {
    run(async {
        let mut p = Place::new("file", ROOM, makes(&[])).await;
        let work = p.home.join("work");
        let file = work.join("botq.yaml");
        for (n, (text, why)) in [
            (None, "has no botq.yaml"),
            (Some("x".repeat(70_000)), "65536 is the most"),
            (
                Some(JOBS.replace("test:", "a: &b {where: plain, run: [a]}\n  test:")),
                "anchor",
            ),
            (Some(JOBS.replace("botq: 1", "botq: 2")), "version 1"),
        ]
        .into_iter()
        .enumerate()
        {
            let _ = std::fs::remove_file(&file);
            if let Some(text) = text {
                std::fs::write(&file, text).expect("a file");
            }
            git(&work, &["add", "-A"]);
            git(&work, &["commit", "-q", "-m", "x"]);
            p.commit = git(&work, &["rev-parse", "HEAD"]);
            assert!(p.push("alice", "kh").await.status.success());
            let ask = Ask::Queue(p.named(&format!("request-{n}"), "test"));
            let said = p.refused("alice", ask).await;
            assert!(said.contains(why), "{why}: {said}");
        }
        // A link would lead out of the commit, or to a file that nobody looks at.
        std::fs::write(work.join("else.yaml"), JOBS).expect("a file");
        std::fs::remove_file(&file).expect("the file");
        std::os::unix::fs::symlink("else.yaml", &file).expect("a link");
        git(&work, &["add", "-A"]);
        git(&work, &["commit", "-q", "-m", "x"]);
        p.commit = git(&work, &["rev-parse", "HEAD"]);
        assert!(p.push("alice", "kh").await.status.success());
        let said = p
            .refused("alice", Ask::Queue(p.named("request-9", "test")))
            .await;
        assert!(said.contains("no regular file"), "{said}");
        // A whole job needs no such file.
        p.queue(p.job("request-9")).await;
        p.commit = "0".repeat(40);
        let said = p
            .refused("alice", Ask::Queue(p.named("request-10", "test")))
            .await;
        assert!(said.contains("push it first"), "{said}");
    });
}

#[test]
fn the_example_is_right() {
    let at = |p: &str| {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("k8s/example")
            .join(p)
    };
    Config::read(&at("config.json")).expect("a configuration");
    let all = crate::environments::Environments::read(&at("environments")).expect("them");
    assert_eq!(all.told(), "environments: plain");
}
