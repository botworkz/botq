//! The job itself: its files in place, the command that it is, and its end.

use std::{
    cell::Cell,
    fs::{self, File},
    io::{self, pipe, Read, Seek, SeekFrom, Write},
    path::Path,
    process::{Command, Stdio},
    thread::{self, sleep},
    time::{Duration, Instant},
};

use botq_contract::{pod, validate::MIB, End, Work};

use crate::{
    files::{self, at},
    procs::{self, Procs},
};

/// How long a job has to end by itself once its time is over.
const GRACE: Duration = Duration::from_secs(20);
/// What the pod's own processes have in memory, among the rest.
pub const MEMORY: &str = "/sys/fs/cgroup/memory.stat";

/// The log, and the container's own output beside it.
struct Log {
    file: File,
    beside: Box<dyn Write + Send>,
    /// How much of the job's output goes into it. What the program itself says always does.
    left: u64,
    most: u64,
    is_full: bool,
}

impl Log {
    fn new(file: File, beside: impl Write + Send + 'static, most: u64) -> Log {
        Log {
            file,
            beside: Box::new(beside),
            left: most,
            most,
            is_full: false,
        }
    }

    /// The job's own output, as far as there is room for it.
    fn output(&mut self, bytes: &[u8]) {
        let fits = bytes.len().min(self.left.try_into().unwrap_or(usize::MAX));
        self.write(&bytes[..fits]);
        self.left -= fits as u64;
        if fits < bytes.len() && !self.is_full {
            self.full();
        }
    }

    fn full(&mut self) {
        self.is_full = true;
        self.write(b"\n");
        let most = self.most / MIB;
        self.say(&format!(
            "the log has {most} MiB, and no more of the job's output is kept"
        ));
    }

    fn write(&mut self, bytes: &[u8]) {
        // A full disk doesn't end the job here: its own writes tell it.
        let _ = self.file.write_all(bytes);
        let beside = &mut self.beside;
        let _ = beside.write_all(bytes).and_then(|()| beside.flush());
    }

    fn say(&mut self, text: &str) {
        self.write(format!("botq-job: {text}\n").as_bytes());
    }

    /// `files::own`, with a log that is no longer than it may be: the job can write to the file too.
    fn own(&mut self, work: &Path) -> io::Result<()> {
        // The program's own words come on top, and are few.
        if self.file.metadata()?.len() > self.most + MIB {
            self.file.set_len(self.most)?;
            self.file.seek(SeekFrom::End(0))?;
            self.full();
        }
        files::own(work, &mut self.file)
    }
}

/// To whoever watches the pod: the job has no log yet.
fn say(text: &str) {
    let _ = writeln!(io::stdout(), "botq-job: {text}");
}

/// Runs the one job of this pod, once it has come, and stays until the API has what it made.
pub fn run(work: &Path, stat: &Path) -> io::Result<u8> {
    let procs = Procs::new()?;
    let began = Instant::now();
    say("waiting for the job's files");
    let job = at(work, pod::JOB);
    while !job.exists() {
        if procs.asked_to_end() {
            return Ok(143);
        }
        sleep(procs::LOOK);
    }
    say(&format!(
        "the job's files are here: {} MiB, after {} seconds",
        files::on_disk(&at(work, pod::IN)).div_ceil(MIB),
        began.elapsed().as_secs()
    ));
    fs::create_dir_all(at(work, pod::OWN))?;
    let log = File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(at(work, pod::LOG))?;
    let mut log = Log::new(log, io::stdout(), pod::LOG_MOST);
    let end = match ran(work, stat, &procs, &mut log) {
        Ok(Some(end)) => end,
        Ok(None) => return Ok(143),
        Err(e) => {
            log.say(&e.to_string());
            End {
                exit_code: None,
                timed_out: false,
            }
        }
    };
    log.own(work)?;
    files::end(work, &serde_json::to_vec(&end)?)?;
    while !at(work, files::LEFT).exists() && !procs.asked_to_end() {
        sleep(procs::LOOK);
    }
    Ok(0)
}

/// None if the pod is to end before the job has.
fn ran(work: &Path, stat: &Path, procs: &Procs, log: &mut Log) -> io::Result<Option<End>> {
    let job: Work = serde_json::from_slice(&fs::read(at(work, pod::JOB))?)?;
    let limits = Limits {
        until: Instant::now() + Duration::from_secs(job.timeout_secs),
        work,
        disk: job.disk,
        stat,
        look: Cell::new(Instant::now()),
        memory: Cell::new(0),
        written: Cell::new(0),
    };
    let Some(mut ended) = unpacked(work, &job, procs, log, &limits)? else {
        return Ok(None);
    };
    if ended == Ended::By(Some(0)) {
        if let Some(asked) = &job.asked {
            fs::write(at(work, pod::ASK), serde_json::to_vec(asked)?)?;
        }
        let uses = at(work, pod::IN).join("uses");
        if uses.exists() {
            fs::rename(uses, at(work, pod::USES))?;
        }
        fs::create_dir(at(work, pod::OUT))?;
        match run_to_its_end(command(work, &job)?, procs, log, &limits)? {
            Some(end) => ended = end,
            None => return Ok(None),
        }
        log.own(work)?;
        match files::unkept(work) {
            Ok(0) => {}
            Ok(n) => log.say(&format!("{n} links or other things in out aren't kept")),
            Err(e) => log.say(&format!("nothing that it made is kept: {e}")),
        }
    }
    // So that the next one like it asks for what it needs.
    let peak = limits.memory.get();
    if peak > 0 {
        log.say(&format!(
            "memory: {} MiB at the most, of the {} that it asked for; disk: {} MiB, of the {} set aside for it",
            peak.div_ceil(MIB),
            job.memory / MIB,
            limits.written.get().div_ceil(MIB),
            job.disk / MIB
        ));
    }
    let (exit_code, timed_out) = match ended {
        Ended::By(code) => (code, false),
        Ended::Time => {
            log.say(&format!("ended: its {} seconds are over", job.timeout_secs));
            (None, true)
        }
        Ended::Disk(used) => {
            let (used, may) = (used.div_ceil(MIB), job.disk / MIB);
            log.say(&format!(
                "ended: it has {used} MiB on disk, and asked for {may}"
            ));
            (None, false)
        }
    };
    Ok(Some(End {
        exit_code,
        timed_out,
    }))
}

/// The job's command, in the commit's files if there are any. What was asked is in a file, and never in here.
fn command(work: &Path, job: &Work) -> io::Result<Command> {
    let home = work.join("home");
    fs::create_dir_all(&home)?;
    let (program, args) = job
        .command
        .split_first()
        .ok_or_else(|| io::Error::other("the job has no command"))?;
    let mut command = Command::new(program);
    command
        .args(args)
        .current_dir(match job.source {
            Some(_) => at(work, pod::TREE),
            None => work.into(),
        })
        .env("HOME", home)
        .env("LANG", "C.UTF-8")
        .env(pod::CPUS, job.cpu_milli.div_ceil(1000).to_string())
        .env(pod::MEMORY, (job.memory / MIB).to_string())
        .env(pod::DISK, (job.disk / MIB).to_string());
    Ok(command)
}

/// The commit's files, if it has a commit, in the tree. By this program, and not by one of the image's.
/// None if the pod is to end.
fn unpacked(
    work: &Path,
    job: &Work,
    procs: &Procs,
    log: &mut Log,
    limits: &Limits,
) -> io::Result<Option<Ended>> {
    let Some(source) = &job.source else {
        return Ok(Some(Ended::By(Some(0))));
    };
    log.say(&format!("{} at {}", source.repo, source.commit));
    let tree = at(work, pod::TREE);
    fs::create_dir(&tree)?;
    let tar = at(work, files::TREE_TAR);
    let ended = Cell::new(None);
    let file = Watched {
        file: File::open(&tar)?,
        stops: || {
            let over = limits.over();
            ended.set(over);
            over.is_some() || procs.asked_to_end()
        },
    };
    let done = unpack(file, &tree);
    if procs.asked_to_end() {
        return Ok(None);
    }
    if let Some(ended) = ended.take() {
        return Ok(Some(ended));
    }
    done.map_err(|e| io::Error::other(format!("the commit's files can't be unpacked: {e}")))?;
    fs::remove_file(tar)?;
    Ok(Some(Ended::By(Some(0))))
}

fn unpack(from: impl Read, tree: &Path) -> io::Result<()> {
    let mut tar = tar::Archive::new(from);
    // As with the usual umask.
    tar.set_mask(0o022);
    for entry in tar.entries()? {
        let mut entry = entry?;
        if !entry.unpack_in(tree)? {
            let path = entry.path()?.display().to_string();
            return Err(io::Error::other(format!("{path:?} is no path in it")));
        }
    }
    Ok(())
}

/// A file whose reading ends with an error as soon as it is to stop.
struct Watched<F> {
    file: File,
    stops: F,
}

impl<F: Fn() -> bool> Read for Watched<F> {
    fn read(&mut self, to: &mut [u8]) -> io::Result<usize> {
        match (self.stops)() {
            true => Err(io::Error::other("stopped")),
            false => self.file.read(to),
        }
    }
}

struct Limits<'a> {
    until: Instant,
    work: &'a Path,
    disk: u64,
    /// The kernel's file of what the pod has in memory.
    stat: &'a Path,
    /// When to look at the memory and the disk again.
    look: Cell<Instant>,
    /// The most seen, in the looks that there were.
    memory: Cell<u64>,
    written: Cell<u64>,
}

impl Limits<'_> {
    /// Whether the job is over one of them. It can be asked at any time, and looks every second or so.
    fn over(&self) -> Option<Ended> {
        let now = Instant::now();
        if now >= self.until {
            return Some(Ended::Time);
        }
        if now < self.look.get() {
            return None;
        }
        let there = fs::read_to_string(self.stat).map_or(0, |s| in_memory(&s));
        self.memory.set(self.memory.get().max(there));
        let used = self.on_disk();
        // A tenth of the time at most, where there are very many files.
        self.look
            .set(now + (now.elapsed() * 10).max(Duration::from_secs(1)));
        (used > self.disk).then_some(Ended::Disk(used))
    }

    /// What the job has on disk now, which counts for the most.
    fn on_disk(&self) -> u64 {
        let used = files::on_disk(self.work) + procs::nameless(self.work);
        self.written.set(self.written.get().max(used));
        used
    }
}

/// The bytes in memory that aren't a file's: those the kernel can't take back, a VM's among them.
fn in_memory(stat: &str) -> u64 {
    let of = |l: &str| {
        let (what, bytes) = l.split_once(' ')?;
        bytes
            .parse::<u64>()
            .ok()
            .filter(|_| matches!(what, "anon" | "shmem"))
    };
    stat.lines().filter_map(of).sum()
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Ended {
    /// By itself, with this code, or by a signal.
    By(Option<i32>),
    Time,
    /// With so many bytes written.
    Disk(u64),
}

/// Runs it until it ends or is over a limit, and nothing that it started is left. None if the pod
/// is to end.
fn run_to_its_end(
    mut c: Command,
    procs: &Procs,
    log: &mut Log,
    limits: &Limits,
) -> io::Result<Option<Ended>> {
    let (mut output, to) = pipe()?;
    c.stdin(Stdio::null()).stdout(to.try_clone()?).stderr(to);
    let name = c.get_program().to_string_lossy().into_owned();
    let child = c
        .spawn()
        .map_err(|e| io::Error::other(format!("{name} can't be started: {e}")))?
        .id();
    // It holds the pipe's other end, which has to be closed for the output to end.
    drop(c);
    thread::scope(|s| {
        s.spawn(move || {
            let mut bytes = [0; 64 * 1024];
            while let Ok(n @ 1..) = output.read(&mut bytes) {
                log.output(&bytes[..n]);
            }
        });
        let ended = loop {
            if let Some(status) = procs.reap(child) {
                break Ended::By(status.code());
            }
            if procs.asked_to_end() {
                procs.end(Duration::from_secs(5));
                return Ok(None);
            }
            if let Some(over) = limits.over() {
                // One that is over its disk isn't asked: it would write on.
                if over == Ended::Time {
                    procs.end(GRACE);
                }
                break over;
            }
            sleep(procs::LOOK);
        };
        // What it left in the background would hold the output open too.
        procs.end(Duration::ZERO);
        // One that was quick may have written since the last look.
        limits.on_disk();
        Ok(Some(ended))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_log_has_an_end_whoever_writes_it() {
        let work = std::env::temp_dir().join(format!("botq-job-log-{}", std::process::id()));
        let _ = fs::remove_dir_all(&work);
        fs::create_dir_all(at(&work, pod::OWN)).expect("own");
        let path = at(&work, pod::LOG);
        let mut open = File::options();
        let file = open.read(true).write(true).create_new(true).open(&path);
        // Not to the tests' own output: a line of 2 MiB there stops GitHub's runner.
        let mut log = Log::new(file.expect("a log"), io::sink(), 2 * MIB);
        let full = "\nbotq-job: the log has 2 MiB, and no more of the job's output is kept\n";
        let half = vec![b'x'; MIB as usize];
        for _ in 0..5 {
            log.output(&half);
        }
        log.say("ended");
        let end = format!("{full}botq-job: ended\n");
        let text = fs::read_to_string(&path).expect("the log");
        assert_eq!(text.len(), 2 * half.len() + end.len());
        assert!(text.ends_with(&end));

        // As long as its owner likes, and with nothing in it.
        let job = File::options().write(true).open(&path).expect("the file");
        job.set_len(1 << 40).expect("longer");
        log.own(&work).expect("own");
        log.say("ended");
        let text = fs::read_to_string(&path).expect("the log");
        assert_eq!(text.len(), 2 * half.len() + end.len());
        assert!(text.ends_with(&end));
        fs::remove_dir_all(work).expect("removed");
    }

    /// With the commit's id in a header of its own, before the files.
    #[test]
    fn what_git_writes_is_unpacked_and_nothing_gets_out() {
        let work = std::env::temp_dir().join(format!("botq-job-tar-{}", std::process::id()));
        let _ = fs::remove_dir_all(&work);
        let (repo, tree) = (work.join("repo"), work.join("tree"));
        for d in [&repo, &tree] {
            fs::create_dir_all(d).expect("a directory");
        }
        fs::write(repo.join("a"), "a").expect("a file");
        let git = |args: &[&str]| {
            let mut c = Command::new("git");
            c.current_dir(&repo)
                .args(["-c", "user.name=a", "-c", "user.email=a@example"]);
            let out = c.args(args).output().expect("git");
            assert!(out.status.success(), "{args:?}");
            out.stdout
        };
        git(&["init", "-q"]);
        git(&["add", "a"]);
        git(&["commit", "-q", "-m", "a"]);
        unpack(&git(&["archive", "HEAD"])[..], &tree).expect("unpacked");
        let names = fs::read_dir(&tree)
            .expect("tree")
            .map(|e| e.expect("one").file_name());
        assert_eq!(names.collect::<Vec<_>>(), ["a"]);

        // Through a link that came before it, and by its name.
        let mut to = tar::Builder::new(Vec::new());
        let mut link = tar::Header::new_gnu();
        link.set_entry_type(tar::EntryType::Symlink);
        link.set_size(0);
        to.append_link(&mut link, "out", &work).expect("a link");
        let mut file = tar::Header::new_gnu();
        file.set_size(1);
        to.append_data(&mut file, "out/there", &b"x"[..])
            .expect("a file");
        assert!(unpack(&to.into_inner().expect("a tar")[..], &tree).is_err());
        let mut to = tar::Builder::new(Vec::new());
        let mut up = tar::Header::new_gnu();
        up.as_gnu_mut().expect("gnu").name[..8].copy_from_slice(b"../there");
        up.set_size(1);
        up.set_cksum();
        to.append(&up, &b"x"[..]).expect("a file");
        assert!(unpack(&to.into_inner().expect("a tar")[..], &tree).is_err());
        assert!(!work.join("there").exists());
        fs::remove_dir_all(work).expect("removed");
    }
}
