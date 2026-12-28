//! What the clients pushed: a bare repository for each owner and name, so nobody is shown another's
//! refs. It is a cache on an empty directory: a push comes before each job.

use std::{
    collections::HashMap,
    fs, io,
    net::Shutdown,
    os::{
        fd::OwnedFd,
        unix::{
            fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
            net::UnixStream,
        },
    },
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        atomic::{AtomicU64, Ordering::Relaxed},
        Arc, Mutex, MutexGuard, PoisonError,
    },
    time::{Duration, SystemTime},
};

use botq_contract::door::PUSH_BYTES;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::{Child, Command},
    sync::{OwnedMutexGuard, OwnedSemaphorePermit, Semaphore},
    time::timeout,
};

/// Over this, whole repositories go, the one longest unused first. If those in use have more, no push
/// is taken.
const MOST: u64 = 4 << 30;

/// The same for the repositories of one owner.
const SHARE: u64 = 2 << 30;

/// How many refs a repository may have, each a file and a block of its own, and how long a name.
const REFS: usize = 400;
const NAME: usize = 250;

/// The one hook that a push runs into: git has no limit of its own for refs.
fn hook() -> String {
    format!(
        r#"#!/bin/sh
n=$(git for-each-ref --format=x | wc -l)
while read -r old new ref; do
    [ "${{#ref}}" -le {NAME} ] || {{ echo "a ref's name has {NAME} bytes at most" >&2; exit 1; }}
    case $old in *[!0]*) ;; *) n=$((n + 1)) ;; esac
    case $new in *[!0]*) ;; *) n=$((n - 1)) ;; esac
done
[ "$n" -le {REFS} ] || {{ echo "a repository has {REFS} refs at most here, and would have $n" >&2; exit 1; }}
"#
    )
}

/// A repository goes this long after its last push or job, as a job's files do in the store.
const STAYS: Duration = Duration::from_secs(3 * 24 * 3600);

/// How often that is looked at.
const LOOKS: Duration = Duration::from_secs(3600);

/// How many push at once, each of another owner. With the longest pushes, MOST and a tree this stays
/// under the 8G that the pod has: over them it would be evicted.
const PUSHES: usize = 3;

/// How long a push may take: a client that is gone says nothing, and holds one of the places.
const PUSH: Duration = Duration::from_secs(600);

/// How long git has to end once a push's connection is shut.
const ENDS: Duration = Duration::from_secs(10);

/// The memory of one git that reads what a client has sent, in KiB. A push may be two of them. Three
/// pushes, a tree and the API have to fit the container's 1Gi: over it all of them would be ended.
const MEMORY: u32 = 96 * 1024;

/// How long a commit's files may take to be written.
const ARCHIVE: Duration = Duration::from_secs(120);

/// The most files and directories of a commit. A few kilobytes can name a tree without an end.
const ENTRIES: usize = 500_000;

/// It goes before a commit's own `.gitattributes`, by which `git archive` would leave files out, or write others.
const ATTRIBUTES: &str = "* -export-ignore -export-subst\n";

/// The largest tree.
const TREE: u64 = 2 << 30;

pub struct Repos {
    home: PathBuf,
    /// The repositories at which something is at work, and how much: none of these is removed.
    used: Mutex<HashMap<PathBuf, usize>>,
    /// Of an owner's pushes one goes at a time, and of its trees too, so that nobody takes all places.
    pushing: Turns,
    asking: Turns,
    pushes: Semaphore,
    trees: Arc<Semaphore>,
    /// For the names of what is about to be removed.
    gone: AtomicU64,
    /// PUSH, MOST and SHARE, but in tests.
    pub push: Duration,
    pub most: u64,
    pub share: u64,
}

/// A lock for each owner.
#[derive(Default)]
struct Turns(Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>);

impl Turns {
    async fn of(&self, owner: &str) -> OwnedMutexGuard<()> {
        let lock = locked(&self.0).entry(owner.into()).or_default().clone();
        lock.lock_owned().await
    }
}

fn locked<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Keeps a repository from being removed.
struct Using<'a>(&'a Repos, PathBuf);

impl Drop for Using<'_> {
    fn drop(&mut self) {
        let mut used = locked(&self.0.used);
        if let Some(n) = used.get_mut(&self.1) {
            *n -= 1;
            if *n == 0 {
                used.remove(&self.1);
            }
        }
    }
}

/// A commit's files as a tar, in a file that is gone once it is closed. The next one waits for that, as the
/// pod's disk has room for one.
pub struct Tree {
    pub file: fs::File,
    _place: OwnedSemaphorePermit,
}

/// git with nobody's configuration but the repository's own, for what is ours.
fn git() -> Command {
    clean(Command::new("git"))
}

/// The same for what a client has sent, which may name any size. A large file is then never in memory as
/// a whole, and what would take more all the same fails by itself.
fn held() -> Command {
    let mut c = Command::new("sh");
    c.arg("-c")
        .arg(format!(r#"ulimit -d {MEMORY} && exec git "$@""#))
        .arg("git")
        .args(["-c", "core.bigFileThreshold=8m", "-c", "pack.threads=1"])
        .args(["-c", "core.deltaBaseCacheLimit=16m"]);
    clean(c)
}

fn clean(mut c: Command) -> Command {
    c.env_clear()
        .env("PATH", "/usr/local/bin:/usr/bin:/bin")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        // Else a client's refs/replace/X would make X another commit than it is.
        .env("GIT_NO_REPLACE_OBJECTS", "1")
        .kill_on_drop(true);
    c
}

/// What it says, once it has ended well, or its last words.
async fn said(c: &mut Command) -> io::Result<Vec<u8>> {
    let out = c.stdin(Stdio::null()).output().await?;
    match out.status.success() {
        true => Ok(out.stdout),
        false => {
            let why = String::from_utf8_lossy(&out.stderr);
            Err(io::Error::other(format!("git: {}", why.trim())))
        }
    }
}

fn private(p: &Path) -> io::Result<()> {
    fs::DirBuilder::new().recursive(true).mode(0o700).create(p)
}

/// What it takes on the disk, by whole blocks, and a directory has some too.
fn weight(at: &Path) -> u64 {
    let own = at.symlink_metadata().map_or(0, |m| m.blocks() * 512);
    let one = |e: fs::DirEntry| match e.metadata() {
        Ok(m) if m.is_dir() => weight(&e.path()),
        Ok(m) => m.blocks() * 512,
        Err(_) => 0,
    };
    let under = fs::read_dir(at).into_iter().flatten().flatten();
    own + under.map(one).sum::<u64>()
}

/// How many files there are under a directory.
fn files(at: &Path) -> usize {
    let one = |e: fs::DirEntry| match e.file_type() {
        Ok(t) if t.is_dir() => files(&e.path()),
        _ => 1,
    };
    fs::read_dir(at)
        .into_iter()
        .flatten()
        .flatten()
        .map(one)
        .sum()
}

impl Repos {
    pub fn new(home: PathBuf) -> io::Result<Repos> {
        private(&home.join("repos"))?;
        // Trees that an earlier process was writing.
        let _ = fs::remove_dir_all(home.join("trees"));
        private(&home.join("trees"))?;
        let hooks = home.join("hooks");
        private(&hooks)?;
        let _ = fs::remove_file(hooks.join("pre-receive"));
        let mut file = fs::File::options()
            .write(true)
            .create_new(true)
            .mode(0o700)
            .open(hooks.join("pre-receive"))?;
        io::Write::write_all(&mut file, hook().as_bytes())?;
        Ok(Repos {
            home,
            used: Mutex::default(),
            pushing: Turns::default(),
            asking: Turns::default(),
            pushes: Semaphore::new(PUSHES),
            trees: Arc::new(Semaphore::new(1)),
            gone: AtomicU64::new(0),
            push: PUSH,
            most: MOST,
            share: SHARE,
        })
    }

    fn at(&self, owner: &str, repo: &str) -> PathBuf {
        self.home
            .join("repos")
            .join(owner)
            .join(format!("{repo}.git"))
    }

    fn using(&self, at: PathBuf) -> Using<'_> {
        *locked(&self.used).entry(at.clone()).or_default() += 1;
        Using(self, at)
    }

    /// Whether it went. One that is in use stays, and nobody waits for another.
    fn remove(&self, at: &Path) -> bool {
        let n = self.gone.fetch_add(1, Relaxed);
        let to = self.home.join("trees").join(format!("gone-{n}"));
        {
            let used = locked(&self.used);
            if used.contains_key(at) || fs::rename(at, &to).is_err() {
                return false;
            }
        }
        // Whatever is left of it goes when the API starts.
        let _ = fs::remove_dir_all(to);
        true
    }

    /// Removes what was last used before `since`, and then the longest unused until `most` is left: of
    /// one owner's, or of all.
    fn tidy(&self, of: Option<&str>, most: u64, since: SystemTime) {
        let dirs = |p: &Path| {
            let all = fs::read_dir(p).into_iter().flatten().flatten();
            all.map(|e| e.path()).collect::<Vec<_>>()
        };
        let mut all: Vec<_> = dirs(&self.home.join("repos"))
            .iter()
            .filter(|owner| of.is_none_or(|of| owner.ends_with(of)))
            .flat_map(|owner| dirs(owner))
            .map(|p| {
                let used = fs::metadata(p.join("used")).and_then(|m| m.modified());
                (used.unwrap_or(SystemTime::UNIX_EPOCH), weight(&p), p)
            })
            .collect();
        all.sort();
        let mut sum: u64 = all.iter().map(|(_, size, _)| size).sum();
        for (used, size, path) in all {
            if used >= since && sum <= most {
                break;
            }
            if self.remove(&path) {
                sum -= size;
            }
        }
    }

    /// Removes for ever what nobody has used for STAYS.
    pub async fn age(&self) -> std::convert::Infallible {
        loop {
            self.tidy(None, u64::MAX, SystemTime::now() - STAYS);
            tokio::time::sleep(LOOKS).await;
        }
    }

    /// Room for more, for one owner or for all. False if what is in use has too much by itself.
    fn room(&self, of: Option<&str>, most: u64) -> bool {
        let all = self.home.join("repos");
        let at = of.map_or(all.clone(), |of| all.join(of));
        if weight(&at) <= most {
            return true;
        }
        self.tidy(of, most, SystemTime::now() - STAYS);
        weight(&at) <= most
    }

    /// Room for a push, or why there is none.
    fn may_push(&self, owner: &str, at: &Path) -> io::Result<()> {
        // Each push leaves a ref, and none goes by itself: with half of them it begins anew.
        if files(&at.join("refs")) >= REFS / 2 {
            self.remove(at);
        }
        let why = if !self.room(Some(owner), self.share) {
            format!(
                "your repositories here have more than {} MiB, and a job is being queued from them",
                self.share >> 20
            )
        } else if !self.room(None, self.most) {
            "botq has no room for a push now".into()
        } else {
            return Ok(());
        };
        Err(io::Error::other(format!("{why}: push again in a minute")))
    }

    /// Takes a push from a connection, and answers git's client on it. What git itself finds wrong it has
    /// told the client.
    pub async fn receive(&self, owner: &str, repo: &str, s: &UnixStream) -> io::Result<()> {
        let _mine = self.pushing.of(owner).await;
        let _one = self.pushes.acquire().await.map_err(io::Error::other)?;
        let at = self.at(owner, repo);
        self.may_push(owner, &at)?;
        let _here = self.using(at.clone());
        self.there(&at).await?;
        let mut child = held()
            .arg("-c")
            .arg(format!(
                "core.hooksPath={}",
                self.home.join("hooks").display()
            ))
            .arg("-c")
            .arg(format!("receive.maxInputSize={PUSH_BYTES}"))
            .args(["-c", "gc.auto=0", "-c", "transfer.fsckObjects=true"])
            // Always by index-pack: the other way holds every small object in memory.
            .args(["-c", "receive.unpackLimit=1"])
            .arg("receive-pack")
            .arg(at)
            .stdin(OwnedFd::from(s.try_clone()?))
            .stdout(OwnedFd::from(s.try_clone()?))
            .spawn()?;
        if let Ok(ended) = timeout(self.push, child.wait()).await {
            return ended.map(drop);
        }
        // To end git alone isn't enough: a child of its own goes on reading. At the end of what it reads
        // git still says so to the client, and with both ways shut it ends if nobody listens.
        for how in [Shutdown::Read, Shutdown::Both] {
            let _ = s.shutdown(how);
            if ended_soon(&mut child).await {
                break;
            }
        }
        let most = self.push.as_secs();
        Err(io::Error::other(format!("a push may take {most} s")))
    }

    /// The repository, made if it isn't there, and used now.
    async fn there(&self, at: &Path) -> io::Result<()> {
        if !at.join("HEAD").exists() {
            private(at.parent().unwrap_or(&self.home))?;
            said(git().args(["init", "-q", "--bare", "--template="]).arg(at)).await?;
        }
        private(&at.join("info"))?;
        // Not written anew each time: a tree may be read at the same moment, and would find it empty.
        let attributes = at.join("info/attributes");
        if fs::read(&attributes).ok().as_deref() != Some(ATTRIBUTES.as_bytes()) {
            fs::write(attributes, ATTRIBUTES)?;
        }
        fs::write(at.join("used"), "")
    }

    /// A file at the top of a commit, of `most` bytes at most. None if there is no such commit here; an error in words
    /// if the commit has no such file, or no regular one.
    pub async fn file(
        &self,
        owner: &str,
        repo: &str,
        commit: &str,
        file: &str,
        most: usize,
    ) -> io::Result<Option<Result<Vec<u8>, String>>> {
        let _mine = self.asking.of(owner).await;
        let at = self.at(owner, repo);
        let _here = self.using(at.clone());
        if !has(&at, commit).await? {
            return Ok(None);
        }
        let read = async |args: &[&str]| {
            let mut c = held();
            c.arg("--git-dir").arg(&at).args(args);
            let out = timeout(ARCHIVE, c.stderr(Stdio::null()).output()).await;
            let out = out.map_err(|_| io::ErrorKind::TimedOut)??;
            match out.status.success() {
                true => Ok(out.stdout),
                false => Err(io::Error::other(format!("git {} failed", args[0]))),
            }
        };
        // MODE TYPE ID SIZE<tab>NAME, of this name alone.
        let line = read(&["ls-tree", "-l", "-z", commit, "--", file]).await?;
        let line = String::from_utf8_lossy(&line);
        let of: Vec<&str> = line.split_whitespace().take(4).collect();
        let &[mode, _, id, size] = &of[..] else {
            return Ok(Some(Err(format!("the commit has no {file}"))));
        };
        if !matches!(mode, "100644" | "100755") {
            return Ok(Some(Err(format!("{file} is no regular file"))));
        }
        match size.parse::<usize>() {
            Ok(n) if n <= most => read(&["cat-file", "blob", id]).await.map(|b| Some(Ok(b))),
            _ => Ok(Some(Err(format!(
                "{file} has {size} bytes, and {most} is the most"
            )))),
        }
    }

    /// The commit's files as a tar, in a file that is gone once it is closed; None if no such
    /// commit was pushed.
    pub async fn tree(&self, owner: &str, repo: &str, commit: &str) -> io::Result<Option<Tree>> {
        let _mine = self.asking.of(owner).await;
        let at = self.at(owner, repo);
        let _here = self.using(at.clone());
        if !has(&at, commit).await? {
            return Ok(None);
        }
        fs::write(at.join("used"), "")?;
        // Before the place that all share.
        let counted = timeout(ARCHIVE, counted(&at, commit)).await;
        counted.map_err(|_| io::ErrorKind::TimedOut)??;
        let place = self.trees.clone().acquire_owned().await;
        let place = place.map_err(io::Error::other)?;
        let path = self.home.join("trees").join("tree.tar");
        let _ = fs::remove_file(&path);
        let file = fs::File::create_new(&path)?;
        let reader = fs::File::open(&path);
        fs::remove_file(&path)?;
        let mut writes = held()
            .arg("--git-dir")
            .arg(&at)
            .args(["archive", "--format=tar", commit])
            .stdout(Stdio::piped())
            .spawn()?;
        let tar = writes.stdout.take().ok_or(io::ErrorKind::BrokenPipe)?;
        let mut file = tokio::fs::File::from_std(file);
        let written = timeout(ARCHIVE, async {
            if tokio::io::copy(&mut tar.take(TREE), &mut file).await? == TREE {
                return Err(io::Error::other("the commit's files are over 2 GiB"));
            }
            file.flush().await?;
            match writes.wait().await?.success() {
                true => Ok(()),
                false => Err(io::Error::other("git archive failed")),
            }
        });
        // Dropped, it ends git too, which has no child here.
        written.await.map_err(|_| {
            let most = ARCHIVE.as_secs();
            io::Error::other(format!("the commit's files aren't written within {most} s"))
        })??;
        Ok(Some(Tree {
            file: reader?,
            _place: place,
        }))
    }
}

async fn has(at: &Path, commit: &str) -> io::Result<bool> {
    let has = held()
        .arg("--git-dir")
        .arg(at)
        .args(["cat-file", "-e", &format!("{commit}^{{commit}}")])
        .stderr(Stdio::null())
        .status()
        .await?;
    Ok(has.success())
}

/// An error if the commit has more than ENTRIES.
async fn counted(at: &Path, commit: &str) -> io::Result<()> {
    let mut lists = held()
        .arg("--git-dir")
        .arg(at)
        .args(["ls-tree", "-r", "-t", "-z", "--name-only", commit])
        .stdout(Stdio::piped())
        .spawn()?;
    let mut names = lists.stdout.take().ok_or(io::ErrorKind::BrokenPipe)?;
    let (mut part, mut all) = (vec![0; 64 << 10], 0);
    loop {
        let got = names.read(&mut part).await?;
        if got == 0 {
            break;
        }
        all += part[..got].iter().filter(|b| **b == 0).count();
        // Returned from here, git ends too.
        if all > ENTRIES {
            return Err(io::Error::other(format!(
                "the commit has over {ENTRIES} files and directories"
            )));
        }
    }
    match lists.wait().await?.success() {
        true => Ok(()),
        false => Err(io::Error::other("git ls-tree failed")),
    }
}

async fn ended_soon(git: &mut Child) -> bool {
    timeout(ENDS, git.wait()).await.is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::{dir, git};

    #[test]
    fn the_longest_unused_goes_first_and_the_old_in_any_case() {
        let home = dir("tidy");
        let repos = Repos::new(home).expect("a home");
        let at = |secs| SystemTime::UNIX_EPOCH + Duration::from_secs(secs);
        for (owner, used) in [("alice", 9), ("bob", 8), ("carol", 7)] {
            let path = repos.at(owner, "kh");
            private(&path).expect("a directory");
            fs::write(path.join("pack"), [0; 1000]).expect("a pack");
            let file = fs::File::create(path.join("used")).expect("used");
            file.set_modified(at(used)).expect("a time");
        }
        let there = || ["alice", "bob", "carol"].map(|o| repos.at(o, "kh").exists());
        let one = weight(&repos.at("alice", "kh"));
        assert!(one >= 1000);
        repos.tidy(None, 3 * one, at(7));
        assert_eq!(there(), [true, true, true]);
        repos.tidy(Some("bob"), one, at(0));
        assert_eq!(there(), [true, true, true]);
        repos.tidy(None, 2 * one, at(0));
        assert_eq!(there(), [true, true, false]);
        repos.tidy(None, u64::MAX, at(9));
        assert_eq!(there(), [true, false, false]);
        repos.tidy(Some("alice"), 0, at(0));
        assert_eq!(there(), [false, false, false]);
    }

    #[test]
    fn a_small_file_has_a_block_and_a_directory_too() {
        let home = dir("weight");
        for n in 0..50 {
            fs::create_dir(home.join(format!("d{n}"))).expect("a directory");
            fs::write(home.join(format!("d{n}/ref")), [b'0'; 41]).expect("a ref");
        }
        let on_disk = std::process::Command::new("du")
            .args(["-s", "-B1"])
            .arg(&home)
            .output()
            .expect("du");
        let on_disk = String::from_utf8_lossy(&on_disk.stdout);
        let on_disk = on_disk.split_whitespace().next().expect("a number");
        assert_eq!(weight(&home).to_string(), on_disk);
        assert_eq!(files(&home), 50);
        let _ = fs::remove_dir_all(home);
    }

    #[tokio::test]
    async fn what_is_in_use_counts_and_takes_nothing_from_others() {
        let home = dir("shares");
        let mut repos = Repos::new(home.clone()).expect("a home");
        (repos.share, repos.most) = (1 << 20, 3 << 20);
        let fill = |owner: &str, name: &str, bytes: usize| {
            let at = repos.at(owner, name);
            private(&at).expect("a directory");
            fs::write(at.join("pack"), vec![1; bytes]).expect("a pack");
            fs::write(at.join("used"), "").expect("used");
            at
        };
        let bobs = fill("bob", "kh", 1000);
        let alices = fill("alice", "kh", 2 << 20);
        let (ours, _theirs) = UnixStream::pair().expect("a pair");
        let here = repos.using(alices.clone());
        let e = repos.receive("alice", "other", &ours).await;
        let e = e.expect_err("she has more than her share").to_string();
        assert!(e.contains("your repositories here"), "{e}");
        let carols = fill("carol", "kh", 2 << 20);
        let hers = repos.using(carols.clone());
        let bob = repos.using(bobs.clone());
        let e = repos.may_push("bob", &bobs).expect_err("all are in use");
        assert!(e.to_string().contains("no room for a push now"), "{e}");
        drop((here, hers, bob));
        repos.may_push("alice", &alices).expect("hers goes");
        assert_eq!(
            [&alices, &bobs, &carols].map(|p| p.exists()),
            [false, true, true]
        );
        let _ = fs::remove_dir_all(home);
    }

    #[tokio::test]
    async fn a_tree_is_of_its_owners_commit_alone() {
        let home = dir("tree");
        let from = home.join("from");
        fs::create_dir(&from).expect("a directory");
        git(&from, &["init", "-q", "-b", "main"]);
        fs::write(from.join("a-file"), "what it says").expect("a file");
        git(&from, &["add", "a-file"]);
        git(&from, &["commit", "-q", "-m", "one"]);
        let commit = git(&from, &["rev-parse", "HEAD"]);
        let repos = Repos::new(home.join("api")).expect("a home");
        let at = repos.at("alice", "kh");
        repos.there(&at).await.expect("a repository");
        git(&from, &["push", "-q", &at.to_string_lossy(), "main"]);
        let mut tar = repos
            .tree("alice", "kh", &commit)
            .await
            .expect("a look")
            .expect("its files");
        let mut bytes = Vec::new();
        io::Read::read_to_end(&mut tar.file, &mut bytes).expect("a tar");
        let has = |w: &[u8]| bytes.windows(w.len()).any(|b| b == w);
        assert!(has(b"a-file") && has(b"what it says"));
        let none = repos.tree("alice", "kh", &"0".repeat(40)).await;
        assert!(none.expect("a look").is_none());
        let bobs = repos.tree("bob", "kh", &commit).await;
        assert!(bobs.expect("a look").is_none());
        let _ = fs::remove_dir_all(home);
    }

    /// Whatever its attributes say of an archive: a job without its tests would pass.
    #[tokio::test]
    async fn a_tree_has_all_files_as_they_were_committed() {
        let home = dir("attributes");
        let from = home.join("from");
        fs::create_dir_all(from.join("sub")).expect("a directory");
        git(&from, &["init", "-q", "-b", "main"]);
        for (file, text) in [
            (".gitattributes", "left-out export-ignore\n"),
            ("left-out", "it is there"),
            ("sub/.gitattributes", "hash export-subst\n"),
            ("sub/hash", "$Format:%H$"),
        ] {
            fs::write(from.join(file), text).expect("a file");
        }
        git(&from, &["add", "."]);
        git(&from, &["commit", "-q", "-m", "one"]);
        let commit = git(&from, &["rev-parse", "HEAD"]);
        let repos = Repos::new(home.join("api")).expect("a home");
        let at = repos.at("alice", "kh");
        repos.there(&at).await.expect("a repository");
        git(&from, &["push", "-q", &at.to_string_lossy(), "main"]);
        let tree = repos.tree("alice", "kh", &commit).await.expect("a look");
        let mut tar = tree.expect("its files").file;
        let mut bytes = Vec::new();
        io::Read::read_to_end(&mut tar, &mut bytes).expect("a tar");
        let has = |w: &[u8]| bytes.windows(w.len()).any(|b| b == w);
        assert!(has(b"it is there"));
        assert!(has(b"$Format:%H$"));
        let _ = fs::remove_dir_all(home);
    }

    #[test]
    fn a_repository_in_use_stays() {
        let home = dir("in-use");
        let repos = Repos::new(home.clone()).expect("a home");
        let at = repos.at("alice", "kh");
        private(&at).expect("a directory");
        let here = [repos.using(at.clone()), repos.using(at.clone())];
        for one in here {
            repos.tidy(None, 0, SystemTime::now());
            assert!(at.exists());
            drop(one);
        }
        repos.tidy(None, 0, SystemTime::now());
        assert!(!at.exists());
        let _ = fs::remove_dir_all(home);
    }

    /// A push by git's own client, whose other end is `receive`.
    async fn pushed(repos: &Repos, owner: &str, from: &Path) -> io::Result<()> {
        let door = std::os::unix::net::UnixListener::bind(from.join("door"))?;
        let script = from.join("ssh");
        // Both ways over the socket, as mcp-botq's `door` does it.
        fs::write(
            &script,
            format!("exec python3 {}\n", from.join("relay").display()),
        )?;
        let relay = "import os, socket, sys, threading\n\
            s = socket.socket(socket.AF_UNIX)\n\
            s.connect(os.path.join(os.path.dirname(sys.argv[0]), 'door'))\n\
            def out():\n    \
                while b := s.recv(65536):\n        os.write(1, b)\n\
            t = threading.Thread(target=out)\n\
            t.start()\n\
            while b := os.read(0, 65536):\n    s.sendall(b)\n\
            s.shutdown(socket.SHUT_WR)\n\
            t.join()\n";
        fs::write(from.join("relay"), relay)?;
        let mut push = Command::new("git");
        push.arg("-C")
            .arg(from)
            .args(["push", "-q", "node:kh", "HEAD:refs/jobs/x"]);
        push.env("GIT_SSH_COMMAND", format!("sh {}", script.display()));
        push.env("GIT_SSH_VARIANT", "simple");
        let took = async {
            let s = tokio::task::spawn_blocking(move || door.accept()).await??.0;
            repos.receive(owner, "kh", &s).await
        };
        let (took, pushed) = tokio::join!(took, push.status());
        fs::remove_file(from.join("door"))?;
        assert!(took.is_err() || pushed?.success());
        took
    }

    #[tokio::test]
    async fn a_push_that_stands_still_ends_and_holds_nobody_but_its_owner() {
        let home = dir("stands");
        let from = home.join("from");
        fs::create_dir(&from).expect("a directory");
        git(&from, &["init", "-q", "-b", "main"]);
        // A large file isn't in git's memory as a whole.
        fs::write(from.join("large"), vec![0; 200 << 20]).expect("a file");
        git(&from, &["add", "large"]);
        git(&from, &["commit", "-q", "-m", "one"]);
        let mut repos = Repos::new(home.join("api")).expect("a home");
        repos.push = Duration::from_secs(5);
        let repos = &repos;
        let still = || async {
            // It has the other end open, and never says a word.
            let (ours, _theirs) = UnixStream::pair().expect("a pair");
            repos.receive("alice", "kh", &ours).await
        };
        let before = tokio::time::Instant::now();
        let alices = async { tokio::join!(still(), still(), still()) };
        let bobs = async {
            pushed(repos, "bob", &from).await.expect("a push");
            before.elapsed()
        };
        let ((a, b, c), bobs) = tokio::join!(alices, bobs);
        assert!(bobs < Duration::from_secs(5), "{bobs:?}");
        for e in [a, b, c] {
            let e = e.expect_err("it ended by itself").to_string();
            assert!(e.contains("a push may take"), "{e}");
        }
        let head = git(&from, &["rev-parse", "HEAD"]);
        let tree = repos.tree("bob", "kh", &head).await.expect("a look");
        let size = tree.expect("its files").file.metadata().expect("its size");
        assert!(size.len() > 200 << 20);
        let _ = fs::remove_dir_all(home);
    }
}
