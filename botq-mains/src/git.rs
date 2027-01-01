//! The repositories: a bare clone of each, which can be fetched again at any time.

use std::{
    collections::BTreeMap,
    fs, io,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
    sync::{Arc, Mutex},
};

/// The main branch as it was last fetched.
const FETCHED: &str = "refs/forge/main";
/// The timeout for a git command, in seconds.
const LONG: &str = "300";
/// The maximum size of a file that is read.
const FILE: u64 = 4 << 20;

/// The number of commits of main that are considered, starting with the newest.
const COMMITS: &str = "--max-count=10000";

pub struct Git {
    home: PathBuf,
    /// Prevents concurrent fetches of the same repository.
    fetches: Mutex<BTreeMap<String, Arc<Mutex<()>>>>,
}

/// Runs git without any user or system configuration.
fn git() -> Command {
    let mut c = Command::new("timeout");
    c.args(["--kill-after=10", LONG, "git"])
        .env_clear()
        .env("PATH", "/usr/local/bin:/usr/bin:/bin")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        // Otherwise a refs/replace/X could substitute another commit for X.
        .env("GIT_NO_REPLACE_OBJECTS", "1")
        .stdin(Stdio::null());
    c
}

fn failed(out: &Output) -> io::Error {
    let why = String::from_utf8_lossy(&out.stderr);
    let why = match out.status.code() {
        Some(124 | 137) => format!("timed out after {LONG} seconds"),
        _ => why.trim().to_string(),
    };
    io::Error::other(format!("git: {why}"))
}

fn said(c: &mut Command) -> io::Result<Vec<u8>> {
    let out = c.output()?;
    match out.status.success() {
        true => Ok(out.stdout),
        false => Err(failed(&out)),
    }
}

impl Git {
    pub fn new(home: &Path) -> io::Result<Git> {
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(home)?;
        Ok(Git {
            home: home.into(),
            fetches: Mutex::default(),
        })
    }

    /// The path of a clone, for pushing a commit to botq.
    pub fn at(&self, repo: &str) -> PathBuf {
        self.home.join(format!("{repo}.git"))
    }

    fn of(&self, repo: &str) -> Command {
        let mut c = git();
        c.arg("--git-dir").arg(self.at(repo));
        c
    }

    /// The lock for fetching this repository. A server that hangs doesn't block other repositories.
    fn mine(&self, repo: &str) -> Arc<Mutex<()>> {
        let mut all = self.fetches.lock().unwrap_or_else(|e| e.into_inner());
        all.entry(repo.into()).or_default().clone()
    }

    pub fn fetch(&self, repo: &str, url: &str) -> io::Result<()> {
        let mine = self.mine(repo);
        let _one = mine.lock().unwrap_or_else(|e| e.into_inner());
        let at = self.at(repo);
        if !at.join("HEAD").exists() {
            said(git().args(["init", "-q", "--bare", "--template="]).arg(&at))?;
        }
        let mut fetch = self.of(repo);
        fetch
            .args(["-c", "transfer.fsckObjects=true"])
            .args(["fetch", "-q", "--no-tags", "--no-write-fetch-head", url])
            .arg(format!("+refs/heads/main:{FETCHED}"));
        said(&mut fetch).map(drop)
    }

    /// The commits of main, newest first, in topological order. Dates can't be trusted, as authors can set them: an old
    /// commit could appear to be the newest.
    pub fn newest(&self, repo: &str) -> io::Result<Vec<String>> {
        let all = said(
            self.of(repo)
                .args(["rev-list", "--topo-order", COMMITS, FETCHED]),
        )?;
        let all = String::from_utf8(all).map_err(io::Error::other)?;
        Ok(all.lines().map(String::from).collect())
    }

    /// Whether anything under these paths differs between two commits. A `*` matches any part of a name. Changes to a
    /// README are ignored.
    pub fn differs(&self, repo: &str, a: &str, b: &str, paths: &[String]) -> io::Result<bool> {
        let mut diff = self.of(repo);
        diff.args([
            "diff",
            "--quiet",
            "--no-ext-diff",
            "--no-renames",
            a,
            b,
            "--",
        ])
        .args(paths.iter().map(|p| format!(":(glob){p}")))
        .arg(":(exclude,glob)**/README.md");
        let out = diff.output()?;
        match out.status.code() {
            Some(0) => Ok(false),
            Some(1) if out.stderr.is_empty() => Ok(true),
            _ => Err(failed(&out)),
        }
    }

    /// Whether any file on main contains one of these words.
    pub fn names(&self, repo: &str, words: &[String]) -> io::Result<bool> {
        // Git refuses an empty list, and an empty word would match every file.
        if words.is_empty() || words.iter().any(String::is_empty) {
            return Err(io::Error::other("no words to search for"));
        }
        let mut grep = self.of(repo);
        grep.args(["grep", "-qaF"]);
        for word in words {
            grep.args(["-e", word]);
        }
        let out = grep.args([FETCHED, "--"]).output()?;
        match out.status.code() {
            Some(0) => Ok(true),
            Some(1) if out.stderr.is_empty() => Ok(false),
            _ => Err(failed(&out)),
        }
    }

    /// Reads a file from a commit. Returns None if it doesn't exist.
    pub fn file(&self, repo: &str, commit: &str, path: &str) -> io::Result<Option<String>> {
        let there = said(self.of(repo).args(["ls-tree", commit, "--", path]))?;
        if there.is_empty() {
            return Ok(None);
        }
        let what = format!("{commit}:{path}");
        let size = said(self.of(repo).args(["cat-file", "-s", &what]))?;
        let size = String::from_utf8_lossy(&size).trim().parse::<u64>();
        if size.map_err(io::Error::other)? > FILE {
            let most = FILE >> 20;
            return Err(io::Error::other(format!("{path} is over {most} MiB")));
        }
        let text = said(self.of(repo).args(["cat-file", "blob", &what]))?;
        String::from_utf8(text).map(Some).map_err(io::Error::other)
    }
}

#[cfg(test)]
pub mod tests {
    use super::*;

    /// A repository on a server, with helpers to add commits.
    pub struct Forge(pub tempfile::TempDir);

    impl Forge {
        pub fn empty() -> Forge {
            let f = Forge(tempfile::tempdir().unwrap());
            f.git(&["init", "-q", "-b", "main"]);
            f
        }

        fn git(&self, args: &[&str]) -> String {
            let who = ["-c", "user.name=t", "-c", "user.email=t@t"];
            let out = said(git().arg("-C").arg(self.0.path()).args(who).args(args)).unwrap();
            String::from_utf8(out).unwrap().trim().into()
        }

        pub fn commit(&self, files: &[(&str, &str)]) -> String {
            for (name, text) in files {
                let at = self.0.path().join(name);
                fs::create_dir_all(at.parent().unwrap()).unwrap();
                fs::write(at, text).unwrap();
            }
            self.git(&["add", "-A"]);
            self.git(&["commit", "-q", "--allow-empty", "-m", "c"]);
            self.git(&["rev-parse", "HEAD"])
        }

        pub fn url(&self) -> String {
            self.0.path().display().to_string()
        }
    }

    #[test]
    fn commit_dates_are_ignored() {
        let (forge, home) = (Forge::empty(), tempfile::tempdir().unwrap());
        let at = |year: u32, args: &[&str]| {
            let mut c = git();
            for who in ["AUTHOR", "COMMITTER"] {
                c.env(format!("GIT_{who}_NAME"), "t")
                    .env(format!("GIT_{who}_EMAIL"), "t@t")
                    .env(format!("GIT_{who}_DATE"), format!("{year}-01-01T00:00:00Z"));
            }
            said(c.arg("-C").arg(forge.0.path()).args(args)).unwrap();
            forge.git(&["rev-parse", "HEAD"])
        };
        let commit = ["commit", "-q", "--allow-empty", "-m", "c"];
        let one = at(2029, &commit);
        at(2029, &["checkout", "-q", "-b", "side"]);
        at(2030, &commit);
        at(2029, &["checkout", "-q", "main"]);
        let two = at(2000, &commit);
        let three = at(2031, &["merge", "-q", "--no-ff", "-m", "m", "side"]);
        let git = Git::new(home.path()).unwrap();
        git.fetch("r", &forge.url()).unwrap();
        let all = git.newest("r").unwrap();
        let place = |c: &String| all.iter().position(|a| a == c).unwrap();
        assert!(place(&three) < place(&two) && place(&two) < place(&one));
    }

    #[test]
    fn finds_differences_between_commits() {
        let (forge, home) = (Forge::empty(), tempfile::tempdir().unwrap());
        let a = forge.commit(&[("deck/a.pin", "1"), ("deck/README.md", "r")]);
        let git = Git::new(home.path()).unwrap();
        git.fetch("r", &forge.url()).unwrap();
        assert_eq!(git.newest("r").unwrap(), [&a[..]]);
        let b = forge.commit(&[("deck/README.md", "more"), ("other", "x")]);
        let c = forge.commit(&[("deck/a.pin", "2")]);
        git.fetch("r", &forge.url()).unwrap();
        assert_eq!(git.newest("r").unwrap(), [&c[..], &b, &a]);
        let differs = |a, b, path: &str| git.differs("r", a, b, &[path.into()]).unwrap();
        assert!(!differs(&a, &b, "deck"));
        assert!(differs(&a, &c, "deck"));
        assert!(differs(&a, &c, "deck/*.pin"));
        assert!(!differs(&a, &c, "deck/*.lock"));
        assert_eq!(git.file("r", &a, "deck/a.pin").unwrap().unwrap(), "1");
        assert_eq!(git.file("r", &a, "other").unwrap(), None);
        let names = |word: &str| git.names("r", &["nowhere".into(), word.into()]);
        assert!(names("more").unwrap() && !names("nor here").unwrap());
        assert!(names("").is_err() && git.names("r", &[]).is_err());
        assert!(git.fetch("r", "/nowhere").is_err());
        assert!(git.differs("r", &a, "no-commit", &["deck".into()]).is_err());
        // While the fetch of another repository hangs.
        let hangs = git.mine("other");
        let _held = hangs.lock().unwrap();
        git.fetch("r", &forge.url()).unwrap();
    }
}
