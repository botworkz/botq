//! A commit of a checkout, pushed to botq by git. Its way there is the program that pushes, called again in ssh's place:
//! as `PROGRAM door HOST WORDS`, with the address in $BOTQ. It has to answer that by `door`.

use std::{
    io::{self, Read, Write},
    net::Shutdown,
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
    thread,
    time::Duration,
};

use botq_contract::{
    door::{plain, PUSH},
    protocol::Source,
};

use crate::api::Address;

/// What git calls the other end. Nothing looks it up.
const HOST: &str = "botq";

fn git(at: &Path, args: &[&str]) -> Command {
    let mut c = Command::new("git");
    c.arg("-C").arg(at).args(args).stdin(Stdio::null());
    c
}

fn said(c: &mut Command) -> Result<Output, String> {
    c.output().map_err(|e| format!("git: {e}"))
}

fn words(o: &Output) -> String {
    String::from_utf8_lossy(&o.stdout).trim().to_string()
}

pub struct Checkout {
    top: PathBuf,
}

impl Checkout {
    pub fn of(dir: &Path) -> Result<Self, String> {
        let top = said(&mut git(dir, &["rev-parse", "--show-toplevel"]))?;
        match top.status.success() {
            true => Ok(Checkout {
                top: words(&top).into(),
            }),
            false => Err(format!("{} is in no checkout of git's", dir.display())),
        }
    }

    /// What botq calls the repository, if nobody says: as the directory is called.
    fn name(&self) -> String {
        let name = self.top.file_name().unwrap_or_default();
        name.to_string_lossy().into_owned()
    }

    /// The commit that `rev` names, in full.
    fn commit(&self, rev: &str) -> Result<String, String> {
        let rev = format!("{rev}^{{commit}}");
        let args = ["rev-parse", "--verify", "--quiet", "--end-of-options", &rev];
        let found = said(&mut git(&self.top, &args))?;
        let commit = words(&found);
        match found.status.success() && commit.len() == 40 {
            true => Ok(commit),
            false => Err(format!("{} has no {rev}", self.top.display())),
        }
    }

    /// How many files differ from the last commit, so that a job doesn't have them as they are here.
    fn unsaved(&self) -> usize {
        let status = said(&mut git(&self.top, &["status", "--porcelain"]));
        status.map_or(0, |o| String::from_utf8_lossy(&o.stdout).lines().count())
    }

    /// Pushes what `rev` names, for a job to have its files. What the job won't have is said in the second.
    pub fn send(
        &self,
        address: &Address,
        rev: &str,
        repo: Option<String>,
    ) -> Result<(Source, Option<String>), String> {
        let source = Source {
            commit: self.commit(rev)?,
            repo: repo.unwrap_or_else(|| self.name()),
        };
        self.push(address, &source)?;
        let without = match self.unsaved() {
            0 => None,
            n => Some(format!(
                "{n} files here aren't as in the last commit, and the job has them as in {}",
                &source.commit[..12]
            )),
        };
        Ok((source, without))
    }

    fn push(&self, address: &Address, source: &Source) -> Result<(), String> {
        let me = std::env::current_exe().map_err(|e| format!("this program's own path: {e}"))?;
        // git gives it to a shell.
        let me = me.display().to_string().replace('\'', r"'\''");
        let to = format!("{HOST}:{}", source.repo);
        let refs = format!("{0}:refs/jobs/{0}", source.commit);
        // Nothing of the checkout's own settings: its hooks, tags, signatures and submodules are for its own remotes.
        let mut push = git(
            &self.top,
            &[
                "-c",
                "core.hooksPath=/dev/null",
                "-c",
                "push.pushOption=",
                // The API's git has little memory, and a large file as a delta to another would take all of both.
                "-c",
                "core.bigFileThreshold=8m",
                "push",
                "--quiet",
                "--no-signed",
                "--no-follow-tags",
                "--no-recurse-submodules",
                &format!("--receive-pack={PUSH}"),
                &to,
                &refs,
            ],
        );
        push.env("GIT_SSH_COMMAND", format!("'{me}' door"))
            .env("GIT_SSH_VARIANT", "simple")
            .env("BOTQ", address.to_string());
        let pushed = said(&mut push)?;
        if pushed.status.success() {
            return Ok(());
        }
        let why = String::from_utf8_lossy(&pushed.stderr);
        let why: Vec<_> = why.lines().take(8).map(plain).collect();
        Err(format!("the push failed: {}", why.join("; ")))
    }
}

/// What ssh would do for git: its words are the first line, then bytes both ways.
pub fn door(address: &Address, host: &str, words: &str) -> io::Result<()> {
    if host != HOST || words.contains('\n') {
        return Err(io::Error::other("this is for git, as `botq` calls it"));
    }
    let s = address.connect()?;
    // As long as a push may take: one that nobody answers doesn't wait for ever.
    s.set_read_timeout(Some(Duration::from_secs(600)))?;
    let there = s.try_clone()?;
    let first = format!("{words}\n");
    // Not waited for: a stdin that stays open doesn't hold up an answer that is whole.
    thread::spawn(move || {
        if (&there).write_all(first.as_bytes()).is_ok() {
            let _ = pour(io::stdin().lock(), &there);
        }
        let _ = there.shutdown(Shutdown::Write);
    });
    match pour(&s, io::stdout().lock()) {
        // git hangs up when it has what it needs.
        Err(e) if e.kind() == io::ErrorKind::BrokenPipe => Ok(()),
        done => done,
    }
}

fn pour(mut from: impl Read, mut to: impl Write) -> io::Result<()> {
    let mut some = [0; 1 << 16];
    loop {
        match from.read(&mut some) {
            Ok(0) => return Ok(()),
            Ok(n) => {
                to.write_all(&some[..n])?;
                to.flush()?;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
}
