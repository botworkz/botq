//! Pushes a commit from a git checkout to botq. git runs the calling program in place of ssh, as `PROGRAM door HOST
//! COMMAND`, with the address of botq in $BOTQ. The program must handle this by calling `door`.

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

/// The host name in the git remote URL. It is never resolved.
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
            false => Err(format!("{} is not in a git checkout", dir.display())),
        }
    }

    /// The default name of the repository in botq: the name of the checkout's directory.
    fn name(&self) -> String {
        let name = self.top.file_name().unwrap_or_default();
        name.to_string_lossy().into_owned()
    }

    /// Resolves `rev` to a full commit hash.
    fn commit(&self, rev: &str) -> Result<String, String> {
        let named = format!("{rev}^{{commit}}");
        let args = [
            "rev-parse",
            "--verify",
            "--quiet",
            "--end-of-options",
            &named,
        ];
        let found = said(&mut git(&self.top, &args))?;
        let commit = words(&found);
        match found.status.success() && commit.len() == 40 {
            true => Ok(commit),
            false => Err(format!("{} has no commit {rev}", self.top.display())),
        }
    }

    /// The number of files with uncommitted changes.
    fn unsaved(&self) -> usize {
        let status = said(&mut git(&self.top, &["status", "--porcelain"]));
        status.map_or(0, |o| String::from_utf8_lossy(&o.stdout).lines().count())
    }

    /// Pushes the commit that `rev` names, for jobs to use. The second value is a warning about uncommitted changes, if any.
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
        push(address, &self.top, &source)?;
        let without = match self.unsaved() {
            0 => None,
            n => Some(format!(
                "uncommitted changes in {n} file(s) are not included in commit {}",
                &source.commit[..12]
            )),
        };
        Ok((source, without))
    }
}

/// Pushes a full commit hash from a repository, which may be a bare one, for jobs to use. The program that calls this
/// must have the subcommand `door`, as above.
pub fn push(address: &Address, at: &Path, source: &Source) -> Result<(), String> {
    let me =
        std::env::current_exe().map_err(|e| format!("can't find the path of this program: {e}"))?;
    // git runs this command with a shell, so quote it.
    let me = me.display().to_string().replace('\'', r"'\''");
    let to = format!("{HOST}:{}", source.repo);
    let refs = format!("{0}:refs/jobs/{0}", source.commit);
    // Ignore the checkout's hooks and its settings for push options, tags, signatures and submodules. They are
    // meant for its own remotes.
    let mut push = git(
        at,
        &[
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "push.pushOption=",
            // The API's git has limited memory. Sending large files as deltas would require it to hold two
            // versions at once.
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
    Err(format!("git push failed: {}", why.join("; ")))
}

/// Takes the place of ssh: sends the command as the first line, then copies data in both directions.
pub fn door(address: &Address, host: &str, words: &str) -> io::Result<()> {
    if host != HOST || words.contains('\n') {
        return Err(io::Error::other("only for use by git push"));
    }
    let s = address.connect()?;
    // The maximum duration of a push, so that it can't hang forever.
    s.set_read_timeout(Some(Duration::from_secs(600)))?;
    let there = s.try_clone()?;
    let first = format!("{words}\n");
    // This thread is not joined: if stdin stays open, that must not delay a complete response.
    thread::spawn(move || {
        if (&there).write_all(first.as_bytes()).is_ok() {
            let _ = pour(io::stdin().lock(), &there);
        }
        let _ = there.shutdown(Shutdown::Write);
    });
    match pour(&s, io::stdout().lock()) {
        // git closes the pipe once it has everything it needs.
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
