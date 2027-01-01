//! The socket for programs that start an image: they can ask for the newest image that passed, and download its files.
//! It is read-only.
//!
//! Each connection handles one request: a line for the proxy in front of the socket, which is ignored here, then a line
//! of JSON. The answer is a line of JSON. For `{"r": "file"}`, the file follows, with the size given in that line.
//! Access control is the job of the proxy.

use std::{
    fs,
    io::{self, BufRead, BufReader, Read, Write},
    net::Shutdown,
    os::unix::net::{UnixListener, UnixStream},
    panic::{catch_unwind, AssertUnwindSafe},
    path::Path,
    sync::atomic::{AtomicUsize, Ordering::SeqCst},
    thread,
    time::{Duration, Instant},
};

use serde::Deserialize;
use serde_json::{json, Value};

use crate::{
    form::{is_name, is_path},
    git::Git,
    place::File,
    shop::Shop,
    Image,
};

/// The maximum length of a request.
const LINE: u64 = 4096;
/// The maximum number of concurrent connections. Further ones are rejected.
const AT_ONCE: usize = 16;
/// The timeout for a client that sends or reads nothing.
const STILL: Duration = Duration::from_secs(60);
/// The minimum average transfer rate, in bytes per second. Otherwise a slow client could block a connection for hours.
const SLOW: u64 = 1 << 20;

#[derive(Deserialize)]
struct Asked {
    v: u32,
    req: Ask,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum Ask {
    ImageFetch { image: Named, path: String },
    Latest { repo: String, target: String },
}

#[derive(Deserialize)]
struct Named {
    repo: String,
    target: String,
    commit: String,
}

/// A connection that must make progress.
struct Paced<'a> {
    c: &'a UnixStream,
    since: Instant,
    went: u64,
}

impl Paced<'_> {
    fn on(&mut self, n: usize) -> io::Result<usize> {
        self.went += n as u64;
        match self.since.elapsed() > STILL + Duration::from_secs(self.went / SLOW) {
            true => Err(io::ErrorKind::TimedOut.into()),
            false => Ok(n),
        }
    }
}

impl Read for Paced<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.c.read(buf)?;
        self.on(n)
    }
}

impl Write for Paced<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = self.c.write(buf)?;
        self.on(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub struct Look<'a> {
    pub git: &'a Git,
    pub shop: &'a Shop<'a>,
    /// The repositories whose images can be requested.
    pub repos: Vec<&'a str>,
}

enum Answer {
    Line(Value),
    File(File),
}

impl Look<'_> {
    /// Listens on a new socket and answers requests in an endless loop.
    pub fn serve(&self, at: &Path) -> io::Result<()> {
        match fs::remove_file(at) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        self.answer_at(&UnixListener::bind(at)?)
    }

    fn answer_at(&self, listener: &UnixListener) -> io::Result<()> {
        let now = AtomicUsize::new(0);
        thread::scope(|s| loop {
            let c = match listener.accept() {
                Ok((c, _)) => c,
                Err(e) => {
                    eprintln!("the socket: {e}");
                    thread::sleep(Duration::from_secs(1));
                    continue;
                }
            };
            if now.fetch_add(1, SeqCst) >= AT_ONCE {
                now.fetch_sub(1, SeqCst);
                continue;
            }
            let now = &now;
            s.spawn(move || {
                // Clients that disconnect early aren't worth a log entry.
                let _ = catch_unwind(AssertUnwindSafe(|| self.one(c)));
                now.fetch_sub(1, SeqCst);
            });
        })
    }

    fn one(&self, c: UnixStream) -> io::Result<()> {
        c.set_read_timeout(Some(STILL))?;
        c.set_write_timeout(Some(STILL))?;
        let since = Instant::now();
        let mut paced = Paced {
            c: &c,
            since,
            went: 0,
        };
        let mut from = BufReader::new(Read::by_ref(&mut paced).take(LINE));
        let (mut first, mut asked) = (String::new(), String::new());
        from.read_line(&mut first)?;
        from.read_line(&mut asked)?;
        let answer = match asked.ends_with('\n') {
            true => self.answer(&asked),
            false => Err("invalid request".into()),
        };
        // The time that it took to find the answer doesn't count against the client.
        paced.since = Instant::now();
        let to = &mut paced;
        match answer {
            Err(why) => writeln!(to, "{}", json!({"r": "error", "message": why}))?,
            Ok(Answer::Line(line)) => writeln!(to, "{line}")?,
            Ok(Answer::File(file)) => {
                writeln!(to, "{}", json!({"r": "file", "size": file.size}))?;
                io::copy(&mut file.from.take(file.size), to)?;
            }
        }
        // Read the connection to its end. Closing it with unread data resets it, and the client could lose the end of
        // the answer.
        c.shutdown(Shutdown::Write)?;
        io::copy(&mut paced.take(LINE), &mut io::sink()).map(drop)
    }

    fn answer(&self, asked: &str) -> Result<Answer, String> {
        let asked: Asked = serde_json::from_str(asked).map_err(|e| e.to_string())?;
        if asked.v != 1 {
            return Err(format!("version {} isn't supported", asked.v));
        }
        let known = |repo: &str, name: &str| match self.repos.contains(&repo) && is_name(name) {
            true => Ok(()),
            false => Err(format!("no image {repo:?} {name:?}")),
        };
        // Log the error, but don't show it to the client.
        let trouble = |e: io::Error| {
            eprintln!("the socket: {e}");
            "temporary error, see the log".to_string()
        };
        match asked.req {
            Ask::Latest { repo, target } => {
                known(&repo, &target)?;
                let commits = self.git.newest(&repo).map_err(trouble)?;
                let newest = self.shop.newest(&repo, &target, &commits);
                let newest = newest.map_err(trouble)?;
                let passed =
                    newest.map_or("none".into(), |(commit, sum)| format!("{commit} {sum}"));
                let main = commits.first().map_or("none", String::as_str);
                let text = format!("passed: {passed}\nmain: {main}\n");
                Ok(Answer::Line(json!({"r": "said", "text": text})))
            }
            Ask::ImageFetch { image, path } => {
                known(&image.repo, &image.target)?;
                let commit = image.commit;
                if commit.len() != 40 || !commit.bytes().all(|b| b.is_ascii_hexdigit()) {
                    return Err("a commit must have 40 digits".into());
                }
                if !is_path(&path) || path.contains('/') {
                    return Err(format!("invalid file name: {path:?}"));
                }
                let i = Image {
                    repo: image.repo,
                    name: image.target,
                    commit,
                };
                let file = self.shop.open(&i, &path).map_err(trouble)?;
                file.map(Answer::File).ok_or(format!("{i} has no {path}"))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{form::Is, git::tests::Forge, place::Dir, shop::tests::made};

    #[test]
    fn slow_client_is_disconnected() {
        let (us, _them) = UnixStream::pair().unwrap();
        let paced = |secs, went| Paced {
            c: &us,
            since: Instant::now() - Duration::from_secs(secs),
            went,
        };
        assert_eq!(paced(59, 0).write(b"x").unwrap(), 1);
        assert!(paced(61, 0).write(b"x").is_err());
        assert!(paced(100, 41 * SLOW).write(b"x").is_ok());
        assert!(paced(102, 41 * SLOW).write(b"x").is_err());
    }

    #[test]
    fn answers_requests() {
        let dir = tempfile::tempdir().unwrap();
        let forge = Forge::empty();
        let old = forge.commit(&[("a", "1")]);
        let head = forge.commit(&[("a", "2")]);
        let git = Git::new(&dir.path().join("git")).unwrap();
        git.fetch("r", &forge.url()).unwrap();
        let place = Dir::new(&dir.path().join("place")).unwrap();
        let shop = Shop(&place);
        let image = |commit: &str| Image {
            repo: "r".into(),
            name: "top".into(),
            commit: commit.into(),
        };
        made(&shop, &image(&old), 1, "pass");
        made(&shop, &image(&head), 2, "fail: no");
        let look = Look {
            git: &git,
            shop: &shop,
            repos: vec!["r"],
        };
        let ask = |req: Value| {
            let (us, them) = UnixStream::pair().unwrap();
            thread::scope(|s| {
                s.spawn(|| look.one(them));
                writeln!(&us, "for the front\n{}", json!({"v": 1, "req": req})).unwrap();
                us.shutdown(Shutdown::Write).unwrap();
                let mut said = Vec::new();
                (&us).read_to_end(&mut said).unwrap();
                // A disk isn't valid UTF-8.
                String::from_utf8_lossy(&said).into_owned()
            })
        };
        let latest = json!({"op": "latest", "repo": "r", "target": "top"});
        let said: Value = serde_json::from_str(&ask(latest)).unwrap();
        let sum = shop
            .newest("r", "top", std::slice::from_ref(&old))
            .unwrap()
            .unwrap()
            .1;
        assert_eq!(said["text"], format!("passed: {old} {sum}\nmain: {head}\n"));
        let fetch = |repo: &str, commit: &str, path: &str| {
            let image = json!({"repo": repo, "target": "top", "commit": commit});
            ask(json!({"op": "image_fetch", "image": image, "path": path}))
        };
        assert_eq!(
            fetch("r", &old, "result"),
            "{\"r\":\"file\",\"size\":5}\npass\n"
        );
        assert!(fetch("r", &old, "deck.img").starts_with(r#"{"r":"file","#));
        // An image that is still being built already has its file there, and a failed one has a record.
        let next = forge.commit(&[("a", "3")]);
        shop.begin(&image(&next), 3).unwrap();
        let bytes = crate::disk::tests::disk("x");
        let put = shop.file(&image(&next), Is::Disk, "deck.img", || Ok(&bytes[..]));
        put.unwrap().unwrap();
        for no in [
            fetch("r", &next, "deck.img"),
            fetch("r", &next, "SHA256SUMS"),
            fetch("r", &head, "deck.img"),
            fetch("r", &head, "made.json"),
            fetch("r", &old, "nothing"),
            fetch("r", &old, "../result"),
            fetch("r", "../../x", "result"),
            fetch("other", &old, "result"),
        ] {
            assert!(no.contains(r#""r":"error""#), "{no}");
        }
    }

    #[test]
    fn limits_connections_and_request_size() {
        let dir = tempfile::tempdir().unwrap();
        let git = Git::new(&dir.path().join("git")).unwrap();
        let place = Dir::new(&dir.path().join("place")).unwrap();
        let shop = Shop(&place);
        let look = Look {
            git: &git,
            shop: &shop,
            repos: vec!["r"],
        };
        // This repository was never fetched. The client doesn't see git's error.
        let (us, them) = UnixStream::pair().unwrap();
        let ask = json!({"v": 1, "req": {"op": "latest", "repo": "r", "target": "top"}});
        writeln!(&us, "x\n{ask}").unwrap();
        us.shutdown(Shutdown::Write).unwrap();
        look.one(them).unwrap();
        let mut said = String::new();
        (&us).read_to_string(&mut said).unwrap();
        assert!(said.contains("temporary error, see the log"), "{said}");

        // A line that is too long is rejected.
        let (us, them) = UnixStream::pair().unwrap();
        let long = format!("x\n{}{ask}\n", " ".repeat(LINE as usize));
        thread::scope(|s| {
            s.spawn(|| look.one(them));
            (&us).write_all(long.as_bytes()).unwrap();
            us.shutdown(Shutdown::Write).unwrap();
            let mut said = String::new();
            (&us).read_to_string(&mut said).unwrap();
            assert!(said.contains("invalid request"), "{said}");
        });
    }
}
