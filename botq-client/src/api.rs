//! The API, by one connection for each request. So one that was started again is reached by the next.

use std::{
    fmt, fs,
    io::{self, BufRead, BufReader, Read, Write},
    net::{Shutdown, SocketAddr, TcpStream},
    os::{fd::OwnedFd, unix::net::UnixStream},
    path::PathBuf,
    str::FromStr,
    sync::{Condvar, Mutex, MutexGuard},
    thread,
    time::{Duration, Instant},
};

use botq_contract::{
    door::{plain, request, Answer, Ask, Queue, ASK, TROUBLE},
    protocol::JobInfo,
    JobId,
};

/// The most that an answer has. The largest is a log's part.
const ANSWER: u64 = 4 << 20;
/// Before a request is sent once more.
const PAUSE: Duration = Duration::from_secs(2);

/// Why there is no answer.
#[derive(Debug, PartialEq)]
pub enum Fault {
    /// botq said no.
    Refused(String),
    /// Nobody can say whether botq did it.
    Lost(String),
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Fault::Refused(m) => write!(f, "{}", plain(m)),
            Fault::Lost(m) => write!(f, "no answer from botq: {}", plain(m)),
        }
    }
}

/// Where the API is heard. The way there has no lock, so it is on this machine alone: a relay that has the certificate,
/// or the API's own socket.
#[derive(Clone, Debug, PartialEq)]
pub enum Address {
    Port(SocketAddr),
    Socket(PathBuf),
}

impl FromStr for Address {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s.parse::<SocketAddr>() {
            Ok(a) if a.ip().is_loopback() => Ok(Address::Port(a)),
            Err(_) if s.starts_with('/') => Ok(Address::Socket(s.into())),
            _ => Err("it is an address and a port on the loopback, or a socket's path".into()),
        }
    }
}

impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Address::Port(a) => a.fmt(f),
            Address::Socket(path) => path.display().fmt(f),
        }
    }
}

impl Address {
    /// Either is a stream of bytes with two ends, and that is all that is asked of it.
    pub fn connect(&self) -> io::Result<UnixStream> {
        match self {
            Address::Socket(path) => UnixStream::connect(path),
            Address::Port(a) => {
                let s = TcpStream::connect_timeout(a, Duration::from_secs(10))?;
                s.set_nodelay(true)?;
                Ok(OwnedFd::from(s).into())
            }
        }
    }
}

/// Why a file isn't here.
pub enum Fetched {
    Asked(Fault),
    /// It can't be written.
    Here(io::Error),
}

fn words(e: &io::Error) -> String {
    match e.kind() {
        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut => "it is silent".into(),
        _ => e.to_string(),
    }
}

/// A name that no other request has.
pub fn fresh() -> Result<String, String> {
    let mut b = [0; 12];
    let read = fs::File::open("/dev/urandom").and_then(|mut f| f.read_exact(&mut b));
    read.map_err(|e| format!("/dev/urandom: {e}"))?;
    Ok(b.iter().map(|x| format!("{x:02x}")).collect())
}

const STOPPED: &str = "it was stopped";

/// Ends a wait from another thread, one for each wait. The job goes on: only nobody waits for it any more.
#[derive(Default)]
pub struct Stop {
    held: Mutex<Held>,
    said: Condvar,
}

#[derive(Default)]
struct Held {
    stopped: bool,
    /// What the wait reads from just now.
    line: Option<UnixStream>,
}

impl Stop {
    fn held(&self) -> MutexGuard<'_, Held> {
        self.held.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// For good: a wait that begins later ends at once.
    pub fn stop(&self) {
        let mut held = self.held();
        held.stopped = true;
        if let Some(line) = held.line.take() {
            let _ = line.shutdown(Shutdown::Both);
        }
        self.said.notify_all();
    }

    pub fn is_stopped(&self) -> bool {
        self.held().stopped
    }

    fn hold(&self, line: &UnixStream) -> io::Result<()> {
        let mut held = self.held();
        if held.stopped {
            return Err(io::Error::other(STOPPED));
        }
        held.line = Some(line.try_clone()?);
        Ok(())
    }

    /// Else the connection would stay open for as long as this is kept.
    fn release(&self) {
        self.held().line = None;
    }

    fn pause(&self, time: Duration) {
        let _ = self
            .said
            .wait_timeout_while(self.held(), time, |held| !held.stopped);
    }
}

pub struct Api {
    pub address: Address,
    /// How long botq may be without a sign of life.
    pub patience: Duration,
}

impl Api {
    pub fn ask(&self, ask: Ask) -> Result<Answer, Fault> {
        self.open(ask, None).map(|(answer, _)| answer)
    }

    /// The job once it has ended, or nothing if `stop` came first. An API that is away is asked again every `pause`, until
    /// it has been away for `patience`.
    pub fn wait(
        &self,
        id: JobId,
        patience: Duration,
        pause: Duration,
        stop: &Stop,
    ) -> Result<Option<JobInfo>, Fault> {
        let ask = |ask| {
            let answer = self.open(ask, Some(stop)).map(|(answer, _)| answer);
            stop.release();
            answer
        };
        let mut lost: Option<Instant> = None;
        loop {
            let answer = ask(Ask::Wait { id });
            // The end that has come is told, also to who has just stopped.
            match answer {
                Ok(Answer::Job(j)) => return Ok(Some(j)),
                _ if stop.is_stopped() => return Ok(None),
                Ok(_) => return Err(Fault::Lost("something else than a job".into())),
                Err(Fault::Lost(m)) => {
                    if lost.get_or_insert_with(Instant::now).elapsed() >= patience {
                        return Err(Fault::Lost(m));
                    }
                    stop.pause(pause);
                    // One that answers in between has its whole patience again.
                    if ask(Ask::Status { id }).is_ok() {
                        lost = None;
                    }
                }
                Err(f) => return Err(f),
            }
        }
    }

    /// One file of a job's into `to`, all of it or an error. Its size.
    pub fn fetch(&self, id: JobId, path: String, mut to: impl Write) -> Result<u64, Fetched> {
        let (answer, mut from) = self
            .open(Ask::Fetch { id, path }, None)
            .map_err(Fetched::Asked)?;
        let Answer::File { size } = answer else {
            let odd = "something else than a file".to_string();
            return Err(Fetched::Asked(Fault::Lost(odd)));
        };
        let mut some = [0; 1 << 16];
        let mut left = size;
        while left > 0 {
            let most = left.min(some.len() as u64) as usize;
            let why = match from.read(&mut some[..most]) {
                Ok(0) => "it broke off".into(),
                Ok(n) => {
                    to.write_all(&some[..n]).map_err(Fetched::Here)?;
                    left -= n as u64;
                    continue;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => words(&e),
            };
            let why = format!("{why} after {} of {size} bytes", size - left);
            return Err(Fetched::Asked(Fault::Lost(why)));
        }
        to.flush().map_err(Fetched::Here)?;
        Ok(size)
    }

    /// The answer, and what comes after it.
    fn open(
        &self,
        ask: Ask,
        stop: Option<&Stop>,
    ) -> Result<(Answer, BufReader<UnixStream>), Fault> {
        let talked = self.talk(&request(ask), stop);
        let (line, from) = talked.map_err(|e| Fault::Lost(words(&e)))?;
        match serde_json::from_slice(&line) {
            Ok(Answer::Error { message }) if message.starts_with(TROUBLE) => {
                Err(Fault::Lost(message))
            }
            Ok(Answer::Error { message }) => Err(Fault::Refused(message)),
            Ok(a) => Ok((a, from)),
            Err(e) => Err(Fault::Lost(format!("one of no known form: {e}"))),
        }
    }

    /// The same request again is the same job, so a lost answer is asked for once more.
    pub fn queue(&self, q: Queue) -> Result<Answer, Fault> {
        match self.ask(Ask::Queue(q.clone())) {
            Err(Fault::Lost(_)) => {
                thread::sleep(PAUSE);
                self.ask(Ask::Queue(q))
            }
            said => said,
        }
    }

    fn talk(
        &self,
        request: &str,
        stop: Option<&Stop>,
    ) -> io::Result<(Vec<u8>, BufReader<UnixStream>)> {
        if stop.is_some_and(Stop::is_stopped) {
            return Err(io::Error::other(STOPPED));
        }
        let s = self.address.connect()?;
        if let Some(stop) = stop {
            stop.hold(&s)?;
        }
        s.set_read_timeout(Some(self.patience))?;
        s.set_write_timeout(Some(self.patience))?;
        // Who hangs up early may have said why: the failed write isn't the news.
        let sent = (&s).write_all(format!("{ASK}\n{request}").as_bytes());
        let _ = s.shutdown(Shutdown::Write);
        let mut from = BufReader::new(s);
        loop {
            let mut line = Vec::new();
            from.by_ref().take(ANSWER).read_until(b'\n', &mut line)?;
            match line.last() {
                // A wait's sign of life.
                Some(b'\n') if line.len() == 1 => {}
                Some(b'\n') => return Ok((line, from)),
                Some(_) => return Err(io::Error::other("it broke off")),
                None => {
                    sent?;
                    return Err(io::Error::other("it closed without one"));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{os::unix::net::UnixListener, sync::mpsc};

    use super::*;

    #[test]
    fn only_on_this_machine() {
        let a = |s: &str| s.parse::<Address>();
        assert!(matches!(a("127.0.0.1:7447"), Ok(Address::Port(_))));
        assert!(matches!(a("[::1]:7447"), Ok(Address::Port(_))));
        assert_eq!(a("/run/a.sock"), Ok(Address::Socket("/run/a.sock".into())));
        for bad in [
            "",
            "192.0.2.1:7447",
            "0.0.0.0:1",
            "localhost:7447",
            "127.0.0.1",
            "a.sock",
        ] {
            assert!(a(bad).is_err(), "{bad:?}");
        }
    }

    /// An API that takes a request and then says nothing. It tells of each connection that it has one, and when that was
    /// closed.
    fn silent() -> (tempfile::TempDir, Api, mpsc::Receiver<&'static str>) {
        let dir = tempfile::TempDir::new().expect("a directory");
        let path = dir.path().join("door");
        let listener = UnixListener::bind(&path).expect("a socket");
        let (tell, told) = mpsc::channel();
        thread::spawn(move || {
            for s in listener.incoming() {
                let mut s = s.expect("a connection");
                let _ = s.read_to_end(&mut Vec::new());
                let _ = tell.send("asked");
                // Its signs of life, until nobody is there to hear them.
                while s.write_all(b"\n").is_ok() {
                    thread::sleep(Duration::from_millis(5));
                }
                let _ = tell.send("closed");
            }
        });
        let address = Address::Socket(path);
        let patience = Duration::from_secs(60);
        (dir, Api { address, patience }, told)
    }

    const LONG: Duration = Duration::from_secs(600);
    const SOON: Duration = Duration::from_secs(10);

    #[test]
    fn a_wait_that_is_stopped_gives_its_connection_back() {
        let (_dir, api, told) = silent();
        let stop = Stop::default();
        thread::scope(|s| {
            let wait = s.spawn(|| api.wait(7, LONG, LONG, &stop));
            assert_eq!(told.recv_timeout(SOON), Ok("asked"));
            stop.stop();
            assert_eq!(wait.join().expect("it ends"), Ok(None));
        });
        assert_eq!(told.recv_timeout(SOON), Ok("closed"));
        // And it asks for nothing more.
        assert_eq!(api.wait(7, LONG, LONG, &stop), Ok(None));
        assert!(told.recv_timeout(Duration::from_millis(200)).is_err());
    }

    #[test]
    fn a_wait_for_an_api_that_is_away_can_be_stopped() {
        let dir = tempfile::TempDir::new().expect("a directory");
        let address = Address::Socket(dir.path().join("none"));
        let api = Api {
            address,
            patience: LONG,
        };
        let away = api.wait(7, Duration::ZERO, LONG, &Stop::default());
        assert!(matches!(away, Err(Fault::Lost(_))), "{away:?}");
        let stop = Stop::default();
        thread::scope(|s| {
            let wait = s.spawn(|| api.wait(7, LONG, LONG, &stop));
            thread::sleep(Duration::from_millis(100));
            assert!(!wait.is_finished());
            let since = Instant::now();
            stop.stop();
            assert_eq!(wait.join().expect("it ends"), Ok(None));
            assert!(since.elapsed() < SOON);
        });
    }

    #[test]
    fn an_address_is_read_as_it_is_written() {
        for a in ["127.0.0.1:7447", "[::1]:7447", "/run/a.sock"] {
            assert_eq!(a.parse::<Address>().expect(a).to_string(), a);
        }
    }
}
