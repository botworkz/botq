//! The API, by one connection for each request. So one that was started again is reached by the next.

use std::{
    fmt,
    io::{self, BufRead, BufReader, Read, Write},
    net::{Shutdown, SocketAddr, TcpStream},
    os::{fd::OwnedFd, unix::net::UnixStream},
    path::PathBuf,
    str::FromStr,
    thread,
    time::Duration,
};

use botq_contract::{
    door::{plain, request, Answer, Ask, Queue, ASK, TROUBLE},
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

pub struct Api {
    pub address: Address,
    /// How long botq may be without a sign of life.
    pub patience: Duration,
}

impl Api {
    pub fn ask(&self, ask: Ask) -> Result<Answer, Fault> {
        self.open(ask).map(|(answer, _)| answer)
    }

    /// One file of a job's into `to`, all of it or an error. Its size.
    pub fn fetch(&self, id: JobId, path: String, mut to: impl Write) -> Result<u64, Fetched> {
        let (answer, mut from) = self.open(Ask::Fetch { id, path }).map_err(Fetched::Asked)?;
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
    fn open(&self, ask: Ask) -> Result<(Answer, BufReader<UnixStream>), Fault> {
        let talked = self.talk(&request(ask));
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

    fn talk(&self, request: &str) -> io::Result<(Vec<u8>, BufReader<UnixStream>)> {
        let s = self.address.connect()?;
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
}
