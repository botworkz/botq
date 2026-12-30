//! A socket for each client. Who may reach which is up to what is before them, such as a proxy that
//! looks at certificates. The first line says what is wanted, one request, or git's push.

use std::{
    fs, io, net::Shutdown, os::unix::fs::PermissionsExt, path::Path, sync::Arc, time::Duration,
};

use botq_contract::{
    door::{plain, read, refusal, wanted, Answer, Ask, Wanted, PUSH},
    protocol::QUEUE_LINE,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    time::timeout,
};

use crate::{calls::Caller, cluster::Cluster, life::Api, results::Results};

/// How long a client may take for its first line, for its request, and to end once it is answered.
const SOON: Duration = Duration::from_secs(10);

/// The most that a first line has.
const FIRST: usize = 200;

/// Listens for each of the configuration's names, and goes on until one of them fails.
pub async fn serve<R: Results + 'static, C: Cluster>(
    api: Arc<Api<R, C>>,
    sockets: &Path,
) -> io::Result<std::convert::Infallible> {
    let mut all = tokio::task::JoinSet::new();
    let clients = api.config.clients.iter().cloned().map(Caller::Client);
    let lookers = api.config.lookers.iter().cloned().map(Caller::Looker);
    for who in clients.chain(lookers) {
        let name = who.name();
        let path = sockets.join(format!("{name}.sock"));
        // One of a process before this one.
        match fs::remove_file(&path) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        let listener = UnixListener::bind(&path)?;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
        all.spawn(listen(api.clone(), who, listener));
    }
    match all.join_next().await {
        Some(Ok(e)) => Err(e),
        _ => Err(io::Error::other("a door stopped")),
    }
}

async fn listen<R: Results + 'static, C: Cluster>(
    api: Arc<Api<R, C>>,
    who: Caller,
    listener: UnixListener,
) -> io::Error {
    loop {
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(e) => return e,
        };
        let (api, who) = (api.clone(), who.clone());
        tokio::spawn(async move {
            if let Err(e) = connection(&api, &who, stream).await {
                eprintln!("{}: {}", who.name(), plain(&e.to_string()));
            }
        });
    }
}

async fn connection<R: Results + 'static, C: Cluster>(
    api: &Arc<Api<R, C>>,
    who: &Caller,
    mut s: UnixStream,
) -> io::Result<()> {
    let line = timeout(SOON, first_line(&mut s)).await??;
    // Check for permission to push before starting git.
    let to = wanted(&line, &api.config.repos).and_then(|w| match w {
        Wanted::Ask => Ok(None),
        Wanted::Push(repo) => Ok(Some((who.owner()?, repo))),
    });
    let s = match to {
        Ok(None) => {
            asked(api, who, &mut s).await?;
            s
        }
        Ok(Some((owner, repo))) => {
            let std = s.into_std()?;
            // git reads and writes it itself, and waits as it is used to.
            std.set_nonblocking(false)?;
            let took = api.repos.receive(owner, &repo, &std).await;
            std.set_nonblocking(true)?;
            let mut s = UnixStream::from_std(std)?;
            if let Err(e) = took {
                s.write_all(refusal(&e.to_string()).as_bytes()).await?;
            }
            s
        }
        Err(m) if line.starts_with(PUSH) => {
            s.write_all(refusal(&m).as_bytes()).await?;
            s
        }
        Err(m) => return Err(io::Error::other(m)),
    };
    timeout(SOON, goodbye(s)).await?
}

/// A byte at a time, as what follows it may be for git.
async fn first_line(s: &mut UnixStream) -> io::Result<String> {
    let mut line = Vec::new();
    loop {
        match s.read_u8().await? {
            b'\n' => return String::from_utf8(line).map_err(io::Error::other),
            _ if line.len() == FIRST => return Err(io::Error::other("the first line is too long")),
            b => line.push(b),
        }
    }
}

/// Ends a connection so that the client gets all of the answer: one that is closed with something
/// unread in it is reset, and what was still on its way is lost.
async fn goodbye(s: UnixStream) -> io::Result<()> {
    let s = s.into_std()?;
    s.shutdown(Shutdown::Write)?;
    let mut s = UnixStream::from_std(s)?;
    tokio::io::copy(&mut s, &mut tokio::io::sink()).await?;
    Ok(())
}

fn line(a: &Answer) -> io::Result<Vec<u8>> {
    let mut s = serde_json::to_vec(a)?;
    s.push(b'\n');
    Ok(s)
}

async fn asked<R: Results + 'static, C: Cluster>(
    api: &Arc<Api<R, C>>,
    who: &Caller,
    s: &mut UnixStream,
) -> io::Result<()> {
    let (from, mut to) = s.split();
    let mut from = BufReader::new(from);
    let mut request = Vec::new();
    let most = QUEUE_LINE as u64 + 1;
    timeout(SOON, (&mut from).take(most).read_until(b'\n', &mut request)).await??;
    let refused = |message| Answer::Error { message };
    let asked = match read(&mut &request[..]) {
        Ok(asked) => asked,
        Err(message) => {
            to.write_all(&line(&refused(message))?).await?;
            return to.flush().await;
        }
    };
    let answer = match asked.req {
        Ask::Fetch { id, path } => {
            let file = match who.owner() {
                Ok(owner) => api.file(owner, id, &path).await,
                Err(message) => Err(message),
            };
            match file {
                Err(message) => refused(message),
                Ok(file) => {
                    let size = file.size;
                    to.write_all(&line(&Answer::File { size })?).await?;
                    tokio::io::copy(&mut file.bytes.take(size), &mut to).await?;
                    return to.flush().await;
                }
            }
        }
        ask => api.answer(who, ask, &mut to).await,
    };
    to.write_all(&line(&answer.to_version(asked.v))?).await?;
    to.flush().await
}
