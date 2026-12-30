//! The store, asked over S3. Each call is signed in its URL, for a few minutes: so no error may show a
//! URL. It is meant to be on the cluster's own network: by http, as there is no TLS in this client.

use std::{
    io,
    pin::{pin, Pin},
    time::Duration,
};

use botq_contract::{sink::OPEN_SECS, store, Record};
use bytes::{Bytes, BytesMut};
use futures_util::{StreamExt, TryStreamExt};
use reqwest::{header::CONTENT_LENGTH, Body, Client, RequestBuilder, Response, StatusCode};
use rusty_s3::{actions::ListObjectsV2, Bucket, Credentials, S3Action, UrlStyle};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    sync::mpsc,
    time::timeout,
};
use tokio_util::io::StreamReader;

use crate::results::{File, JobId, Results};

/// How long a URL's signature holds. The store looks at it when a call begins.
const SIGNED: Duration = Duration::from_secs(300);
/// The longest that the store may stay still, in any call.
const STILL: Duration = Duration::from_secs(60);
const CHUNK: usize = 256 * 1024;
/// How many small calls go at once.
const AT_ONCE: usize = 8;
/// The longest answer that is held in memory: a list's page, or a record.
const TEXT: usize = 16 * 1024 * 1024;

pub struct S3 {
    results: Bucket,
    key: Credentials,
    client: Client,
    /// Its answer comes after all of a file has gone, however long that is: `put` has a clock.
    putting: Client,
}

struct Listed {
    files: Vec<(String, u64)>,
    under: Vec<String>,
}

impl S3 {
    /// `key` is `ID SECRET`.
    pub fn new(address: &str, region: &str, key: &str) -> Result<Self, String> {
        let (id, secret) = key
            .trim()
            .split_once(' ')
            .ok_or("the store's key isn't `ID SECRET`")?;
        let url: reqwest::Url = address
            .parse()
            .map_err(|e| format!("the store's address: {e}"))?;
        let results = Bucket::new(url, UrlStyle::Path, store::RESULTS, region.to_owned())
            .map_err(|e| format!("the store's address: {e}"))?;
        // Straight there: no proxy that the environment names, and no redirect.
        let client = || {
            Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(10))
        };
        let built = |c: reqwest::ClientBuilder| c.build().map_err(|e| format!("a client: {e}"));
        Ok(Self {
            results,
            key: Credentials::new(id, secret),
            client: built(client().read_timeout(STILL))?,
            putting: built(client())?,
        })
    }

    fn bucket(&self, name: &str) -> io::Result<&Bucket> {
        if !store::is_path(name) {
            return Err(io::Error::other(format!(
                "{name:?} is no name in the store"
            )));
        }
        match name.split('/').next() {
            Some("jobs") => Ok(&self.results),
            _ => Err(io::Error::other(format!("{name:?} is in no bucket"))),
        }
    }

    /// All under a prefix; with `level`, only what is right under it.
    async fn listed(&self, prefix: &str, level: bool) -> io::Result<Listed> {
        let mut all = Listed {
            files: vec![],
            under: vec![],
        };
        let bucket = self.bucket(prefix.trim_end_matches('/'))?;
        let mut next = None;
        loop {
            let mut ask = bucket.list_objects_v2(Some(&self.key));
            ask.with_prefix(prefix);
            if level {
                ask.with_delimiter("/");
            }
            if let Some(token) = next.take() {
                ask.with_continuation_token(token);
            }
            let page = answer(self.client.get(ask.sign(SIGNED)), prefix).await?;
            let page = text(page, prefix).await?;
            let page = std::str::from_utf8(&page)
                .ok()
                .and_then(|p| ListObjectsV2::parse_response(p).ok())
                .ok_or_else(|| said(prefix, "its list can't be read"))?;
            all.files.extend(
                page.contents
                    .into_iter()
                    .map(|f| (f.key, f.size.unwrap_or(0))),
            );
            all.under
                .extend(page.common_prefixes.into_iter().map(|p| p.prefix));
            next = page.next_continuation_token;
            if next.is_none() {
                return Ok(all);
            }
        }
    }

    async fn delete(&self, name: &str) -> io::Result<()> {
        let url = self
            .bucket(name)?
            .delete_object(Some(&self.key), name)
            .sign(SIGNED);
        found(self.client.delete(url), name).await.map(|_| ())
    }

    /// A job's record, or None if there is none that can be read: one bad file isn't to keep the
    /// API from starting.
    async fn read(&self, id: JobId) -> io::Result<Option<Record>> {
        let name = store::record(id);
        let url = self.results.get_object(Some(&self.key), &name).sign(SIGNED);
        let Some(got) = found(self.client.get(url), &name).await? else {
            return Ok(None);
        };
        let got = text(got, &name).await?;
        match serde_json::from_slice::<Record>(&got) {
            Ok(r) if r.job.id == id => return Ok(Some(r)),
            Ok(r) => eprintln!("the store's {name} is job {}'s: left out", r.job.id),
            Err(e) => eprintln!("the store's {name} can't be read, and is left out: {e}"),
        }
        Ok(None)
    }
}

fn said(name: &str, what: impl std::fmt::Display) -> io::Error {
    io::Error::other(format!("the store, {name}: {what}"))
}

/// An error of the client's own, without the URL, which is signed.
fn failed(name: &str, e: reqwest::Error) -> io::Error {
    let e = e.without_url();
    let mut text = e.to_string();
    let mut why = std::error::Error::source(&e);
    while let Some(w) = why {
        text = format!("{text}: {w}");
        why = w.source();
    }
    said(name, text)
}

async fn text(mut r: Response, name: &str) -> io::Result<Bytes> {
    let mut all = BytesMut::new();
    while let Some(b) = r.chunk().await.map_err(|e| failed(name, e))? {
        if all.len() + b.len() > TEXT {
            return Err(said(name, "its answer is too long"));
        }
        all.extend_from_slice(&b);
    }
    Ok(all.freeze())
}

/// The answer to a call, or None if there is no such file.
async fn found(ask: RequestBuilder, name: &str) -> io::Result<Option<Response>> {
    let r = ask.send().await.map_err(|e| failed(name, e))?;
    if r.status().is_success() {
        return Ok(Some(r));
    }
    let code = r.status();
    let why = text(r, name).await.unwrap_or_default();
    let why = String::from_utf8_lossy(&why);
    let part = |tag: &str| {
        let (_, rest) = why.split_once(&format!("<{tag}>"))?;
        let (part, _) = rest.split_once("</")?;
        Some(part.chars().filter(|c| !c.is_control()).take(300).collect())
    };
    // A bucket that isn't there is another matter than a file.
    if code == StatusCode::NOT_FOUND && part("Code").is_some_and(|c: String| c == "NoSuchKey") {
        return Ok(None);
    }
    let why = part("Message").unwrap_or_default();
    // Garage's words, as of v2.6.0, and what others say, by HTTP's own code or by theirs. Of a store that says
    // it otherwise it is an error like any other.
    let said_so = part("Code").is_some_and(|c: String| {
        let known = [
            "QuotaExceeded",
            "XMinioStorageFull",
            "XMinioAdminBucketQuotaExceeded",
        ];
        known.contains(&c.as_str())
    });
    let garage = code == StatusCode::FORBIDDEN && why.contains("quota is reached");
    if garage || said_so || code == StatusCode::INSUFFICIENT_STORAGE {
        let why = format!("the store is full: {name} has no room there. {why}");
        return Err(io::Error::new(io::ErrorKind::StorageFull, why));
    }
    Err(said(name, format!("{} {why}", code.as_u16()).trim_end()))
}

async fn answer(ask: RequestBuilder, name: &str) -> io::Result<Response> {
    found(ask, name)
        .await?
        .ok_or_else(|| said(name, "it isn't there"))
}

/// Gives `bytes` to the call, chunk by chunk. Each waits until the next has come, so a file that is
/// longer or shorter than `size` is never whole in the store: its call is broken off.
async fn feed(
    to: mpsc::Sender<io::Result<Bytes>>,
    size: u64,
    bytes: impl AsyncRead + Send + Unpin,
) -> io::Result<()> {
    let mut bytes = pin!(bytes);
    let mut held = Bytes::new();
    let mut had = 0;
    let wrong = loop {
        let mut chunk = BytesMut::with_capacity(CHUNK);
        match bytes.read_buf(&mut chunk).await {
            Ok(0) if had == size => break None,
            Ok(0) => break Some(format!("it ended after {had} of its {size} bytes")),
            Ok(n) => had += n as u64,
            Err(e) => break Some(e.to_string()),
        }
        if had > size {
            break Some(format!("it is longer than its {size} bytes"));
        }
        let before = std::mem::replace(&mut held, chunk.freeze());
        if !before.is_empty() && !give(&to, Ok(before)).await? {
            return Ok(());
        }
    };
    match wrong {
        None if held.is_empty() => {}
        None => {
            give(&to, Ok(held)).await?;
        }
        Some(why) => {
            give(&to, Err(io::Error::other(why.clone()))).await?;
            return Err(io::Error::other(why));
        }
    }
    Ok(())
}

/// False if the call has ended: its answer says why.
async fn give(to: &mpsc::Sender<io::Result<Bytes>>, b: io::Result<Bytes>) -> io::Result<bool> {
    match timeout(STILL, to.send(b)).await {
        Ok(sent) => Ok(sent.is_ok()),
        Err(_) => Err(io::Error::other("the store takes no more")),
    }
}

impl Results for S3 {
    type Bytes = Pin<Box<dyn AsyncRead + Send>>;

    async fn put(
        &self,
        name: &str,
        size: u64,
        bytes: impl AsyncRead + Send + Unpin,
    ) -> io::Result<()> {
        let url = self
            .bucket(name)?
            .put_object(Some(&self.key), name)
            .sign(SIGNED);
        let (to, from) = mpsc::channel(1);
        let body = futures_util::stream::unfold(from, |mut from| async {
            from.recv().await.map(|b| (b, from))
        });
        let ask = self
            .putting
            .put(url)
            .header(CONTENT_LENGTH, size)
            .body(Body::wrap_stream(body));
        let mut ask = pin!(answer(ask, name));
        let mut feed = pin!(feed(to, size, bytes));
        tokio::select! {
            fed = &mut feed => fed.map_err(|e| said(name, e))?,
            // Before all had gone: a refusal, or something that isn't an answer to this.
            early = &mut ask => {
                early?;
                return Err(said(name, "it answered before it had the file"));
            }
        }
        timeout(STILL, ask)
            .await
            .map_err(|_| said(name, "no answer"))?
            .map(|_| ())
    }

    async fn end(&self, record: &Record) -> io::Result<()> {
        let text = serde_json::to_vec(record)?;
        let name = store::record(record.job.id);
        self.put(&name, text.len() as u64, &text[..]).await
    }

    async fn records(&self) -> io::Result<Vec<Record>> {
        let ids = self.listed("jobs/", true).await?.under;
        let mut reads = vec![];
        for p in ids {
            let id = p.strip_prefix("jobs/").and_then(|p| p.strip_suffix('/'));
            if let Some(id) = id.and_then(|id| id.parse().ok()) {
                reads.push(self.read(id));
            }
        }
        let mut all: Vec<Record> = futures_util::stream::iter(reads)
            .buffer_unordered(AT_ONCE)
            .try_filter_map(|r| async { Ok(r) })
            .try_collect()
            .await?;
        all.sort_by_key(|r| r.job.id);
        Ok(all)
    }

    async fn get(&self, name: &str) -> io::Result<Option<File<Self::Bytes>>> {
        let url = self
            .bucket(name)?
            .get_object(Some(&self.key), name)
            .sign(SIGNED);
        let Some(r) = found(self.client.get(url), name).await? else {
            return Ok(None);
        };
        let size = r
            .content_length()
            .ok_or_else(|| said(name, "it doesn't say how long it is"))?;
        let of = name.to_owned();
        let bytes = r.bytes_stream().map_err(move |e| failed(&of, e));
        Ok(Some(File {
            size,
            bytes: Box::pin(StreamReader::new(bytes)),
        }))
    }

    fn address(&self, name: &str) -> io::Result<String> {
        let get = self.bucket(name)?;
        let get = get.get_object(Some(&self.key), name);
        Ok(get.sign(Duration::from_secs(OPEN_SECS)).into())
    }

    async fn list(&self, prefix: &str) -> io::Result<Vec<(String, u64)>> {
        Ok(self.listed(prefix, false).await?.files)
    }

    async fn forget(&self, name: &str) -> io::Result<()> {
        self.delete(name).await
    }

    async fn remove(&self, id: JobId) -> io::Result<u64> {
        let files = self.listed(&store::job(id), false).await?.files;
        // The record first: if this stops halfway the job is gone, and the rest goes by its age.
        self.delete(&store::record(id)).await?;
        let mut deletes = vec![];
        for (name, _) in &files {
            deletes.push(self.delete(name));
        }
        futures_util::stream::iter(deletes)
            .buffer_unordered(AT_ONCE)
            .try_collect::<()>()
            .await?;
        Ok(files.iter().map(|(_, size)| size).sum())
    }
}

#[cfg(test)]
#[path = "s3_tests.rs"]
mod tests;
