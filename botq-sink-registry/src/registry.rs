//! Requests to the registry, following the OCI distribution specification.

use std::time::Duration;

use bytes::Bytes;
use reqwest::{
    header::{ACCEPT, CONTENT_LENGTH, CONTENT_TYPE, LOCATION},
    redirect::Policy,
    Body, Client, RequestBuilder, Response, StatusCode, Url,
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::{sync::mpsc, time::timeout};

use crate::{
    hex,
    source::{Source, STILL},
    why, Not,
};

/// The maximum time for a blob of this size: one hour, plus the time needed at 1 MiB/s. A stalled transfer ends sooner.
fn most(size: u64) -> Duration {
    Duration::from_secs(3600 + (size >> 20))
}

/// The maximum size of a repository's tag list, about 200,000 tags.
const TAGS: u64 = 8 << 20;

pub struct Registry {
    /// Also used for the store. It follows no redirects.
    pub client: Client,
    address: Url,
}

fn trouble(what: impl std::fmt::Display) -> Not {
    Not::Trouble(format!("the registry: {what}"))
}

/// The registry returns a manifest only if the request accepts its media type. `*/*` alone isn't enough.
const KINDS: &str = "application/vnd.oci.image.manifest.v1+json, \
    application/vnd.docker.distribution.manifest.v2+json, */*";

/// The data to send: `before`, then `size` bytes of the file, then `after`.
pub struct Parts<'a> {
    pub before: Vec<u8>,
    pub from: &'a mut Source,
    pub size: u64,
    pub after: Vec<u8>,
}

impl Registry {
    pub fn new(address: &str) -> Result<Registry, String> {
        let address = Url::parse(address).map_err(|e| format!("address: {e}"))?;
        // There is no overall timeout: each request sets its own.
        let client = Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .redirect(Policy::none())
            .no_proxy();
        Ok(Registry {
            client: client.build().map_err(|e| e.to_string())?,
            address,
        })
    }

    fn at(&self, path: &str) -> Result<Url, Not> {
        self.address.join(path).map_err(trouble)
    }

    async fn ask(&self, ask: RequestBuilder, most: Duration) -> Result<Response, Not> {
        ask.timeout(most).send().await.map_err(|e| trouble(why(e)))
    }

    async fn done(&self, ask: RequestBuilder, most: Duration) -> Result<Response, Not> {
        let r = self.ask(ask, most).await?;
        match r.status().is_success() {
            true => Ok(r),
            false => Err(trouble(format!("it answers {}", r.status().as_u16()))),
        }
    }

    /// Returns the URL at which an upload continues.
    fn on(&self, r: &Response) -> Result<Url, Not> {
        let at = r.headers().get(LOCATION).and_then(|v| v.to_str().ok());
        let at = self.at(at.ok_or_else(|| trouble("it doesn't say where to send"))?)?;
        match at.origin() == self.address.origin() {
            true => Ok(at),
            false => Err(trouble("it sends elsewhere")),
        }
    }

    async fn begin(&self, repo: &str) -> Result<Url, Not> {
        let at = self.at(&format!("/v2/{repo}/blobs/uploads/"))?;
        let ask = self.client.post(at).header(CONTENT_LENGTH, 0);
        self.on(&self.done(ask, STILL).await?)
    }

    async fn end(&self, mut at: Url, digest: &str, size: u64) -> Result<(), Not> {
        at.query_pairs_mut().append_pair("digest", digest);
        let ask = self.client.put(at).header(CONTENT_LENGTH, 0);
        // The registry may have to read the whole blob again.
        self.done(ask, most(size)).await.map(drop)
    }

    /// Streams one blob to the registry and returns its digest. The registry then has the blob, but no image refers to
    /// it yet. If the data is wrong, the upload is never completed.
    pub async fn blob(
        &self,
        repo: &str,
        parts: Parts<'_>,
        should: Option<&str>,
    ) -> Result<String, Not> {
        let Parts {
            before,
            from,
            size,
            after,
        } = parts;
        let long = before.len() as u64 + size + after.len() as u64;
        let at = self.begin(repo).await?;
        let (to, rest) = mpsc::channel::<Bytes>(4);
        let body = futures_util::stream::unfold(rest, |mut rest| async {
            let b = rest.recv().await?;
            Some((Ok::<_, std::io::Error>(b), rest))
        });
        let ask = self
            .client
            .patch(at)
            .header(CONTENT_LENGTH, long)
            .header(CONTENT_TYPE, "application/octet-stream")
            .body(Body::wrap_stream(body));
        let mut sum = Sha256::new();
        let feeds = async {
            // Take ownership, so that the body ends when this block does.
            let to = to;
            // Sending fails if the registry has closed the connection. Its response has more details.
            let mut give = async |b: Bytes| {
                sum.update(&b);
                let given = timeout(STILL, to.send(b)).await;
                Ok::<_, Not>(given.map_err(|_| trouble("it stays still"))?.is_ok())
            };
            if !give(before.into()).await? {
                return Ok(());
            }
            let mut left = size;
            while left > 0 {
                let b = from.next(left).await?;
                let b = b.ok_or_else(|| Not::Refused("its archive breaks off".into()))?;
                left -= b.len() as u64;
                if !give(b).await? {
                    return Ok(());
                }
            }
            give(after.into()).await.map(drop)
        };
        let (fed, sent) = tokio::join!(feeds, self.done(ask, most(long)));
        // The first error explains the second.
        fed?;
        let digest = format!("sha256:{}", hex(sum.finalize()));
        let at = self.on(&sent?)?;
        if should.is_some_and(|should| should != digest) {
            return Err(Not::Trouble(
                "botq's store gave another file than before".into(),
            ));
        }
        self.end(at, &digest, long).await?;
        Ok(digest)
    }

    /// Whether the registry has `blobs/DIGEST` or `manifests/DIGEST`.
    pub async fn has(&self, repo: &str, what: &str) -> Result<bool, Not> {
        let at = self.at(&format!("/v2/{repo}/{what}"))?;
        let ask = self.client.head(at).header(ACCEPT, KINDS);
        let r = self.ask(ask, STILL).await?;
        match r.status() {
            s if s.is_success() => Ok(true),
            StatusCode::NOT_FOUND => Ok(false),
            s => Err(trouble(format!("it answers {}", s.as_u16()))),
        }
    }

    /// Reads a small `blobs/DIGEST`, `manifests/DIGEST` or `manifests/TAG`. Returns `None` if it doesn't exist.
    pub async fn text(&self, repo: &str, what: &str, most: u64) -> Result<Option<Vec<u8>>, Not> {
        let at = self.at(&format!("/v2/{repo}/{what}"))?;
        let ask = self.client.get(at).header(ACCEPT, KINDS);
        let mut r = self.ask(ask, STILL).await?;
        match r.status() {
            s if s.is_success() => {}
            StatusCode::NOT_FOUND => return Ok(None),
            s => return Err(trouble(format!("it answers {}", s.as_u16()))),
        }
        let all = Registry::read(&mut r, most).await?;
        let all = all.ok_or_else(|| Not::Refused("what should be a manifest is too large".into()));
        all.map(Some)
    }

    /// Returns `None` if the body is larger than `most`.
    async fn read(r: &mut Response, most: u64) -> Result<Option<Vec<u8>>, Not> {
        let mut all = Vec::new();
        while let Some(b) = r.chunk().await.map_err(|e| trouble(why(e)))? {
            all.extend_from_slice(&b);
            if all.len() as u64 > most {
                return Ok(None);
            }
        }
        Ok(Some(all))
    }

    /// Sends a blob from memory.
    pub async fn small(&self, repo: &str, bytes: Vec<u8>) -> Result<String, Not> {
        let digest = format!("sha256:{}", hex(Sha256::digest(&bytes)));
        let mut at = self.begin(repo).await?;
        at.query_pairs_mut().append_pair("digest", &digest);
        let ask = self.client.put(at).body(bytes);
        self.done(ask, STILL).await?;
        Ok(digest)
    }

    pub async fn manifest(
        &self,
        repo: &str,
        tag: &str,
        kind: &str,
        bytes: Bytes,
    ) -> Result<String, Not> {
        let digest = format!("sha256:{}", hex(Sha256::digest(&bytes)));
        let at = self.at(&format!("/v2/{repo}/manifests/{tag}"))?;
        let ask = self.client.put(at).header(CONTENT_TYPE, kind).body(bytes);
        let r = self.ask(ask, STILL).await?;
        match r.status() {
            s if s.is_success() => Ok(digest),
            StatusCode::BAD_REQUEST | StatusCode::NOT_FOUND => Err(Not::Refused(
                "the registry doesn't take it as an image: a part of it is missing or wrong".into(),
            )),
            s => Err(trouble(format!("it answers {}", s.as_u16()))),
        }
    }

    pub async fn tags(&self, repo: &str) -> Result<Vec<String>, Not> {
        #[derive(Deserialize)]
        struct Tags {
            tags: Option<Vec<String>>,
        }
        let at = self.at(&format!("/v2/{repo}/tags/list"))?;
        let mut r = self.ask(self.client.get(at), STILL).await?;
        if r.status() == StatusCode::NOT_FOUND {
            return Ok(Vec::new());
        }
        if !r.status().is_success() {
            return Err(trouble(format!("it answers {}", r.status().as_u16())));
        }
        let bytes = Registry::read(&mut r, TAGS).await?;
        let bytes = bytes.ok_or_else(|| trouble(format!("{repo} has too many tags")))?;
        let tags: Tags = serde_json::from_slice(&bytes).map_err(trouble)?;
        Ok(tags.tags.unwrap_or_default())
    }
}
