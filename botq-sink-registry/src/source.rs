//! Reads a file from botq's store, once, from start to end.

use std::time::Duration;

use bytes::{Bytes, BytesMut};
use reqwest::{
    header::{CONTENT_RANGE, RANGE},
    Client, RequestBuilder, Response, StatusCode, Url,
};
use sha2::{Digest, Sha256};
use tokio::time::timeout;

use crate::{archive::Place, hex, why, Not};

/// The maximum time without any data from the store or the registry.
pub const STILL: Duration = Duration::from_secs(120);

pub struct Source {
    from: Response,
    sum: Sha256,
    had: u64,
    /// Data that has been received but not read yet.
    held: Bytes,
    size: u64,
}

impl Source {
    /// Opens a whole file. Only URLs in botq's store are allowed, because this service may have access to addresses
    /// that the caller can't reach.
    pub async fn open(client: &Client, store: &Url, url: &str, size: u64) -> Result<Source, Not> {
        Source::ask(client.get(address(store, url)?), StatusCode::OK, size).await
    }

    /// Opens a part of a file.
    pub async fn part(
        client: &Client,
        store: &Url,
        url: &str,
        place: Place,
    ) -> Result<Source, Not> {
        let ask = client.get(address(store, url)?);
        // A range can't be empty. For an empty part, request the first byte and don't read it.
        let last = place.at + place.size.max(1) - 1;
        let ask = ask.header(RANGE, format!("bytes={}-{last}", place.at));
        let it = Source::ask(ask, StatusCode::PARTIAL_CONTENT, place.size).await?;
        let is = it.from.headers().get(CONTENT_RANGE);
        let is = is.and_then(|v| v.to_str().ok()).unwrap_or_default();
        match is.starts_with(&format!("bytes {}-{last}/", place.at)) {
            true => Ok(it),
            false => Err(trouble("it gives another part than was asked for")),
        }
    }

    async fn ask(ask: RequestBuilder, right: StatusCode, size: u64) -> Result<Source, Not> {
        let from = timeout(STILL, ask.send()).await;
        let from = from.map_err(|_| trouble("no answer"))?;
        let from = from.map_err(|e| trouble(why(e)))?;
        match from.status() {
            code if code == right => {}
            StatusCode::NOT_FOUND => {
                return Err(Not::Refused("it is gone from botq's store".into()))
            }
            code => return Err(trouble(format!("it answers {}", code.as_u16()))),
        }
        Ok(Source {
            from,
            sum: Sha256::new(),
            had: 0,
            held: Bytes::new(),
            size,
        })
    }

    /// Returns the next bytes, `most` at the most. Returns `None` at the end, after checking the total size.
    pub async fn next(&mut self, most: u64) -> Result<Option<Bytes>, Not> {
        while self.held.is_empty() {
            let more = timeout(STILL, self.from.chunk()).await;
            let more = more.map_err(|_| trouble("it stays still"))?;
            let Some(more) = more.map_err(|e| trouble(why(e)))? else {
                return match self.had == self.size {
                    true => Ok(None),
                    false => Err(trouble("it broke off")),
                };
            };
            self.had += more.len() as u64;
            if self.had > self.size {
                return Err(Not::Refused("it is longer than was said".into()));
            }
            self.sum.update(&more);
            self.held = more;
        }
        let n = usize::try_from(most).unwrap_or(usize::MAX);
        Ok(Some(self.held.split_to(n.min(self.held.len()))))
    }

    /// Reads `n` bytes, or fewer at the end of the file.
    pub async fn some(&mut self, n: usize) -> Result<Bytes, Not> {
        let mut all = BytesMut::new();
        while all.len() < n {
            match self.next((n - all.len()) as u64).await? {
                Some(b) => all.extend_from_slice(&b),
                None => break,
            }
        }
        Ok(all.freeze())
    }

    /// Skips `n` bytes.
    pub async fn pass(&mut self, mut n: u64) -> Result<(), Not> {
        while n > 0 {
            match self.next(n).await? {
                Some(b) => n -= b.len() as u64,
                None => return Err(Not::Refused("its archive breaks off".into())),
            }
        }
        Ok(())
    }

    /// Returns the checksum of the next `n` bytes.
    pub async fn summed(&mut self, mut n: u64) -> Result<String, Not> {
        let mut sum = Sha256::new();
        while n > 0 {
            let b = self.next(n).await?;
            let b = b.ok_or_else(|| Not::Refused("its archive breaks off".into()))?;
            n -= b.len() as u64;
            sum.update(&b);
        }
        Ok(hex(sum.finalize()))
    }

    /// Reads to the end and verifies the checksum of the whole file.
    pub async fn right(mut self, sum: &str) -> Result<(), Not> {
        while self.next(u64::MAX).await?.is_some() {}
        match hex(self.sum.finalize()) == sum {
            true => Ok(()),
            false => Err(Not::Refused("its sum isn't what was said".into())),
        }
    }
}

fn address(store: &Url, url: &str) -> Result<Url, Not> {
    let url = Url::parse(url).ok();
    let plain = |u: &Url| u.username().is_empty() && u.password().is_none();
    let url = url.filter(|u| u.origin() == store.origin() && plain(u));
    url.ok_or_else(|| Not::Refused("that is no address in botq's store".into()))
}

fn trouble(what: impl std::fmt::Display) -> Not {
    Not::Trouble(format!("botq's store: {what}"))
}
