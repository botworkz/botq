//! Stores the files in an S3 bucket. Requests use signed URLs that are valid for some minutes, so an error must never
//! show a URL. The store is in the cluster's own network and is accessed by HTTP. This client doesn't support TLS.

use std::{
    io::{self, Read},
    time::Duration,
};

use rusty_s3::{
    actions::{CompleteMultipartUploadResponse, CreateMultipartUpload, ListObjectsV2},
    Bucket, Credentials, S3Action, UrlStyle,
};
use ureq::{http::Response, Agent, Body};

use crate::{
    form::is_path,
    place::{File, Place},
};

/// How long a signed URL is valid. The store checks this when a request begins.
const SIGNED: Duration = Duration::from_secs(300);
const CONNECT: Duration = Duration::from_secs(10);
/// The timeout for sending one part, and for the answer.
const PART_TIME: Duration = Duration::from_secs(120);
/// The timeout for downloading a complete file.
const FILE_TIME: Duration = Duration::from_secs(6 * 3600);
/// Larger files are uploaded in parts of this size. Each part is kept in memory, because the size of the file isn't
/// known in advance.
const PART: usize = 16 << 20;
/// The maximum size of an answer that is kept in memory, such as a page of a list.
const TEXT: u64 = 16 << 20;

pub struct Store {
    bucket: Bucket,
    key: Credentials,
    agent: Agent,
    part: usize,
}

/// Connects directly: ignores proxy settings in the environment, and doesn't follow redirects.
fn agent(connect: Duration, part: Duration) -> Agent {
    Agent::config_builder()
        .proxy(None)
        .max_redirects(0)
        .http_status_as_error(false)
        .timeout_connect(Some(connect))
        .timeout_send_body(Some(part))
        .timeout_recv_response(Some(part))
        .timeout_recv_body(Some(FILE_TIME))
        .build()
        .into()
}

fn said(name: &str, what: impl std::fmt::Display) -> io::Error {
    io::Error::other(format!("the store, {name}: {what}"))
}

/// Converts an error, without its URL.
fn failed(name: &str, e: ureq::Error) -> io::Error {
    match e {
        ureq::Error::BadUri(_) => said(name, "invalid URL"),
        e => said(name, e),
    }
}

fn text(r: Response<Body>, name: &str) -> io::Result<String> {
    let mut text = String::new();
    let body = r.into_body().into_reader();
    let read = body.take(TEXT + 1).read_to_string(&mut text);
    read.map_err(|e| said(name, e))?;
    match text.len() as u64 > TEXT {
        true => Err(said(name, "the answer is too long")),
        false => Ok(text),
    }
}

/// Returns the answer, or None if the file doesn't exist.
fn found(r: Result<Response<Body>, ureq::Error>, name: &str) -> io::Result<Option<Response<Body>>> {
    let r = r.map_err(|e| failed(name, e))?;
    let status = r.status();
    if status.is_success() {
        return Ok(Some(r));
    }
    let why = text(r, name).unwrap_or_default();
    let part = |tag: &str| {
        let (_, rest) = why.split_once(&format!("<{tag}>"))?;
        let (part, _) = rest.split_once("</")?;
        let part: String = part.chars().filter(|c| !c.is_control()).take(300).collect();
        Some(part)
    };
    let code = part("Code").unwrap_or_default();
    // Any other 404, such as NoSuchBucket, isn't about the file.
    if status.as_u16() == 404 && code == "NoSuchKey" {
        return Ok(None);
    }
    // Garage returns the same code for a full bucket as for a missing permission. Only the message is different.
    let mut why = format!("{} {code}", status.as_u16());
    if let Some(message) = part("Message") {
        why = format!("{why}: {message}");
    }
    Err(said(name, why))
}

fn answer(r: Result<Response<Body>, ureq::Error>, name: &str) -> io::Result<Response<Body>> {
    found(r, name)?.ok_or_else(|| said(name, "not found"))
}

impl Store {
    /// `key` is `ID SECRET`.
    pub fn new(address: &str, region: &str, bucket: &str, key: &str) -> Result<Store, String> {
        let (id, secret) = key
            .trim()
            .split_once(' ')
            .ok_or("the store's key isn't `ID SECRET`")?;
        let url = address
            .parse()
            .map_err(|e| format!("the store's address: {e}"))?;
        let bucket = Bucket::new(url, UrlStyle::Path, bucket.to_owned(), region.to_owned())
            .map_err(|e| format!("the store's address: {e}"))?;
        Ok(Store {
            bucket,
            key: Credentials::new(id, secret),
            agent: agent(CONNECT, PART_TIME),
            part: PART,
        })
    }

    fn name<'a>(&self, name: &'a str) -> io::Result<&'a str> {
        match is_path(name) {
            true => Ok(name),
            false => Err(io::Error::other(format!("invalid file name: {name:?}"))),
        }
    }

    /// Reads the next part. The last one is shorter.
    fn fill(&self, part: &mut Vec<u8>, from: &mut dyn Read) -> io::Result<bool> {
        part.clear();
        from.take(self.part as u64).read_to_end(part)?;
        Ok(part.len() == self.part)
    }

    /// Uploads the parts of a large file, of which the first was already read, and completes the upload.
    fn parts(
        &self,
        name: &str,
        id: &str,
        mut part: Vec<u8>,
        from: &mut dyn Read,
    ) -> io::Result<()> {
        let key = Some(&self.key);
        let mut etags: Vec<String> = Vec::new();
        let mut more = true;
        while more || !part.is_empty() {
            let n = u16::try_from(etags.len() + 1).map_err(|_| said(name, "too many parts"))?;
            let url = self.bucket.upload_part(key, name, n, id).sign(SIGNED);
            let put = answer(self.agent.put(url.as_str()).send(&part[..]), name)?;
            let etag = put.headers().get("etag").and_then(|e| e.to_str().ok());
            etags.push(
                etag.ok_or_else(|| said(name, "no checksum for a part"))?
                    .into(),
            );
            if !more {
                break;
            }
            more = self.fill(&mut part, from)?;
        }
        let etags = etags.iter().map(String::as_str);
        let end = self.bucket.complete_multipart_upload(key, name, id, etags);
        let url = end.sign(SIGNED);
        let end = answer(self.agent.post(url.as_str()).send(end.body()), name)?;
        // The store can send status 200 first and still fail.
        let end = CompleteMultipartUploadResponse::parse(&text(end, name)?);
        end.map(drop)
            .map_err(|_| said(name, "the upload wasn't completed"))
    }
}

impl Place for Store {
    fn put(&self, name: &str, from: &mut dyn Read) -> io::Result<()> {
        let (name, key) = (self.name(name)?, Some(&self.key));
        let mut part = Vec::new();
        if !self.fill(&mut part, from)? {
            let url = self.bucket.put_object(key, name).sign(SIGNED);
            return answer(self.agent.put(url.as_str()).send(&part[..]), name).map(drop);
        }
        let url = self.bucket.create_multipart_upload(key, name).sign(SIGNED);
        let begun = answer(self.agent.post(url.as_str()).send_empty(), name)?;
        let begun = CreateMultipartUpload::parse_response(&text(begun, name)?)
            .map_err(|_| said(name, "invalid answer"))?;
        let id = begun.upload_id();
        let put = self.parts(name, id, part, from);
        if put.is_err() {
            // Otherwise the parts take up space until the store deletes them, if it is configured to do so.
            let url = self.bucket.abort_multipart_upload(key, name, id);
            let _ = self.agent.delete(url.sign(SIGNED).as_str()).call();
        }
        put
    }

    fn get(&self, name: &str) -> io::Result<Option<File>> {
        let name = self.name(name)?;
        let url = self.bucket.get_object(Some(&self.key), name).sign(SIGNED);
        let Some(got) = found(self.agent.get(url.as_str()).call(), name)? else {
            return Ok(None);
        };
        // The body doesn't give a size if the file is empty.
        let size = got.headers().get("content-length");
        let size = size.and_then(|s| s.to_str().ok()?.parse().ok());
        Ok(Some(File {
            size: size.ok_or_else(|| said(name, "the size of a file is missing"))?,
            from: Box::new(got.into_body().into_reader()),
        }))
    }

    fn list(&self, prefix: &str) -> io::Result<Vec<String>> {
        let mut all = Vec::new();
        let mut next = None;
        loop {
            let mut ask = self.bucket.list_objects_v2(Some(&self.key));
            ask.with_prefix(prefix);
            if let Some(token) = next.take() {
                ask.with_continuation_token(token);
            }
            let page = answer(self.agent.get(ask.sign(SIGNED).as_str()).call(), prefix)?;
            let page = ListObjectsV2::parse_response(&text(page, prefix)?)
                .map_err(|_| said(prefix, "invalid list"))?;
            all.extend(page.contents.into_iter().map(|f| f.key));
            next = page.next_continuation_token;
            if next.is_none() {
                all.sort();
                return Ok(all);
            }
        }
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        let name = self.name(name)?;
        let url = self
            .bucket
            .delete_object(Some(&self.key), name)
            .sign(SIGNED);
        found(self.agent.delete(url.as_str()).call(), name).map(drop)
    }
}

#[cfg(test)]
#[path = "store_tests.rs"]
mod tests;
