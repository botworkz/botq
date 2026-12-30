//! Access to the bucket over S3. Requests are signed in the URL, so errors must not contain URLs.

use std::time::Duration;

use bytes::Bytes;
use reqwest::{Client, RequestBuilder, Response, StatusCode};
use rusty_s3::{
    actions::{CompleteMultipartUploadResponse, CreateMultipartUpload, ListObjectsV2},
    Bucket, Credentials, S3Action, UrlStyle,
};

use crate::Config;

/// How long a signed URL is valid. The store checks this when a request starts.
const SIGNED: Duration = Duration::from_secs(300);
/// The maximum time without any data from the store. The answer for a part comes only after the store has received all
/// of it.
const STILL: Duration = Duration::from_secs(120);

#[derive(Debug)]
pub enum No {
    /// The bucket is full.
    Full,
    Trouble(String),
}

pub struct S3 {
    bucket: Bucket,
    key: Credentials,
    pub client: Client,
}

/// Formats an error of the HTTP client without its URL, which is signed.
pub fn why(e: reqwest::Error) -> String {
    let e = e.without_url();
    let mut text = e.to_string();
    let mut why = std::error::Error::source(&e);
    while let Some(w) = why {
        text = format!("{text}: {w}");
        why = w.source();
    }
    text
}

fn trouble(what: impl std::fmt::Display) -> No {
    No::Trouble(format!("the store: {what}"))
}

/// Returns the response, or `None` if the file doesn't exist.
async fn found(ask: RequestBuilder) -> Result<Option<Response>, No> {
    let r = ask.send().await.map_err(|e| trouble(why(e)))?;
    let code = r.status();
    if code.is_success() {
        return Ok(Some(r));
    }
    let text = r.text().await.unwrap_or_default();
    let part = |tag: &str| {
        let (_, rest) = text.split_once(&format!("<{tag}>"))?;
        let part = rest.split_once("</")?.0;
        Some(part.chars().filter(|c| !c.is_control()).take(300).collect())
    };
    let (is, says): (Option<String>, Option<String>) = (part("Code"), part("Message"));
    // A response to HEAD has only the status code.
    let none = is.as_ref().is_none_or(|c| c == "NoSuchKey");
    if code == StatusCode::NOT_FOUND && none {
        return Ok(None);
    }
    let says = says.unwrap_or_default();
    // Garage's message as of v2.6.0, and the codes of other stores.
    let garage = code == StatusCode::FORBIDDEN && says.contains("quota is reached");
    let others = [
        "QuotaExceeded",
        "XMinioStorageFull",
        "XMinioAdminBucketQuotaExceeded",
    ];
    let said = is.is_some_and(|c| others.contains(&c.as_str()));
    if garage || said || code == StatusCode::INSUFFICIENT_STORAGE {
        return Err(No::Full);
    }
    Err(trouble(
        format!("it answers {} {says}", code.as_u16()).trim_end(),
    ))
}

async fn done(ask: RequestBuilder) -> Result<Response, No> {
    found(ask).await?.ok_or_else(|| trouble("it has no such"))
}

async fn text(ask: RequestBuilder) -> Result<String, No> {
    let r = done(ask).await?;
    r.text().await.map_err(|e| trouble(why(e)))
}

/// A multipart upload. The file becomes visible when the upload is completed.
pub struct Upload {
    name: String,
    id: String,
    tags: Vec<String>,
}

impl S3 {
    /// `key` is `ID SECRET`.
    pub fn new(config: &Config, key: &str) -> Result<S3, String> {
        let key = key.trim().split_once(' ');
        let (id, secret) = key.ok_or("the store's key isn't `ID SECRET`")?;
        let url: reqwest::Url = config
            .address
            .parse()
            .map_err(|e| format!("the store's address: {e}"))?;
        let bucket = Bucket::new(
            url,
            UrlStyle::Path,
            config.bucket.clone(),
            config.region.clone(),
        );
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .read_timeout(STILL);
        Ok(S3 {
            bucket: bucket.map_err(|e| format!("the store's address: {e}"))?,
            key: Credentials::new(id, secret),
            client: client.build().map_err(|e| format!("a client: {e}"))?,
        })
    }

    /// Returns the size of a file, if it exists.
    pub async fn size(&self, name: &str) -> Result<Option<u64>, No> {
        let url = self.bucket.head_object(Some(&self.key), name).sign(SIGNED);
        let Some(r) = found(self.client.head(url)).await? else {
            return Ok(None);
        };
        let long = r.headers().get("content-length");
        let long = long.and_then(|l| l.to_str().ok()?.parse().ok());
        long.map(Some)
            .ok_or_else(|| trouble("it doesn't say how long a file is"))
    }

    pub async fn get(&self, name: &str) -> Result<Option<Response>, No> {
        let url = self.bucket.get_object(Some(&self.key), name).sign(SIGNED);
        found(self.client.get(url)).await
    }

    pub async fn put(&self, name: &str, bytes: Bytes) -> Result<(), No> {
        let url = self.bucket.put_object(Some(&self.key), name).sign(SIGNED);
        done(self.client.put(url).body(bytes)).await.map(drop)
    }

    /// Resets a file's age by copying it onto itself. The store doesn't have to move any data for this.
    pub async fn renew(&self, name: &str) -> Result<(), No> {
        // The names used here need no escaping in a URL.
        let from = format!("/{}/{name}", self.bucket.name());
        let mut put = self.bucket.put_object(Some(&self.key), name);
        let headers = [
            ("x-amz-copy-source", from.as_str()),
            ("x-amz-metadata-directive", "REPLACE"),
        ];
        for (name, value) in headers {
            put.headers_mut().insert(name, value);
        }
        let mut ask = self.client.put(put.sign(SIGNED));
        for (name, value) in headers {
            ask = ask.header(name, value);
        }
        // S3 can report an error after status 200.
        match text(ask).await?.contains("<Error>") {
            true => Err(trouble("it didn't renew a file")),
            false => Ok(()),
        }
    }

    /// Lists all files with a prefix, with their sizes.
    pub async fn list(&self, prefix: &str) -> Result<Vec<(String, u64)>, No> {
        let (mut all, mut next) = (Vec::new(), None::<String>);
        loop {
            let mut ask = self.bucket.list_objects_v2(Some(&self.key));
            ask.with_prefix(prefix);
            if let Some(token) = next.take() {
                ask.with_continuation_token(token);
            }
            let page = text(self.client.get(ask.sign(SIGNED))).await?;
            let page = ListObjectsV2::parse_response(&page)
                .map_err(|_| trouble("its list can't be read"))?;
            let files = page.contents.into_iter();
            all.extend(files.map(|f| (f.key, f.size.unwrap_or(0))));
            next = page.next_continuation_token;
            if next.is_none() {
                return Ok(all);
            }
        }
    }

    pub async fn begin(&self, name: &str) -> Result<Upload, No> {
        let url = self
            .bucket
            .create_multipart_upload(Some(&self.key), name)
            .sign(SIGNED);
        let said = text(self.client.post(url)).await?;
        let said = CreateMultipartUpload::parse_response(&said)
            .map_err(|_| trouble("it doesn't begin a file"))?;
        Ok(Upload {
            name: name.into(),
            id: said.upload_id().into(),
            tags: Vec::new(),
        })
    }

    pub async fn part(&self, of: &mut Upload, bytes: Bytes) -> Result<(), No> {
        let n = u16::try_from(of.tags.len() + 1).map_err(|_| trouble("too many parts"))?;
        let url = self
            .bucket
            .upload_part(Some(&self.key), &of.name, n, &of.id)
            .sign(SIGNED);
        let r = done(self.client.put(url).body(bytes)).await?;
        let tag = r.headers().get("etag").and_then(|t| t.to_str().ok());
        of.tags
            .push(tag.ok_or_else(|| trouble("a part has no tag"))?.into());
        Ok(())
    }

    pub async fn finish(&self, of: &Upload) -> Result<(), No> {
        let tags = of.tags.iter().map(String::as_str);
        let all = self
            .bucket
            .complete_multipart_upload(Some(&self.key), &of.name, &of.id, tags);
        let url = all.sign(SIGNED);
        // S3 can report an error after status 200.
        let said = text(self.client.post(url).body(all.body())).await?;
        CompleteMultipartUploadResponse::parse(&said)
            .map(drop)
            .map_err(|_| trouble("it didn't finish a file"))
    }

    pub async fn abort(&self, of: &Upload) -> Result<(), No> {
        let url = self
            .bucket
            .abort_multipart_upload(Some(&self.key), &of.name, &of.id)
            .sign(SIGNED);
        found(self.client.delete(url)).await.map(drop)
    }
}
