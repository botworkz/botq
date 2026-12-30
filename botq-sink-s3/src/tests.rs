//! Tests the sink over HTTP. An in-memory server implements the parts of S3 that the sink uses. It also serves as
//! botq's store.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use botq_contract::sink::{About, By, Get, LookAnswer, Put, PutAnswer};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{body::Incoming, service::service_fn, Request, Response};
use hyper_util::rt::TokioIo;
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;

use crate::{
    keep::{Keeper, Maker, MOST, PART},
    s3::S3,
    serve::serve,
    Config,
};

#[derive(Default)]
struct Shelf {
    /// By path, for both buckets.
    files: BTreeMap<String, Vec<u8>>,
    parts: BTreeMap<String, Vec<u8>>,
    /// Requests to the sink's bucket, as `METHOD PATH`. A copy is recorded as COPY.
    calls: Vec<String>,
    full: bool,
    /// Refuse to copy a file onto itself.
    no_copy: bool,
    /// Whether botq's store delays its answers.
    slow: bool,
}

type Shared = Arc<Mutex<Shelf>>;

fn list(shelf: &Shelf, query: &BTreeMap<String, String>) -> String {
    // Use small pages, so that the tests cover lists with several pages.
    let (at, after) = (
        format!("/kept/{}", query["prefix"]),
        query.get("continuation-token"),
    );
    let all = shelf.files.iter().filter(|(n, _)| n.starts_with(&at));
    let mut left = all.map(|(n, b)| (&n["/kept/".len()..], b.len()));
    let mut left: Vec<_> = left
        .by_ref()
        .filter(|(n, _)| after.is_none_or(|a| n > &a.as_str()))
        .collect();
    let more = left.len() > 2;
    left.truncate(2);
    let next = left
        .last()
        .filter(|_| more)
        .map_or(String::new(), |(n, _)| {
            format!("<NextContinuationToken>{n}</NextContinuationToken>")
        });
    let rows: String = left
        .iter()
        .map(|(n, size)| format!("<Contents><Key>{n}</Key><Size>{size}</Size></Contents>"))
        .collect();
    format!("<IsTruncated>{more}</IsTruncated>{rows}{next}")
}

fn store(shelf: &Shared, r: &Request<Incoming>, body: Vec<u8>) -> (u16, Vec<u8>, bool) {
    const NS: &str = "xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"";
    let mut shelf = shelf.lock().expect("shelf");
    let path = r.uri().path().trim_end_matches('/').to_string();
    let query: BTreeMap<String, String> = r
        .uri()
        .query()
        .unwrap_or_default()
        .split('&')
        .filter_map(|q| q.split_once('=').or(Some((q, ""))))
        .map(|(k, v)| (k.into(), v.replace("%2F", "/")))
        .collect();
    let copy = r.headers().get("x-amz-copy-source");
    if path.starts_with("/kept") {
        let what = copy.map_or(r.method().as_str(), |_| "COPY");
        shelf.calls.push(format!("{what} {path}"));
    }
    let ok = |tag: &str, inside: &str| {
        (
            200,
            format!("<{tag} {NS}>{inside}</{tag}>").into_bytes(),
            false,
        )
    };
    let upload = query.get("uploadId").cloned();
    match (r.method().as_str(), upload) {
        ("PUT", _) if shelf.full => {
            let e = "<Error><Code>AccessDenied</Code><Message>Bucket size quota is reached</Message></Error>";
            (403, e.into(), false)
        }
        ("PUT", _) if copy.is_some() && shelf.no_copy => {
            let e =
                "<Error><Code>InvalidRequest</Code><Message>too large to copy</Message></Error>";
            (400, e.into(), false)
        }
        ("PUT", _) if copy.is_some() => {
            let from = copy.and_then(|c| c.to_str().ok()).expect("a name");
            assert_eq!(from, path);
            assert!(query["X-Amz-SignedHeaders"].contains("x-amz-copy-source"));
            ok("CopyObjectResult", "")
        }
        ("PUT", Some(id)) => {
            shelf.parts.entry(id).or_default().extend(body);
            (200, vec![], true)
        }
        ("PUT", None) => {
            shelf.files.insert(path, body);
            (200, vec![], false)
        }
        ("POST", None) => ok(
            "InitiateMultipartUploadResult",
            "<Bucket>kept</Bucket><Key>x</Key><UploadId>one</UploadId>",
        ),
        ("POST", Some(id)) => {
            let all = shelf.parts.remove(&id).expect("its parts");
            shelf.files.insert(path, all);
            ok("CompleteMultipartUploadResult", "<ETag>\"a\"</ETag>")
        }
        ("DELETE", Some(id)) => {
            shelf.parts.remove(&id);
            (204, vec![], false)
        }
        ("GET", _) if path == "/kept" => ok("ListBucketResult", &list(&shelf, &query)),
        ("GET" | "HEAD", _) => match shelf.files.get(&path) {
            Some(b) => (200, b.clone(), false),
            None => (404, vec![], false),
        },
        other => panic!("{other:?}"),
    }
}

struct Place {
    shelf: Shared,
    /// The address of the store, then that of the sink.
    store: String,
    sink: String,
}

impl Place {
    async fn new(each: Option<u64>) -> Place {
        let shelf = Shared::default();
        let bound = async || TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let at = |l: &TcpListener| format!("http://{}", l.local_addr().expect("an address"));
        let (listener, mine) = (bound().await, bound().await);
        let (store_at, sink) = (at(&listener), at(&mine));
        let its = shelf.clone();
        tokio::spawn(async move {
            while let Ok((line, _)) = listener.accept().await {
                let its = its.clone();
                let service = service_fn(move |mut r: Request<Incoming>| {
                    let its = its.clone();
                    async move {
                        let body = r.body_mut().collect().await?.to_bytes().to_vec();
                        let slow = its.lock().expect("shelf").slow;
                        if slow && r.uri().path().starts_with("/results/") {
                            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                        }
                        let (code, body, tag) = store(&its, &r, body);
                        let mut said = Response::builder().status(code);
                        if tag {
                            said = said.header("etag", "\"a\"");
                        }
                        let body = Full::new(Bytes::from(body));
                        Ok::<_, hyper::Error>(said.body(body).expect("an answer"))
                    }
                });
                let io = TokioIo::new(line);
                tokio::spawn(
                    hyper::server::conn::http1::Builder::new().serve_connection(io, service),
                );
            }
        });
        let config = Config {
            store: store_at.clone(),
            address: store_at.clone(),
            region: "garage".into(),
            bucket: "kept".into(),
            days: 30,
            each,
        };
        let s3 = S3::new(&config, "ID SECRET\n").expect("a store");
        tokio::spawn(serve(
            Arc::new(Keeper::new(config, s3).expect("a keeper")),
            mine,
        ));
        Place {
            shelf,
            store: store_at,
            sink,
        }
    }

    fn with<T>(&self, f: impl FnOnce(&mut Shelf) -> T) -> T {
        f(&mut self.shelf.lock().expect("shelf"))
    }

    /// Adds a job's output file to botq's store.
    fn made(&self, owner: &str, job: u64, bytes: &[u8]) -> Put {
        let name = format!("/results/{job}");
        self.with(|s| s.files.insert(name.clone(), bytes.to_vec()));
        Put {
            sha256: sum(bytes),
            size: bytes.len() as u64,
            path: "disk/a file".into(),
            from: format!("{}{name}?signed", self.store),
            by: By {
                owner: owner.into(),
                job,
                source: None,
                named: Some("disk".into()),
                hidden: false,
            },
            fields: BTreeMap::new(),
        }
    }

    async fn put(&self, put: &Put) -> PutAnswer {
        let body = serde_json::to_vec(put).expect("json");
        let ask = reqwest::Client::new().post(format!("{}/put", self.sink));
        let said = ask.body(body).send().await.expect("an answer");
        assert_eq!(said.status(), 200);
        let said = said.text().await.expect("all of it");
        serde_json::from_str(said.trim()).expect("its form")
    }

    async fn refused(&self, put: &Put) -> String {
        match self.put(put).await {
            PutAnswer::Refused(why) => why,
            other => panic!("{other:?}"),
        }
    }

    fn kept(&self, sum: &str) -> Option<Vec<u8>> {
        self.with(|s| s.files.get(&format!("/kept/sha256/{sum}")).cloned())
    }

    fn makers(&self, sum: &str) -> Vec<Maker> {
        let at = format!("/kept/by/{sum}/");
        self.with(|s| {
            let of = s.files.iter().filter(|(n, _)| n.starts_with(&at));
            of.map(|(_, b)| serde_json::from_slice(b).expect("a maker"))
                .collect()
        })
    }
}

fn sum(bytes: &[u8]) -> String {
    let sum = Sha256::digest(bytes);
    sum.iter().map(|b| format!("{b:02x}")).collect()
}

#[tokio::test]
async fn same_file_from_two_jobs_is_stored_once() {
    let p = Place::new(None).await;
    let (a, b) = (p.made("alice", 7, b"a disk"), p.made("bob", 8, b"a disk"));
    let PutAnswer::Done(at) = p.put(&a).await else {
        panic!("not kept")
    };
    assert_eq!(at.at, format!("sha256:{}", a.sha256));
    assert!(at.until.is_some_and(|u| u > 1_700_000_000));
    assert_eq!(p.kept(&a.sha256).as_deref(), Some(&b"a disk"[..]));
    assert!(matches!(p.put(&b).await, PutAnswer::Done(_)));
    let by = p.makers(&a.sha256);
    let by: Vec<_> = by.iter().map(|m| (&*m.by.owner, m.by.job)).collect();
    assert_eq!(by, [("alice", 7), ("bob", 8)]);
    // The second time, only the file's age is reset.
    let calls = p.with(|s| s.calls.clone());
    let of = |what: &str| {
        let call = format!("{what} /kept/sha256/{}", a.sha256);
        calls.iter().filter(|c| **c == call).count()
    };
    assert_eq!((of("PUT"), of("COPY")), (1, 1), "{calls:?}");
}

#[tokio::test]
async fn file_is_stored_again_if_copy_fails() {
    let p = Place::new(None).await;
    p.put(&p.made("alice", 7, b"a disk")).await;
    p.with(|s| s.no_copy = true);
    let again = p.made("bob", 8, b"a disk");
    assert!(matches!(p.put(&again).await, PutAnswer::Done(_)));
    let call = format!("PUT /kept/sha256/{}", again.sha256);
    let calls = p.with(|s| s.calls.iter().filter(|c| **c == call).count());
    assert_eq!((calls, p.makers(&again.sha256).len()), (2, 2));
}

#[tokio::test]
async fn concurrent_files_respect_client_limit() {
    let done = |s: &PutAnswer| matches!(s, PutAnswer::Done(_));
    let p = Place::new(Some(10)).await;
    p.with(|s| s.slow = true);
    let (a, b) = (
        p.made("alice", 7, b"seven_a"),
        p.made("alice", 8, b"seven_b"),
    );
    let (a, b) = tokio::join!(p.put(&a), p.put(&b));
    assert!(done(&a) != done(&b), "{a:?} {b:?}");
    // A file that failed no longer counts.
    let p = Place::new(Some(10)).await;
    let mut gone = p.made("alice", 7, b"seven_a");
    gone.from = gone.from.replace("/7", "/9");
    p.refused(&gone).await;
    assert!(done(&p.put(&p.made("alice", 8, b"seven_b")).await));
}

#[tokio::test]
async fn large_file_uses_multipart_upload() {
    let p = Place::new(None).await;
    let large: Vec<u8> = (0..2 * PART + 5).map(|n| (n % 251) as u8).collect();
    let put = p.made("alice", 7, &large);
    assert!(matches!(p.put(&put).await, PutAnswer::Done(_)));
    assert!(p.kept(&put.sha256) == Some(large.clone()));
    // Nothing is left of a file with the wrong checksum.
    let mut wrong = p.made("alice", 8, &large);
    wrong.sha256 = sum(b"another");
    assert!(p.refused(&wrong).await.contains("sum"));
    assert!(p.kept(&wrong.sha256).is_none() && p.makers(&wrong.sha256).is_empty());
    assert!(p.with(|s| s.parts.is_empty()));
}

#[tokio::test]
async fn invalid_files_are_not_stored() {
    let p = Place::new(None).await;
    let right = p.made("alice", 7, b"a disk");
    let with = |f: fn(&mut Put)| {
        let mut put = right.clone();
        f(&mut put);
        put
    };
    for (put, says) in [
        (with(|p| p.sha256 = sum(b"b")), "sum"),
        (with(|p| p.size = 5), "longer"),
        (with(|p| p.sha256 = "../by".into()), "no file"),
        (with(|p| p.by.owner = "../a".into()), "no file"),
        (with(|p| p.from = p.from.replace("/7", "/9")), "gone"),
        (
            with(|p| drop(p.fields.insert("a".into(), json!(1)))),
            "tell nothing",
        ),
    ] {
        let why = p.refused(&put).await;
        assert!(why.contains(says), "{why}");
    }
    // A file that was cut off can be sent again.
    let short = with(|p| p.size = 7);
    assert!(matches!(p.put(&short).await, PutAnswer::Trouble(_)));
    p.with(|s| s.full = true);
    assert!(p.refused(&right).await.contains("no room"));
    assert!(p.with(|s| s.files.keys().all(|n| n.starts_with("/results/"))));
}

#[tokio::test]
async fn only_downloads_from_botq_store() {
    let place = Place::new(None).await;
    let good = place.made("alice", 1, b"abc");
    let other = Place::new(None).await;
    let same = other.made("alice", 1, b"abc");
    let user = good.from.replace("http://", "http://a:b@");
    let near = good.from.replace("http://", "http://x.");
    for from in [
        same.from,
        user,
        near,
        "file:///etc/passwd".into(),
        String::new(),
    ] {
        let put = Put {
            from,
            ..good.clone()
        };
        assert_eq!(
            place.refused(&put).await,
            "that is no address in botq's store"
        );
        assert_eq!(place.kept(&good.sha256), None);
    }
    assert!(matches!(place.put(&good).await, PutAnswer::Done(_)));
}

#[tokio::test]
async fn file_with_too_many_parts_is_refused() {
    let place = Place::new(None).await;
    let good = place.made("alice", 1, b"abc");
    let put = Put {
        size: MOST + 1,
        ..good
    };
    assert_eq!(
        place.refused(&put).await,
        "it is larger than the 156 GiB that a file here may have"
    );
}

#[tokio::test]
async fn client_limit_is_enforced() {
    let p = Place::new(Some(10)).await;
    // Existing files count, even if the list has more than one page.
    for (n, text) in ["aa", "bb", "cc"].into_iter().enumerate() {
        let its = sum(text.as_bytes());
        p.with(|s| {
            let maker = format!("/kept/by/{its}/alice/{n}-0");
            s.files.insert(maker, b"{}".to_vec());
            s.files.insert(format!("/kept/sha256/{its}"), text.into());
        });
    }
    let done = async |put: &Put| matches!(p.put(put).await, PutAnswer::Done(_));
    assert!(done(&p.made("alice", 7, b"four")).await);
    // Alice is now at the limit of 10 bytes. A file that she already has takes no more space, and bob has his own
    // limit.
    assert!(done(&p.made("alice", 8, b"four")).await);
    let why = p.refused(&p.made("alice", 9, b"more")).await;
    assert!(why.contains("each client"), "{why}");
    assert!(done(&p.made("bob", 10, b"more")).await);
    assert!(!done(&p.made("alice", 11, b"more")).await);
}

#[tokio::test]
async fn hidden_files_are_not_given_to_others() {
    let p = Place::new(None).await;
    let ask = async |what: &str, put: &Put, owner: &str| {
        let get = Get {
            sha256: put.sha256.clone(),
            owner: owner.into(),
        };
        let body = serde_json::to_vec(&get).expect("json");
        let ask = reqwest::Client::new().post(format!("{}{what}", p.sink));
        let r = ask.body(body).send().await.expect("an answer");
        (r.status().as_u16(), r.bytes().await.expect("all of it"))
    };
    let look = async |put: &Put, owner: &str| {
        let (_, said) = ask("/look", put, owner).await;
        serde_json::from_slice::<LookAnswer>(&said).expect("its form")
    };
    let mut put = p.made("alice", 7, b"a disk");
    assert_eq!(look(&put, "bob").await, LookAnswer::None);
    put.by.hidden = true;
    p.put(&put).await;
    // A file that only a hidden client made is available only to that client.
    assert_eq!(look(&put, "bob").await, LookAnswer::None);
    assert_eq!(ask("/get", &put, "bob").await.0, 404);
    assert_eq!(look(&put, "alice").await, LookAnswer::There(6));
    p.put(&p.made("carol", 8, b"a disk")).await;
    p.with(|s| s.calls.clear());
    assert_eq!(look(&put, "bob").await, LookAnswer::There(6));
    // Shortly after the answer, the ages of the file and its records are reset.
    let copies = || p.with(|s| s.calls.iter().filter(|c| c.starts_with("COPY ")).count());
    for _ in 0..100 {
        if copies() == 3 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(copies(), 3);
    let (code, bytes) = ask("/get", &put, "bob").await;
    assert_eq!((code, &bytes[..]), (200, &b"a disk"[..]));
    let odd = Put {
        sha256: "../by".into(),
        ..put
    };
    assert_eq!(look(&odd, "alice").await, LookAnswer::None);
}

#[tokio::test]
async fn serves_description_and_rejects_bad_requests() {
    let p = Place::new(None).await;
    let get = async |path: &str| {
        let r = reqwest::get(format!("{}{path}", p.sink)).await;
        r.expect("an answer")
    };
    let about = get("/about").await.text().await.expect("all of it");
    let about: About = serde_json::from_str(&about).expect("its form");
    assert_eq!(about.check(), Ok(()));
    assert_eq!((get("/put").await.status(), get("/").await.status()).0, 405);
    assert_eq!(get("/").await.status(), 404);
    let bad = reqwest::Client::new().post(format!("{}/put", p.sink));
    let bad = bad.body("{}").send().await.expect("an answer");
    assert_eq!(bad.status(), 400);
}
