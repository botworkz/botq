//! Against a store in memory, which speaks as much of S3 as is asked of it here.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use botq_contract::{
    door::Made,
    protocol::{JobInfo, State},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
};

use super::*;

#[derive(Default)]
struct Shelf {
    files: BTreeMap<String, Vec<u8>>,
    /// Each call that came, as `METHOD NAME`.
    calls: Vec<String>,
    /// What every call is answered, if not by the files: a status and a body.
    refuses: Option<(u16, &'static str)>,
}

type Shared = Arc<Mutex<Shelf>>;

/// How many a page of a list has: so few that every list here has more than one.
const PAGE: usize = 2;

fn decoded(s: &str) -> String {
    let mut out = vec![];
    let mut b = s.bytes();
    while let Some(c) = b.next() {
        out.push(match c {
            b'%' => {
                let hex: String = b.by_ref().take(2).map(char::from).collect();
                u8::from_str_radix(&hex, 16).unwrap()
            }
            c => c,
        });
    }
    String::from_utf8(out).unwrap()
}

fn list(shelf: &Shelf, bucket: &str, query: &BTreeMap<String, String>) -> String {
    let prefix = format!("{bucket}/{}", query["prefix"]);
    let after = query.get("continuation-token");
    let mut rows = BTreeMap::new();
    for (name, bytes) in shelf.files.range(prefix.clone()..) {
        let Some(rest) = name.strip_prefix(&prefix) else {
            break;
        };
        let key = &name[bucket.len() + 1..];
        match rest.split_once('/') {
            Some((level, _)) if query.contains_key("delimiter") => {
                let p = format!("{}{level}/", query["prefix"]);
                let row = format!("<CommonPrefixes><Prefix>{p}</Prefix></CommonPrefixes>");
                rows.insert(p, row);
            }
            _ => {
                let row = format!(
                    "<Contents><Key>{}</Key><Size>{}</Size></Contents>",
                    key.replace(' ', "%20"),
                    bytes.len()
                );
                rows.insert(key.to_owned(), row);
            }
        }
    }
    let left: Vec<_> = rows
        .into_iter()
        .filter(|(k, _)| after.is_none_or(|a| k > a))
        .collect();
    let page = &left[..left.len().min(PAGE)];
    let more = match page.last() {
        Some((last, _)) if left.len() > PAGE => format!(
            "<IsTruncated>true</IsTruncated><NextContinuationToken>{last}</NextContinuationToken>"
        ),
        _ => "<IsTruncated>false</IsTruncated>".into(),
    };
    let rows: String = page.iter().map(|(_, row)| row.as_str()).collect();
    format!(
        r#"<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><EncodingType>url</EncodingType>{rows}{more}</ListBucketResult>"#
    )
}

/// One connection, one call after another. A file whose call is broken off isn't kept.
async fn serve(at: TcpStream, shelf: Shared) -> Option<()> {
    let mut at = BufReader::new(at);
    loop {
        let mut line = String::new();
        at.read_line(&mut line).await.ok().filter(|n| *n > 0)?;
        let mut words = line.split(' ').map(str::to_owned);
        let (method, url) = (words.next()?, words.next()?);
        let mut size = 0;
        loop {
            let mut head = String::new();
            at.read_line(&mut head).await.ok()?;
            if head == "\r\n" {
                break;
            }
            let (name, value) = head.split_once(':')?;
            assert!(!name.eq_ignore_ascii_case("transfer-encoding"));
            if name.eq_ignore_ascii_case("content-length") {
                size = value.trim().parse().unwrap();
            }
        }
        let mut body = vec![0; size];
        at.read_exact(&mut body).await.ok()?;
        let (path, query) = url.split_once('?')?;
        let query: BTreeMap<_, _> = query
            .split('&')
            .filter_map(|p| p.split_once('='))
            .map(|(k, v)| (k.to_owned(), decoded(v)))
            .collect();
        assert!(query.contains_key("X-Amz-Signature"), "{url}");
        let name = decoded(path.trim_start_matches('/'));
        let (code, answer) = {
            let mut shelf = shelf.lock().unwrap();
            shelf.calls.push(format!("{method} {name}"));
            match (method.as_str(), shelf.refuses) {
                (_, Some((code, why))) => (code, why.as_bytes().to_vec()),
                ("PUT", _) => {
                    shelf.files.insert(name, body);
                    (200, vec![])
                }
                ("DELETE", _) => {
                    shelf.files.remove(&name);
                    (204, vec![])
                }
                ("GET", _) if query.contains_key("list-type") => (
                    200,
                    list(&shelf, name.trim_end_matches('/'), &query).into_bytes(),
                ),
                ("GET", _) => match shelf.files.get(&name) {
                    Some(b) => (200, b.clone()),
                    None => (404, b"<Error><Code>NoSuchKey</Code></Error>".to_vec()),
                },
                _ => panic!("{line}"),
            }
        };
        let head = format!(
            "HTTP/1.1 {code} x\r\ncontent-length: {}\r\n\r\n",
            answer.len()
        );
        at.write_all(head.as_bytes()).await.ok()?;
        at.write_all(&answer).await.ok()?;
    }
}

async fn stand_in() -> (S3, Shared) {
    let shelf = Shared::default();
    let door = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", door.local_addr().unwrap());
    let shared = shelf.clone();
    tokio::spawn(async move {
        while let Ok((at, _)) = door.accept().await {
            tokio::spawn(serve(at, shared.clone()));
        }
    });
    (
        S3::new(&address, "garage", "GK00 SECRETHALF\n").unwrap(),
        shelf,
    )
}

fn record(id: JobId) -> Record {
    Record {
        owner: "alice".into(),
        request: format!("r-{id}"),
        job: JobInfo {
            id,
            on: "plain".into(),
            named: None,
            runs: "build deck".into(),
            source: None,
            ran: None,
            name: None,
            issue: None,
            state: State::Succeeded,
            cpu_milli: 1000,
            memory: 1,
            disk: 1,
            duration_secs: 1,
            queued_at: 1,
            started_at: None,
            finished_at: None,
            exit_code: Some(0),
            node: None,
            owner: None,
            waits: None,
            sent: None,
            note: None,
            keeps: None,
            emptied: None,
        },
        made: vec![Made {
            path: "deck/a file.tar".into(),
            size: 5,
            sha256: None,
            at: None,
        }],
        hidden: false,
    }
}

async fn whole(s: &S3, name: &str) -> Option<Vec<u8>> {
    let f = s.get(name).await.unwrap()?;
    let (size, mut bytes, mut all) = (f.size, f.bytes, vec![]);
    bytes.read_to_end(&mut all).await.unwrap();
    assert_eq!(all.len() as u64, size);
    Some(all)
}

/// All that the API does with it, for a store that has nothing yet.
async fn all_of_it(s: &S3) {
    let made = store::made(100_001, "deck/a file.tar").unwrap();
    // More than a few chunks, and no two of them alike.
    let big: Vec<u8> = (0..3_000_000_u32).map(|n| (n / 251) as u8).collect();
    s.put(&made, big.len() as u64, &big[..]).await.unwrap();
    s.put(&store::log(100_001), 0, &b""[..]).await.unwrap();
    s.put(&store::tree(&record(100_001)), 4, &b"tree"[..])
        .await
        .unwrap();
    s.put(&store::tree(&record(100_003)), 4, &b"tree"[..])
        .await
        .unwrap();
    assert!(whole(s, &made).await.is_some_and(|b| b == big));
    assert_eq!(whole(s, &store::log(100_001)).await, Some(vec![]));
    assert_eq!(whole(s, &store::log(100_002)).await, None);
    s.forget(&store::tree(&record(100_001))).await.unwrap();
    s.forget(&store::tree(&record(100_001))).await.unwrap();
    assert_eq!(whole(s, &store::tree(&record(100_001))).await, None);

    // 100003 hasn't ended: no record, no job.
    for id in [100_010, 100_001, 100_004, 100_002, 100_005] {
        s.end(&record(id)).await.unwrap();
    }
    let bad = store::record(100_006);
    s.put(&bad, 1, &b"{"[..]).await.unwrap();
    let ids = [100_001, 100_002, 100_004, 100_005, 100_010];
    assert_eq!(s.records().await.unwrap(), ids.map(record));

    // A file that isn't as long as was said is no file.
    let short = store::made(100_002, "x").unwrap();
    for size in [2, 4, 600_000] {
        let e = s.put(&short, size, &b"abc"[..]).await.unwrap_err();
        assert!(e.to_string().contains("bytes"), "{e}");
        assert_eq!(whole(s, &short).await, None, "{size}");
    }

    let record_size = serde_json::to_vec(&record(100_001)).unwrap().len();
    let freed = s.remove(100_001).await.unwrap();
    assert_eq!(freed, (big.len() + record_size) as u64);
    assert!(whole(s, &made).await.is_none());
    assert_eq!(
        s.records().await.unwrap(),
        ids[1..].iter().map(|i| record(*i)).collect::<Vec<_>>()
    );
    assert_eq!(s.remove(100_001).await.unwrap(), 0);
}

#[tokio::test]
async fn it_keeps_and_gives_back_and_removes() {
    let (s, shelf) = stand_in().await;
    all_of_it(&s).await;
    let shelf = shelf.lock().unwrap();
    let gone: Vec<_> = shelf
        .calls
        .iter()
        .filter(|c| c.starts_with("DELETE") && c.contains("/100001/"))
        .skip(2)
        .collect();
    assert_eq!(gone[0], "DELETE botq-results/jobs/100001/record.json");
}

/// A download completes even if the reader pauses for longer than the read timeout (reqwest issue 3115).
#[tokio::test]
async fn download_survives_paused_reader() {
    let (s, _) = stand_in().await;
    let name = store::log(100_001);
    let big: Vec<u8> = (0..3_000_000_u32).map(|n| (n / 251) as u8).collect();
    s.put(&name, big.len() as u64, &big[..]).await.unwrap();
    let mut bytes = s.get(&name).await.unwrap().unwrap().bytes;
    let mut all = vec![0; 1000];
    bytes.read_exact(&mut all).await.unwrap();
    tokio::time::pause();
    tokio::time::advance(2 * STILL).await;
    tokio::time::resume();
    bytes.read_to_end(&mut all).await.unwrap();
    assert!(all == big);
}

#[tokio::test]
async fn an_error_says_why_and_shows_no_signature() {
    let (s, shelf) = stand_in().await;
    let full =
        "<Error><Code>AccessDenied</Code><Message>Forbidden: Bucket size quota is reached, maximum</Message></Error>";
    shelf.lock().unwrap().refuses = Some((403, full));
    let big = vec![0; 3 * CHUNK];
    let name = store::log(100_001);
    let mut said = vec![s
        .put(&name, big.len() as u64, &big[..])
        .await
        .unwrap_err()
        .to_string()];
    said.push(s.records().await.unwrap_err().to_string());
    for e in &said {
        assert!(e.contains("quota is reached"), "{e}");
    }
    let e = s.put(&name, 1, &b"a"[..]).await.unwrap_err();
    assert_eq!(e.kind(), io::ErrorKind::StorageFull);
    for others in [
        (403, "<Error><Code>QuotaExceeded</Code></Error>"),
        (
            400,
            "<Error><Code>XMinioAdminBucketQuotaExceeded</Code></Error>",
        ),
        (507, "<Error><Code>XMinioStorageFull</Code></Error>"),
        (507, ""),
    ] {
        shelf.lock().unwrap().refuses = Some(others);
        let e = s.put(&name, 1, &b"a"[..]).await.unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::StorageFull, "{others:?}");
    }
    shelf.lock().unwrap().refuses = Some((404, "<Error><Code>NoSuchBucket</Code></Error>"));
    said.push(s.get(&name).await.err().unwrap().to_string());
    let nobody = S3::new("http://127.0.0.1:1", "garage", "GK00 SECRETHALF").unwrap();
    said.push(
        nobody
            .put(&name, 1, &b"a"[..])
            .await
            .unwrap_err()
            .to_string(),
    );
    said.push(nobody.get(&name).await.err().unwrap().to_string());
    for e in said {
        assert!(
            !e.contains("X-Amz") && !e.contains("GK00") && !e.contains("SECRETHALF"),
            "{e}"
        );
    }
}

#[tokio::test]
async fn only_names_of_the_store() {
    let (s, shelf) = stand_in().await;
    for name in ["", "jobs/../x", "/jobs/1/log", "other/x", "jobs//log"] {
        assert!(s.get(name).await.is_err(), "{name:?}");
        assert!(s.forget(name).await.is_err(), "{name:?}");
    }
    assert!(shelf.lock().unwrap().calls.is_empty());
    assert!(S3::new("http://x", "garage", "GK00").is_err());
}

#[test]
fn signed_url_is_for_one_file_and_one_hour() {
    let s = S3::new("http://store:3900", "garage", "ID SECRET").unwrap();
    let at = s.address("jobs/7/made/a file").unwrap();
    assert!(at.starts_with("http://store:3900/botq-results/jobs/7/made/a%20file?"));
    assert!(at.contains("X-Amz-Expires=3600&") && !at.contains("SECRET"));
    assert!(s.address("other/7").is_err());
}
