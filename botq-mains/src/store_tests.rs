//! Tests with an S3 store in memory, which supports only what is needed here.

use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, Write},
    net::{TcpListener, TcpStream},
    sync::{Arc, Mutex},
    thread,
};

use super::*;

#[derive(Default)]
struct Shelf {
    files: BTreeMap<String, Vec<u8>>,
    /// The parts of unfinished uploads.
    parts: BTreeMap<usize, Vec<u8>>,
    calls: Vec<String>,
    /// A fixed answer to every request, in place of the files.
    refuses: Option<(u16, &'static str)>,
    /// Accepts the completion of an upload with status 200, and then reports an error.
    spoils: bool,
    /// Ends the download of a file before its last byte.
    cuts: bool,
}

fn answer_to(
    shelf: &mut Shelf,
    method: &str,
    name: &str,
    query: &str,
    body: Vec<u8>,
) -> (u16, Vec<u8>) {
    let has = |key: &str| {
        let mut all = query.split('&').filter_map(|q| q.split_once('='));
        all.find(|(k, _)| *k == key)
            .map(|(_, v)| v.replace("%2F", "/"))
    };
    let xml = |s: String| (200, s.into_bytes());
    match method {
        _ if shelf.refuses.is_some() => {
            let (code, why) = shelf.refuses.unwrap();
            (code, why.into())
        }
        "PUT" => match has("partNumber") {
            Some(n) => {
                shelf.parts.insert(n.parse().unwrap(), body);
                (200, vec![])
            }
            None => {
                shelf.files.insert(name.into(), body);
                (200, vec![])
            }
        },
        "POST" if has("uploadId").is_some() && shelf.spoils => {
            xml("<Error><Code>InternalError</Code></Error>".into())
        }
        "POST" if has("uploadId").is_some() => {
            let said = String::from_utf8(body).unwrap();
            assert_eq!(said.matches("<PartNumber>").count(), shelf.parts.len());
            let whole = std::mem::take(&mut shelf.parts).into_values().flatten();
            shelf.files.insert(name.into(), whole.collect());
            xml(r#"<CompleteMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><ETag>"x"</ETag></CompleteMultipartUploadResult>"#.into())
        }
        "POST" => xml(r#"<InitiateMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><UploadId>up</UploadId></InitiateMultipartUploadResult>"#.into()),
        "DELETE" if has("uploadId").is_some() => {
            shelf.parts.clear();
            (204, vec![])
        }
        "DELETE" => {
            shelf.files.remove(name);
            (204, vec![])
        }
        // Pages with two entries.
        "GET" if has("list-type").is_some() => {
            let (prefix, after) = (has("prefix").unwrap(), has("continuation-token"));
            let left: Vec<_> = shelf.files.keys()
                .filter(|k| k.starts_with(&prefix) && after.as_ref().is_none_or(|a| *k > a))
                .collect();
            let rows: String = left.iter().take(2)
                .map(|k| format!("<Contents><Key>{k}</Key><Size>1</Size></Contents>"))
                .collect();
            let more = match left.len() > 2 {
                true => format!("<NextContinuationToken>{}</NextContinuationToken>", left[1]),
                false => String::new(),
            };
            xml(format!(r#"<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><EncodingType>url</EncodingType>{rows}{more}</ListBucketResult>"#))
        }
        "GET" => match shelf.files.get(name) {
            Some(b) => (200, b.clone()),
            None => (404, b"<Error><Code>NoSuchKey</Code></Error>".to_vec()),
        },
        _ => panic!("{method}"),
    }
}

/// Handles one request for each connection.
fn serve(at: TcpStream, shelf: &Mutex<Shelf>) {
    let mut from = BufReader::new(&at);
    let mut first = String::new();
    from.read_line(&mut first).unwrap();
    let mut size = 0;
    loop {
        let mut head = String::new();
        from.read_line(&mut head).unwrap();
        let Some((name, value)) = head.split_once(':') else {
            break;
        };
        if name.eq_ignore_ascii_case("content-length") {
            size = value.trim().parse().unwrap();
        }
    }
    let mut body = vec![0; size];
    from.read_exact(&mut body).unwrap();
    let mut words = first.split(' ');
    let (method, url) = (words.next().unwrap(), words.next().unwrap());
    let (path, query) = url.split_once('?').unwrap();
    assert!(query.contains("X-Amz-Signature="));
    let name = path.strip_prefix("/mains").unwrap().trim_start_matches('/');
    let mut shelf = shelf.lock().unwrap();
    shelf.calls.push(format!("{method} {name}"));
    let (code, body) = answer_to(&mut shelf, method, name, query, body);
    let all = body.len();
    let there = if shelf.cuts { all - 1 } else { all };
    let head = format!("HTTP/1.1 {code} so\r\nConnection: close\r\nETag: \"e\"\r\n");
    let size = if code == 204 {
        String::new()
    } else {
        format!("Content-Length: {all}\r\n")
    };
    (&at)
        .write_all(format!("{head}{size}\r\n").as_bytes())
        .unwrap();
    (&at).write_all(&body[..there]).unwrap();
}

fn store() -> (Store, Arc<Mutex<Shelf>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let at = format!("http://{}", listener.local_addr().unwrap());
    let shelf = Arc::new(Mutex::new(Shelf::default()));
    let of = shelf.clone();
    thread::spawn(move || listener.incoming().for_each(|c| serve(c.unwrap(), &of)));
    let mut store = Store::new(&at, "garage", "mains", "ID SECRET\n").unwrap();
    store.part = 4;
    (store, shelf)
}

struct Breaks;
impl Read for Breaks {
    fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
        Err(io::Error::other("broken"))
    }
}

#[test]
fn stores_files_of_any_size() {
    let (store, shelf) = store();
    for text in ["", "abc", "abcd", "abcde", "abcdefgh", "abcdefghi"] {
        store.put("a/b", &mut text.as_bytes()).unwrap();
        assert_eq!(store.text("a/b").unwrap().unwrap(), text);
        assert!(shelf.lock().unwrap().parts.is_empty());
    }
    store.remove("a/b").unwrap();
    store.remove("a/b").unwrap();
    assert_eq!(store.text("a/b").unwrap(), None);
    assert!(store.put("../x", &mut &b"x"[..]).is_err());
}

#[test]
fn interrupted_upload_keeps_previous_file() {
    let (store, shelf) = store();
    store.put("a", &mut &b"one"[..]).unwrap();
    for before in ["", "tw", "twotwotwo"] {
        assert!(store
            .put("a", &mut before.as_bytes().chain(Breaks))
            .is_err());
        assert_eq!(store.text("a").unwrap().unwrap(), "one");
        assert!(shelf.lock().unwrap().parts.is_empty());
    }
    shelf.lock().unwrap().spoils = true;
    assert!(store.put("a", &mut &b"twotwotwo"[..]).is_err());
    assert_eq!(store.text("a").unwrap().unwrap(), "one");
    assert!(shelf.lock().unwrap().parts.is_empty());
    shelf.lock().unwrap().cuts = true;
    assert!(store.text("a").is_err());
}

#[test]
fn errors_show_no_key_or_url() {
    // One address refuses connections, and the other one never answers.
    let shut = TcpListener::bind("127.0.0.1:0").unwrap();
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let ports = [&shut, &silent].map(|l| l.local_addr().unwrap().port().to_string());
    drop(shut);
    for port in &ports {
        let at = format!("http://127.0.0.1:{port}");
        let mut store = Store::new(&at, "r", "mains", "MYID MYSECRET").unwrap();
        store.agent = agent(CONNECT, Duration::from_millis(50));
        for e in [
            store.text("a").unwrap_err(),
            store.put("a", &mut &b"x"[..]).unwrap_err(),
            store.list("a").unwrap_err(),
            store.remove("a").unwrap_err(),
        ] {
            let e = format!("{e} {e:?}");
            for no in ["X-Amz", "MYID", "MYSECRET", "http:", port] {
                assert!(!e.contains(no), "{e}");
            }
        }
    }
}

#[test]
fn lists_multiple_pages() {
    let (store, _) = store();
    let all = ["a/1", "a/2", "a/3", "a/4", "a/5", "b/1"];
    for name in all {
        store.put(name, &mut &b"x"[..]).unwrap();
    }
    assert_eq!(store.list("a/").unwrap(), all[..5]);
    assert!(store.list("c/").unwrap().is_empty());
}

#[test]
fn access_denied_is_not_a_missing_file() {
    let (store, shelf) = store();
    for (code, why) in [
        (404, "NoSuchBucket"),
        (403, "AccessDenied"),
        (500, "InternalError"),
    ] {
        let body: &'static str = Box::leak(format!("<Error><Code>{why}</Code></Error>").into());
        shelf.lock().unwrap().refuses = Some((code, body));
        let e = store.text("a").unwrap_err().to_string();
        assert_eq!(e, format!("the store, a: {code} {why}"));
        assert!(store.put("a", &mut &b"abcdef"[..]).is_err());
        assert!(store.list("a").is_err());
        assert!(store.remove("a").is_err());
    }
}

#[test]
fn reports_full_store() {
    let (store, shelf) = store();
    let full = "Forbidden: Bucket size quota is reached, maximum total size of objects for this bucket: 25. The bucket is already 23 bytes, and this object would add 6 bytes.";
    let body = format!("<Error><Code>AccessDenied</Code><Message>{full}</Message><Resource>/mains/a</Resource></Error>");
    let body: &'static str = Box::leak(body.into());
    shelf.lock().unwrap().refuses = Some((403, body));
    let e = store.put("a", &mut &b"abcdef"[..]).unwrap_err().to_string();
    assert_eq!(e, format!("the store, a: 403 AccessDenied: {full}"));
    // On one line, with a limited length.
    let long = format!(
        "<Error><Code>AccessDenied</Code><Message>a\nb{}</Message></Error>",
        "c".repeat(900)
    );
    let long: &'static str = Box::leak(long.into());
    shelf.lock().unwrap().refuses = Some((403, long));
    let e = store.text("a").unwrap_err().to_string();
    assert_eq!(
        e,
        format!("the store, a: 403 AccessDenied: ab{}", "c".repeat(298))
    );
}
