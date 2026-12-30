//! Tests against an in-memory store and registry that share one address. The registry is as strict as the
//! specification: it verifies the digests of blobs, and accepts a manifest only once it has all of its blobs.

use std::{
    collections::BTreeMap,
    convert::Infallible,
    sync::{Arc, Mutex},
    time::Duration,
};

use botq_contract::sink::{About, Put, PutAnswer};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{body::Incoming, server::conn::http1, service::service_fn, Request, Response};
use hyper_util::rt::TokioIo;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;

use crate::{hex, keep::Keeper, serve::serve, tar, Config};

#[derive(Default)]
struct Has {
    /// The file in botq's store.
    file: Bytes,
    /// By REPO@DIGEST. As in a real registry, each repository has its own blobs.
    blobs: BTreeMap<String, Bytes>,
    coming: Vec<(String, Vec<u8>)>,
    /// Redirect uploads to another address.
    elsewhere: bool,
    /// By REPO:TAG.
    images: BTreeMap<String, Bytes>,
    /// The registry answers all requests with this status.
    fails: Option<u16>,
    /// What was transferred: `file`, a `part` of a file, or a `blob`.
    sent: Vec<&'static str>,
    /// The store answers requests for a part with this status and these bytes.
    parts: Option<(u16, Bytes)>,
    /// The delay before the store returns a file.
    slow: Duration,
}

type All = Arc<Mutex<Has>>;

fn sum(b: &[u8]) -> String {
    hex(Sha256::digest(b))
}

async fn answer(all: All, r: Request<Incoming>) -> Response<Full<Bytes>> {
    let (method, uri) = (r.method().to_string(), r.uri().clone());
    let accept = r.headers().get("accept").and_then(|v| v.to_str().ok());
    let knows = accept.is_some_and(|a| a.contains("vnd.oci.image.manifest.v1+json"));
    let range = r.headers().get("range").and_then(|v| v.to_str().ok());
    let range = range.map(|r| {
        let (from, to) = r.strip_prefix("bytes=")?.split_once('-')?;
        Some(from.parse::<usize>().ok()?..=to.parse::<usize>().ok()?)
    });
    let body = r.into_body().collect().await.map(|b| b.to_bytes());
    let slow = all.lock().expect("the lock").slow;
    if uri.path() == "/file" {
        tokio::time::sleep(slow).await;
    }
    let mut has = all.lock().expect("the lock");
    let says = |code: u16, body: Bytes| {
        let r = Response::builder().status(code);
        r.body(Full::new(body)).expect("an answer")
    };
    if uri.path() == "/file" {
        let Some(range) = range else {
            has.sent.push("file");
            return says(200, has.file.clone());
        };
        has.sent.push("part");
        let range = range.expect("a range");
        let of = format!("bytes {}-{}/{}", range.start(), range.end(), has.file.len());
        let part = has.file.slice(range);
        let (code, part) = has.parts.clone().unwrap_or((206, part));
        let r = Response::builder().status(code).header("Content-Range", of);
        return r.body(Full::new(part)).expect("an answer");
    }
    if uri.path() == "/elsewhere" {
        let r = Response::builder().status(302).header("Location", "/file");
        return r.body(Full::default()).expect("an answer");
    }
    if let Some(code) = has.fails {
        return says(code, Bytes::new());
    }
    // The body was cut off.
    let Ok(body) = body else {
        return says(400, Bytes::new());
    };
    let elsewhere = has.elsewhere;
    let on = |n: usize| {
        let r = Response::builder().status(202);
        let to = if elsewhere { "http://127.0.0.1:1" } else { "" };
        let r = r.header("Location", format!("{to}/v2/up/{n}?state=x"));
        r.body(Full::default()).expect("an answer")
    };
    let path = uri.path().to_string();
    if let Some(repo) = path[4..].strip_suffix("/blobs/uploads/") {
        has.coming.push((repo.into(), Vec::new()));
        return on(has.coming.len() - 1);
    }
    if let Some(n) = path.strip_prefix("/v2/up/") {
        let n: usize = n.parse().expect("a number");
        has.coming[n].1.extend_from_slice(&body);
        if method == "PATCH" {
            return on(n);
        }
        let (repo, blob) = std::mem::take(&mut has.coming[n]);
        let blob = Bytes::from(blob);
        let said = uri.query().and_then(|q| q.split("digest=").nth(1));
        let said = said.expect("a digest").replace("%3A", ":");
        let is = format!("sha256:{}", sum(&blob));
        if said != is {
            return says(400, Bytes::new());
        }
        has.sent.push("blob");
        has.blobs.insert(format!("{repo}@{is}"), blob);
        return says(201, Bytes::new());
    }
    if let Some((repo, digest)) = path[4..].split_once("/blobs/") {
        return match has.blobs.get(&format!("{repo}@{digest}")) {
            Some(b) => says(200, b.clone()),
            None => says(404, Bytes::new()),
        };
    }
    if let Some((repo, tag)) = path[4..].split_once("/manifests/") {
        if method != "PUT" {
            // This is what the distribution registry does.
            if !knows {
                return says(404, Bytes::new());
            }
            let mut own = has
                .images
                .iter()
                .filter(|(n, _)| n.starts_with(&format!("{repo}:")));
            let is = |n: &str, b: &[u8]| {
                n.ends_with(&format!(":{tag}")) || format!("sha256:{}", sum(b)) == tag
            };
            return match own.find(|(n, b)| is(n, b)) {
                Some((_, b)) => says(200, b.clone()),
                None => says(404, Bytes::new()),
            };
        }
        let m: Value = serde_json::from_slice(&body).expect("json");
        let layers = m["layers"].as_array().expect("layers").iter();
        let whole = layers.chain([&m["config"]]).all(|b| {
            let blob = b["digest"].as_str().expect("a digest");
            let blob = has.blobs.get(&format!("{repo}@{blob}"));
            blob.is_some_and(|blob| b["size"] == blob.len())
        });
        if !whole {
            return says(400, Bytes::new());
        }
        has.images.insert(format!("{repo}:{tag}"), body);
        return says(201, Bytes::new());
    }
    let repo = path[4..].strip_suffix("/tags/list").expect("a call");
    let own = |n: &String| Some(n.strip_prefix(repo)?.strip_prefix(':')?.to_string());
    let tags: Vec<_> = has.images.keys().filter_map(own).collect();
    match tags.is_empty() {
        true => says(404, Bytes::new()),
        false => says(200, json!({"name": repo, "tags": tags}).to_string().into()),
    }
}

async fn start(each: Option<u64>) -> (All, Keeper, String) {
    let all = All::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
    let at = format!("http://{}", listener.local_addr().expect("an address"));
    let of = all.clone();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let of = of.clone();
            let service = service_fn(move |r| {
                let of = of.clone();
                async move { Ok::<_, Infallible>(answer(of, r).await) }
            });
            tokio::spawn(http1::Builder::new().serve_connection(TokioIo::new(stream), service));
        }
    });
    let config = Config {
        address: at.clone(),
        store: at.clone(),
        name: "registry.example:5000".into(),
        each,
        architecture: "amd64".into(),
    };
    (all, Keeper::new(config).expect("a keeper"), at)
}

fn put(all: &All, at: &str, file: Vec<u8>, path: &str, job: u64, how: &str) -> Put {
    let p = json!({"sha256": sum(&file), "size": file.len(), "path": path, "from": format!("{at}/file"),
        "by": {"owner": "alice", "job": job}, "fields": {"as": how}});
    all.lock().expect("the lock").file = file.into();
    serde_json::from_value(p).expect("a put")
}

fn why(said: PutAnswer) -> String {
    match said {
        PutAnswer::Done(at) => panic!("done: {}", at.at),
        PutAnswer::Refused(why) => format!("refused: {why}"),
        PutAnswer::Trouble(why) => format!("trouble: {why}"),
    }
}

/// A file in an archive: a tar without the end marker.
fn entry(name: &str, bytes: &[u8]) -> Vec<u8> {
    let (mut all, after) = tar::around(name, bytes.len() as u64);
    all.extend_from_slice(bytes);
    all.extend_from_slice(&after[..after.len() - 1024]);
    all
}

/// An image archive and the image's digest. As with BuildKit, the layer comes first and index.json last.
fn archive(layer: &[u8]) -> (Vec<u8>, String) {
    changed(layer, |_| {}, |_| {})
}

const OCI: &str = "application/vnd.oci.image";

/// An image archive with changes to its manifest and its index.
fn changed(
    layer: &[u8],
    manifests: impl Fn(&mut Value),
    indexes: impl Fn(&mut Value),
) -> (Vec<u8>, String) {
    let blob = |b: &[u8]| entry(&format!("blobs/sha256/{}", sum(b)), b);
    let config = b"{}";
    let of = |b: &[u8], kind: &str| json!({"mediaType": format!("{OCI}.{kind}"), "digest": format!("sha256:{}", sum(b)), "size": b.len()});
    let mut manifest = json!({"schemaVersion": 2, "mediaType": format!("{OCI}.manifest.v1+json"), "config": of(config, "config.v1+json"),
        "layers": [of(layer, "layer.v1.tar")]});
    manifests(&mut manifest);
    let manifest = manifest.to_string();
    let digest = format!("sha256:{}", sum(manifest.as_bytes()));
    let mut index =
        json!({"manifests": [{"digest": digest, "mediaType": format!("{OCI}.manifest.v1+json")}]});
    indexes(&mut index);
    let all = [
        blob(layer),
        blob(config),
        entry("oci-layout", b"{}"),
        blob(manifest.as_bytes()),
        entry("index.json", index.to_string().as_bytes()),
        vec![0; 1024],
    ];
    (all.concat(), digest)
}

#[tokio::test]
async fn disk_is_stored_as_single_file_image() {
    let (all, keeper, at) = start(None).await;
    let disk: Vec<u8> = (0..3_000_001u32).map(|n| (n % 251) as u8).collect();
    let p = put(&all, &at, disk.clone(), "build/base.qcow2", 12, "disk");
    let PutAnswer::Done(done) = keeper.put(&p).await else {
        panic!("not kept");
    };
    let has = all.lock().expect("the lock");
    let mut images = has.images.iter().filter(|(n, _)| !n.ends_with("-by"));
    let (name, manifest) = images.next().expect("an image");
    assert!(
        name.starts_with("jobs/alice:12-") && name.ends_with("-3m"),
        "{name}"
    );
    assert_eq!(
        done.at,
        format!("registry.example:5000/jobs/alice@sha256:{}", sum(manifest))
    );
    assert_eq!(done.until, None);
    let m: Value = serde_json::from_slice(manifest).expect("json");
    let blob = |d: &Value| &has.blobs[&format!("jobs/alice@{}", d.as_str().expect("a digest"))];
    let layer = blob(&m["layers"][0]["digest"]);
    let head = tar::head(&layer[..512]).expect("a head").expect("a file");
    assert_eq!(
        (head.name.as_str(), head.size),
        ("base.qcow2", disk.len() as u64)
    );
    assert!(layer[512..512 + disk.len()] == disk[..]);
    let config = blob(&m["config"]["digest"]);
    let config: Value = serde_json::from_slice(config).expect("json");
    assert_eq!(config["rootfs"]["diff_ids"][0], m["layers"][0]["digest"]);
}

#[tokio::test]
async fn archive_is_stored_as_its_image() {
    let (all, keeper, at) = start(None).await;
    // More than is held in memory.
    let layer = vec![7; 2_500_000];
    let (tar, digest) = archive(&layer);
    let p = put(&all, &at, tar, "image.tar", 3, "image");
    let PutAnswer::Done(done) = keeper.put(&p).await else {
        panic!("not kept");
    };
    assert_eq!(
        done.at,
        format!("registry.example:5000/jobs/alice@{digest}")
    );
}

#[tokio::test]
async fn invalid_files_are_not_stored() {
    let (all, keeper, at) = start(None).await;
    let refuses = async |file: Vec<u8>, how: &str, says: &str| {
        let p = put(&all, &at, file, "a", 1, how);
        let said = why(keeper.put(&p).await);
        assert!(said.starts_with("refused") && said.contains(says), "{said}");
    };
    let (good, _) = archive(b"layer");
    refuses(vec![31; 2000], "image", "no tar").await;
    refuses(vec![0; 1024], "image", "no index.json").await;
    refuses(good[..good.len() - 1300].to_vec(), "image", "breaks off").await;
    // The layer doesn't match the digest in its name.
    let mut other = good.clone();
    other[512] = b'L';
    refuses(other, "image", "another file").await;
    // Invalid numbers in the fields for the size and the header's checksum, and a size that exceeds the archive.
    for at in [124, 148] {
        let mut other = good.clone();
        other[at..at + 8].fill(0);
        other[at] = 0x80;
        refuses(other, "image", "archive").await;
    }
    let (mut long, _) = tar::around(&format!("blobs/sha256/{}", "0".repeat(64)), u64::MAX);
    long.resize(5000, 0);
    refuses(long, "image", "breaks off").await;
    // The layer is missing.
    refuses(good[1024..].to_vec(), "image", "isn't in its archive").await;
    // Manifests that the registry might accept, and that would make a node download something from elsewhere.
    type Change = fn(&mut Value);
    let manifests: [(Change, &str); 13] = [
        (|m| m["mediaType"] = Value::Null, "its manifest"),
        (
            |m| drop(m.as_object_mut().expect("one").remove("mediaType")),
            "mediaType",
        ),
        (|m| m["artifactType"] = json!("a/b"), "artifactType"),
        (
            |m| m["layers"][0]["urls"] = json!(["http://192.0.2.1/x"]),
            "urls",
        ),
        (|m| m["layers"][0]["data"] = json!("eA=="), "data"),
        (|m| m["subject"] = m["config"].clone(), "subject"),
        (
            |m| m["layers"][0]["size"] = json!(4),
            "isn't in its archive",
        ),
        (
            |m| m["config"]["size"] = Value::Null,
            "isn't in its archive",
        ),
        (
            |m| {
                m["layers"][0]["mediaType"] =
                    json!("application/vnd.oci.image.layer.nondistributable.v1.tar")
            },
            "isn't taken",
        ),
        (|m| m["layers"] = json!([]), "no layers"),
        (|m| m["schemaVersion"] = json!(1), "another kind"),
        (
            |m| m["mediaType"] = json!("application/vnd.oci.image.index.v1+json"),
            "another kind",
        ),
        (
            |m| m["annotations"] = json!({"a": "b".repeat(1 << 20)}),
            "too large",
        ),
    ];
    for (change, says) in manifests {
        refuses(changed(b"layer", change, |_| {}).0, "image", says).await;
    }
    let indexes: [(Change, &str); 5] = [
        (
            |i| i["manifests"] = json!([i["manifests"][0], i["manifests"][0]]),
            "one image",
        ),
        (|i| i["manifests"] = json!([]), "one image"),
        (
            |i| i["manifests"][0]["mediaType"] = json!("application/vnd.oci.image.index.v1+json"),
            "one platform",
        ),
        (
            |i| i["manifests"][0]["digest"] = json!("sha512:00"),
            "hasn't the image",
        ),
        (
            |i| i["manifests"][0]["digest"] = json!(format!("sha256:{}", "0".repeat(64))),
            "hasn't the image",
        ),
    ];
    for (change, says) in indexes {
        refuses(changed(b"layer", |_| {}, change).0, "image", says).await;
    }
    assert!(
        all.lock().expect("the lock").blobs.is_empty(),
        "what is refused leaves nothing there"
    );
    refuses(vec![1], "tar", "one of").await;

    for how in ["disk", "image"] {
        let mut p = put(&all, &at, good.clone(), "a", 1, how);
        p.sha256 = "0".repeat(64);
        let said = why(keeper.put(&p).await);
        assert!(said.contains("its sum isn't what was said"), "{said}");
        let mut p = put(&all, &at, good.clone(), "a", 1, how);
        p.size += 1;
        let said = why(keeper.put(&p).await);
        assert!(
            said.contains("broke off") && said.starts_with("trouble"),
            "{said}"
        );
        p.size -= 2;
        let said = why(keeper.put(&p).await);
        assert!(said.contains("longer than was said"), "{said}");
        p.size = u64::MAX;
        assert!(why(keeper.put(&p).await).contains("as large as that"));
        for other in [
            &at.replace("127.0.0.1", "localhost"),
            &at.replace("http:", "https:"),
            &at.replace("http://", "http://a@"),
            &at.replace("http://", "http://:b@"),
            "http://127.0.0.1:1",
            "file:///etc",
        ] {
            let mut p = put(&all, &at, good.clone(), "a", 1, how);
            p.from = format!("{other}/file");
            let said = why(keeper.put(&p).await);
            assert!(
                said.starts_with("refused") && said.contains("no address"),
                "{said}"
            );
        }
        let mut p = put(&all, &at, good.clone(), "a", 1, how);
        p.from = format!("{at}/elsewhere");
        let said = why(keeper.put(&p).await);
        assert!(said.contains("answers 302"), "{said}");
    }
    for name in ["..", "a/.", "a/", "a\nb"] {
        let p = put(&all, &at, good.clone(), name, 1, "disk");
        assert!(why(keeper.put(&p).await).starts_with("refused"), "{name}");
    }
    let mut p = put(&all, &at, good, "a", 1, "disk");
    p.by.hidden = true;
    assert!(why(keeper.put(&p).await).contains("aren't to be seen"));
    p.by.hidden = false;
    p.by.owner = "../b".into();
    assert!(why(keeper.put(&p).await).starts_with("refused"));
    assert!(all.lock().expect("the lock").images.is_empty());
}

#[tokio::test]
async fn client_limit_is_enforced() {
    let (all, keeper, at) = start(Some(5 << 20)).await;
    let three = vec![1; 3 << 20];
    let p = put(&all, &at, three.clone(), "a", 1, "disk");
    // A file that is sent twice counts once.
    for _ in 0..2 {
        assert!(matches!(keeper.put(&p).await, PutAnswer::Done(_)));
    }
    let said = why(keeper
        .put(&put(&all, &at, three.clone(), "a", 2, "disk"))
        .await);
    assert!(said.contains("you have 3 MiB here, this has 3"), "{said}");
    let mut p = put(&all, &at, three, "a", 2, "disk");
    p.by.owner = "bob".into();
    assert!(matches!(keeper.put(&p).await, PutAnswer::Done(_)));
}

#[tokio::test]
async fn registry_error_is_temporary() {
    let (all, keeper, at) = start(None).await;
    let p = put(&all, &at, vec![1; 5000], "a", 1, "disk");
    all.lock().expect("the lock").fails = Some(503);
    let said = why(keeper.put(&p).await);
    assert!(
        said.starts_with("trouble") && said.contains("503"),
        "{said}"
    );
    all.lock().expect("the lock").fails = None;
    assert!(matches!(keeper.put(&p).await, PutAnswer::Done(_)));
}

#[tokio::test]
async fn existing_blobs_are_not_sent_again() {
    let (all, keeper, at) = start(None).await;
    let (tar, digest) = archive(&vec![7; 2_500_000]);
    for how in ["image", "disk"] {
        let p = put(&all, &at, tar.clone(), "a/image.tar", 3, how);
        let PutAnswer::Done(first) = keeper.put(&p).await else {
            panic!("not kept");
        };
        // If the answer was lost, the image is found without reading the file.
        all.lock().expect("the lock").sent.clear();
        let PutAnswer::Done(again) = keeper.put(&p).await else {
            panic!("not kept");
        };
        assert_eq!(first.at, again.at);
        assert!(all.lock().expect("the lock").sent.is_empty());
    }
    let has = all.lock().expect("the lock").images.clone();
    let (_, by) = has
        .iter()
        .find(|(n, _)| n.ends_with("-by"))
        .expect("a record");
    let by: Value = serde_json::from_slice(by).expect("json");
    let by = by["annotations"]["application/vnd.botq.made.v1"].as_str();
    let by: Value = serde_json::from_str(by.expect("a text")).expect("json");
    assert_eq!((&by["owner"], &by["job"]), (&json!("alice"), &json!(3)));
    assert_eq!(
        (&by["path"], &by["as"]),
        (&json!("a/image.tar"), &json!("disk"))
    );
    assert_eq!(
        (&by["size"], &by["sha256"]),
        (&json!(tar.len()), &json!(sum(&tar)))
    );
    assert!(by["sent"].as_u64() > Some(1_700_000_000));

    // If a try ended before the image was complete, its blobs are there and only the file is read again.
    {
        let mut has = all.lock().expect("the lock");
        has.images.clear();
        has.sent.clear();
    }
    let p = put(&all, &at, tar, "a/image.tar", 3, "image");
    let PutAnswer::Done(done) = keeper.put(&p).await else {
        panic!("not kept");
    };
    assert!(done.at.ends_with(&digest));
    // The part is the manifest, and the only blob belongs to the record.
    assert_eq!(all.lock().expect("the lock").sent, ["file", "part", "blob"]);
    // The image is gone, but its record isn't.
    {
        let mut has = all.lock().expect("the lock");
        has.images.retain(|n, _| n.ends_with("-by"));
        assert!(!has.images.is_empty());
    }
    let PutAnswer::Done(done) = keeper.put(&p).await else {
        panic!("not kept");
    };
    assert!(done.at.ends_with(&digest));
    // Another client's image is stored in its own repository, even if the same blobs exist elsewhere.
    let mut bobs = p;
    bobs.by.owner = "bob".into();
    assert!(matches!(keeper.put(&bobs).await, PutAnswer::Done(_)));
    let has = all.lock().expect("the lock");
    let of = |owner: &str| has.blobs.keys().filter(|n| n.starts_with(owner)).count();
    assert!(of("jobs/bob@") == 2 && of("jobs/alice@") > 2);
}

#[tokio::test]
async fn reads_size_from_extended_header() {
    let (all, keeper, at) = start(None).await;
    let (tar, digest) = archive(b"layer");
    // Go's tar does this from 8 GiB on: the size is 0 in the header, and correct in the extended header before it.
    let mut more = entry("PaxHeaders.0/x", b"10 size=5\n");
    more[156] = b'x';
    let mut all_of_it = tar.clone();
    all_of_it[124..136].copy_from_slice(b"00000000000\0");
    for head in [&mut more, &mut all_of_it] {
        head[148..156].fill(b' ');
        let sum: u32 = head[..512].iter().map(|b| u32::from(*b)).sum();
        head[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
    }
    let p = put(&all, &at, [more, all_of_it].concat(), "a", 1, "image");
    let PutAnswer::Done(done) = keeper.put(&p).await else {
        panic!("not kept");
    };
    assert!(done.at.ends_with(&digest));
}

#[tokio::test]
async fn wrong_part_from_store_is_detected() {
    let (all, keeper, at) = start(None).await;
    let (tar, digest) = archive(b"layer");
    let p = put(&all, &at, tar.clone(), "a", 1, "image");
    // The whole file instead of a part, a longer part, and a part with the right length but other contents.

    for (parts, says) in [
        ((200, Bytes::from(tar)), "answers 200"),
        ((206, Bytes::from(vec![1; 5])), "broke off"),
        ((206, Bytes::from(vec![1; 5000])), "longer"),
    ] {
        all.lock().expect("the lock").parts = Some(parts);
        let said = why(keeper.put(&p).await);
        assert!(said.contains(says), "{said}");
        assert!(all.lock().expect("the lock").blobs.is_empty());
    }
    all.lock().expect("the lock").parts = None;
    let PutAnswer::Done(done) = keeper.put(&p).await else {
        panic!("not kept");
    };
    assert!(done.at.ends_with(&digest));
}

#[tokio::test]
async fn archive_with_too_many_files_is_refused() {
    let (all, keeper, at) = start(None).await;
    let many = entry("a", b"").repeat(10_001);
    let said = why(keeper.put(&put(&all, &at, many, "a", 1, "image")).await);
    assert!(said.contains("more than 10000 files"), "{said}");
}

#[test]
fn store_address_has_no_path() {
    for (store, right) in [
        ("http://a:1", true),
        ("http://a:1/b", false),
        ("http://a:1/?b", false),
        ("https://a:1", false),
        ("a:1", false),
    ] {
        let config = Config {
            address: "http://127.0.0.1:1".into(),
            store: store.into(),
            name: "r:1".into(),
            each: None,
            architecture: "amd64".into(),
        };
        assert_eq!(Keeper::new(config).is_ok(), right, "{store}");
    }
}

#[tokio::test]
async fn empty_files_count_towards_limit() {
    let (all, keeper, at) = start(Some(2 << 20)).await;
    for job in 1..=2 {
        let p = put(&all, &at, Vec::new(), "a", job, "disk");
        assert!(matches!(keeper.put(&p).await, PutAnswer::Done(_)));
    }
    let said = why(keeper
        .put(&put(&all, &at, Vec::new(), "a", 3, "disk"))
        .await);
    assert!(said.contains("you have 2 MiB here"), "{said}");
}

#[tokio::test]
async fn upload_redirect_to_other_host_is_refused() {
    let (all, keeper, at) = start(None).await;
    all.lock().expect("the lock").elsewhere = true;
    let said = why(keeper
        .put(&put(&all, &at, vec![1; 5000], "a", 1, "disk"))
        .await);
    assert!(
        said.starts_with("trouble") && said.contains("sends elsewhere"),
        "{said}"
    );
}

#[tokio::test]
async fn concurrent_files_respect_client_limit() {
    let (all, keeper, at) = start(Some(5 << 20)).await;
    all.lock().expect("the lock").slow = Duration::from_millis(500);
    let of = |job| put(&all, &at, vec![1; 3 << 20], "a", job, "disk");
    let mut bobs = of(3);
    bobs.by.owner = "bob".into();
    let (one, same, two, bobs) = (of(1), of(1), of(2), bobs);
    let (one, same, two, bobs) = tokio::join!(
        keeper.put(&one),
        keeper.put(&same),
        keeper.put(&two),
        keeper.put(&bobs)
    );
    let said = [&one, &same, &two, &bobs].map(|s| matches!(s, PutAnswer::Done(_)));
    assert_eq!(
        said,
        [true, false, false, true],
        "{one:?} {same:?} {two:?} {bobs:?}"
    );
    assert!(why(same).starts_with("trouble: it is on its way already"));
    // This is temporary, because the first file may still fail.
    assert!(why(two).starts_with("trouble: another of yours"));
}

#[tokio::test]
async fn serves_interface_over_http() {
    let (all, keeper, at) = start(None).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
    let own = format!("http://{}", listener.local_addr().expect("an address"));
    tokio::spawn(serve(Arc::new(keeper), listener));
    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("a client");
    let about = client
        .get(format!("{own}/about"))
        .send()
        .await
        .expect("an answer");
    let about: About = serde_json::from_slice(&about.bytes().await.expect("all")).expect("json");
    assert!(!about.gives && about.fields.contains_key("as"));

    all.lock().expect("the lock").slow = Duration::from_millis(100);
    let p = put(&all, &at, vec![1; 5000], "a", 1, "disk");
    let ask = |path: &str, body: Vec<u8>| client.post(format!("{own}{path}")).body(body);
    let text = serde_json::to_vec(&p).expect("json");
    let r = ask("/put", text.clone()).send().await.expect("an answer");
    let lines = String::from_utf8(r.bytes().await.expect("all").to_vec()).expect("text");
    let last = lines.lines().last().expect("a line");
    let said: PutAnswer = serde_json::from_str(last).expect("an answer");
    assert!(matches!(said, PutAnswer::Done(_)), "{lines}");
    // There are empty lines before the answer.
    assert!(lines.starts_with('\n'), "{lines}");
    for (path, body, code) in [
        ("/put", b"{}".to_vec(), 400),
        ("/put", vec![b' '; 300 << 10], 400),
        ("/look", text.clone(), 404),
        ("/get", text, 404),
        ("/about", vec![], 405),
        ("/other", vec![], 404),
    ] {
        let r = ask(path, body).send().await.expect("an answer");
        assert_eq!(r.status().as_u16(), code, "{path}");
    }
}
