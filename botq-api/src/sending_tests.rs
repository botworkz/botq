//! Tests of sending output files, with a minimal sink.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use botq_contract::{
    door::{Answer, Ask, Made, ASK},
    job::Which,
    protocol::{JobInfo, State},
    sink::{At, Get, Put, PutAnswer, Sending},
    JobId,
};
use serde_json::{json, Value};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
};

use crate::tests::{makes, run, until, Place, ROOM};

/// The sha256 of "one".
const ONE: &str = "7692c3ad3540bb803c020b3aee66cd8887123234ea0c6e7143c0add73ff431ed";

#[derive(Default)]
struct Inside {
    /// Close every connection without an answer.
    away: bool,
    puts: Vec<Put>,
    /// The sink's files by checksum. `bob` can't see them.
    files: BTreeMap<String, &'static str>,
}

#[derive(Clone)]
struct Stub {
    port: u16,
    inside: Arc<Mutex<Inside>>,
}

impl Stub {
    async fn new() -> Stub {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let stub = Stub {
            port: listener.local_addr().expect("its address").port(),
            inside: Arc::default(),
        };
        let me = stub.clone();
        tokio::spawn(async move {
            while let Ok((line, _)) = listener.accept().await {
                let me = me.clone();
                tokio::spawn(async move { me.serve(line).await });
            }
        });
        stub
    }

    fn with<T>(&self, f: impl FnOnce(&mut Inside) -> T) -> T {
        f(&mut self.inside.lock().expect("inside"))
    }

    async fn serve(&self, line: TcpStream) -> Option<()> {
        let mut line = BufReader::new(line);
        let (mut asked, mut long) = (String::new(), 0);
        loop {
            let mut head = String::new();
            line.read_line(&mut head).await.ok()?;
            if let Some(n) = head.to_lowercase().strip_prefix("content-length:") {
                long = n.trim().parse().expect("a length");
            }
            match head.trim() {
                "" => break,
                _ if asked.is_empty() => asked = head,
                _ => {}
            }
        }
        let mut body = vec![0; long];
        line.read_exact(&mut body).await.ok()?;
        let away = self.with(|i| i.away);
        let said = match asked.split(' ').nth(1)? {
            _ if away => String::new(),
            "/look" | "/get" => {
                let get: Get = serde_json::from_slice(&body).expect("a get");
                let has = self.with(|i| i.files.get(&get.sha256).copied());
                let has = has.filter(|_| get.owner != "bob");
                match (asked.contains("look"), has) {
                    (true, Some(f)) => json!({"there": f.len()}).to_string(),
                    (true, None) => json!("none").to_string(),
                    (false, f) => f.expect("it was looked at").to_string(),
                }
            }
            "/about" => json!({"sink": 1, "says": "a stub", "gives": true, "fields":
                {"as": {"is": "choice", "of": ["disk"], "optional": true}}})
            .to_string(),
            "/put" => {
                let put: Put = serde_json::from_slice(&body).expect("a put");
                let said = match put.path.as_str() {
                    "never" => PutAnswer::Trouble("not this one".into()),
                    "bad" => PutAnswer::Refused(format!("{} is another file", put.from)),
                    _ => PutAnswer::Done(At {
                        at: format!("sha256/{}", put.sha256),
                        until: Some(2000),
                    }),
                };
                self.with(|i| i.puts.push(put));
                format!("\n\n{}\n", serde_json::to_string(&said).expect("json"))
            }
            other => panic!("{other}"),
        };
        let head = "HTTP/1.1 200 OK\r\nconnection: close\r\n\r\n";
        line.write_all(format!("{head}{said}").as_bytes())
            .await
            .ok()?;
        line.shutdown().await.ok()
    }
}

/// An API with this sink as `there`, which is also the default, and with a sink `other` that alice may not use.
async fn place(name: &str, stub: &Stub, files: &[(&str, &str)]) -> Place {
    let mut p = Place::new(name, ROOM, makes(files)).await;
    let address = format!("http://127.0.0.1:{}", stub.port);
    p.config = json!({"to": "there", "sinks": {
        "there": {"address": address, "usual_most": 5},
        "other": {"address": address, "clients": ["bob"]}}});
    p.start().await;
    p
}

async fn over(p: &Place, id: JobId) -> JobInfo {
    match p.ask("alice", Ask::Wait { id, sent: true }).await {
        Answer::Job(j) => j,
        other => panic!("{other:?}"),
    }
}

async fn made(p: &Place, id: JobId) -> Vec<Made> {
    match p.ask("alice", Ask::Made { id }).await {
        Answer::Made(l) => l.files,
        other => panic!("{other:?}"),
    }
}

fn to(p: &Place, request: &str, to: Value) -> Ask {
    Ask::Queue(p.whole(request, json!({"out": {"files": 9, "to": to}})))
}

#[test]
fn output_is_sent_to_default_sink() {
    run(async {
        let stub = Stub::new().await;
        let mut p = place("sent", &stub, &[("made/a/1", "one"), ("made/2", "two")]).await;
        let id = p.queue(p.whole("request-1", json!({}))).await.id;
        let sent = over(&p, id).await.sent.expect("it goes somewhere");
        assert_eq!((&*sent.to, sent.state), ("there", Sending::Done));
        assert_eq!((sent.files, sent.note), (2, None));
        let check = |files: Vec<Made>| {
            let one = files.iter().find(|m| m.path == "a/1").expect("the file");
            assert_eq!(one.sha256.as_deref(), Some(ONE));
            let at = one.at.as_ref().expect("where it is");
            assert_eq!((&*at.at, at.until), (&*format!("sha256/{ONE}"), Some(2000)));
        };
        check(made(&p, id).await);
        let put = stub.with(|i| i.puts.iter().find(|p| p.path == "a/1").cloned());
        let put = put.expect("it was sent");
        assert_eq!((&*put.sha256, put.size), (ONE, 3));
        assert!(put.from.ends_with("/made/a/1?signed"), "{}", put.from);
        assert_eq!(
            (&*put.by.owner, put.by.job, put.by.hidden),
            ("alice", id, false)
        );
        assert!(put.by.source.is_some_and(|s| s.repo == "kh"));
        // The location is still known after a restart, and nothing is sent twice.
        p.start().await;
        check(made(&p, id).await);
        assert_eq!(stub.with(|i| i.puts.len()), 2);
    });
}

#[test]
fn error_with_one_file_does_not_block_others() {
    run(async {
        let stub = Stub::new().await;
        let files = [("made/never", "one"), ("made/some", "two")];
        let p = place("trouble", &stub, &files).await;
        let id = p.queue(p.job("request-1")).await.id;
        p.wait(id).await;
        for _ in 0..500 {
            if stub.with(|i| i.puts.len()) >= 4 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let puts = stub.with(|i| i.puts.iter().map(|p| p.path.clone()).collect::<Vec<_>>());
        // The file that is already stored isn't sent again.
        assert_eq!(puts[..4], ["never", "some", "never", "never"]);
        let Answer::Job(j) = p.ask("alice", Ask::Status { id }).await else {
            panic!("no status");
        };
        let sent = j.sent.expect("it is sent");
        assert_eq!((sent.state, sent.files), (Sending::Waits, 1));
        assert!(sent.note.expect("why").contains("not this one"));
    });
}

#[test]
fn unavailable_sink_does_not_fail_job() {
    run(async {
        let stub = Stub::new().await;
        let mut p = place("away", &stub, &[("made/1", "one")]).await;
        stub.with(|i| i.away = true);
        let id = p.queue(p.whole("request-1", json!({}))).await.id;
        assert_eq!(p.wait(id).await.state, State::Succeeded);
        let waits = async || {
            let Answer::Job(j) = p.ask("alice", Ask::Status { id }).await else {
                panic!("no job")
            };
            j.sent.expect("it goes somewhere")
        };
        while waits().await.note.is_none() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(waits().await.state, Sending::Waits);
        // Sending resumes after a restart of the API.
        until(|| {
            p.shelf
                .0
                .lock()
                .expect("files")
                .contains_key("jobs/1/record.json")
        })
        .await;
        p.start().await;
        stub.with(|i| i.away = false);
        let sent = over(&p, id).await.sent.expect("it goes somewhere");
        assert_eq!((sent.state, sent.note), (Sending::Done, None));
    });
}

#[test]
fn refused_file_is_reported_and_others_are_sent() {
    run(async {
        let stub = Stub::new().await;
        let files = [
            ("made/bad", "one"),
            ("made/good", "two"),
            ("made/large", "eleven"),
        ];
        let p = place("refused", &stub, &files).await;
        let id = p.queue(p.whole("request-1", json!({}))).await.id;
        let j = over(&p, id).await;
        assert_eq!(j.state, State::Succeeded);
        let sent = j.sent.expect("it goes somewhere");
        assert_eq!((sent.state, sent.files), (Sending::Failed, 1));
        let note = sent.note.expect("why");
        assert!(note.contains("another file, and 1 more"), "{note}");
        assert!(!note.contains("signed"), "{note}");
        // A read-only client can see that it failed, but not the sink's message.
        let Answer::Job(seen) = p.ask("page", Ask::Status { id }).await else {
            panic!("no job")
        };
        let sent = seen.sent.expect("how far it is");
        assert_eq!((sent.state, sent.note), (Sending::Failed, None));
        // A job that names the sink can send a large file.
        assert_eq!(stub.with(|i| i.puts.len()), 2);
        let Answer::Queued(j) = p.ask("alice", to(&p, "request-2", json!("there"))).await else {
            panic!("not queued")
        };
        over(&p, j.id).await;
        let large = |i: &mut Inside| i.puts.iter().any(|p| p.path == "large");
        assert!(stub.with(large));
    });
}

#[test]
fn job_can_choose_sink() {
    run(async {
        let stub = Stub::new().await;
        let mut p = place("named", &stub, &[("made/1", "one")]).await;
        for (n, (v, says)) in [
            (json!("gone"), "there are: there, none"),
            (json!("other"), "there are: there, none"),
            (json!({"there": {"as": "image"}}), "one of: disk"),
            (json!({"there": {"name": "x"}}), "no field"),
        ]
        .into_iter()
        .enumerate()
        {
            let e = p
                .refused("alice", to(&p, &format!("request-bad-{n}"), v))
                .await;
            assert!(e.contains(says), "{e}");
        }
        let ask = to(&p, "request-1", json!("none"));
        let Answer::Queued(j) = p.ask("alice", ask).await else {
            panic!("not queued")
        };
        assert_eq!(over(&p, j.id).await.sent, None);
        // Files of a hidden client aren't sent by default.
        p.hidden = &["alice"];
        p.start().await;
        let id = p.queue(p.whole("request-2", json!({}))).await.id;
        assert_eq!(over(&p, id).await.sent, None);
        assert_eq!(stub.with(|i| i.puts.len()), 0);
        // The last known description is used while the sink is unavailable.
        let named = to(&p, "request-3", json!({"there": {"as": "disk"}}));
        let Answer::Queued(j) = p.ask("alice", named).await else {
            panic!("not queued")
        };
        assert!(over(&p, j.id).await.sent.is_some());
        let put = stub.with(|i| i.puts.pop()).expect("it was sent");
        assert!(put.by.hidden && put.fields["as"] == "disk");
        stub.with(|i| i.away = true);
        let again = p.ask(
            "alice",
            to(&p, "request-4", json!({"there": {"as": "disk"}})),
        );
        assert!(matches!(again.await, Answer::Queued(_)));
    });
}

#[test]
fn job_can_use_file_by_checksum() {
    run(async {
        let stub = Stub::new().await;
        let p = place("kept", &stub, &[]).await;
        let other = "0a".repeat(32);
        stub.with(|i| {
            i.files.insert(ONE.into(), "one");
            // A different file of the same size.
            i.files.insert(other.clone(), "two");
        });
        let uses = |request: &str, uses: Value| p.whole(request, json!({ "uses": uses }));
        let disk = json!({"disk": {"sha256": ONE, "path": "a/disk.img"}, "b": {"sha256": ONE, "from": "there"}});
        let id = p.queue(uses("request-1", disk.clone())).await.id;
        let j = p.wait(id).await;
        assert_eq!(j.state, State::Succeeded);
        let given = p.ship.inside(|i| i.given[&id].clone());
        assert_eq!(given["uses/disk/a/disk.img"], b"one");
        assert_eq!(given["uses/b/file"], b"one");
        // The file's size is added to the disk that the job requested, like the commit's.
        let without = p.queue(p.whole("request-2", json!({}))).await;
        assert_eq!(j.disk, without.disk + 6);
        for (n, (v, says)) in [
            (json!({"a": {"sha256": "0b".repeat(32)}}), "has no file"),
            (
                json!({"a": {"sha256": ONE, "from": "other"}}),
                "no sink other",
            ),
            (json!({"a": {"sha256": "0B"}}), "64 hex"),
        ]
        .into_iter()
        .enumerate()
        {
            let q = uses(&format!("request-bad-{n}"), v);
            let e = p.refused("alice", Ask::Queue(q)).await;
            assert!(e.contains(says), "{e}");
        }
        // The sink decides who may use the file.
        assert!(p.push("bob", "kh").await.status.success());
        let e = p.refused("bob", Ask::Queue(uses("request-3", disk))).await;
        assert!(e.contains("has no file"), "{e}");
        // A file with the wrong checksum never reaches a job.
        let q = uses("request-4", json!({"a": {"sha256": other}}));
        let id = p.queue(q).await.id;
        assert_eq!(p.wait(id).await.state, State::Failed);
        assert!(p.ship.inside(|i| !i.given.contains_key(&id)));
    });
}

#[test]
fn closed_environment_output_is_sent() {
    run(async {
        let stub = Stub::new().await;
        let p = place("closed", &stub, &[("made/it.tar", "one")]).await;
        let asks = |request: &str, out: Value| {
            let mut q = p.whole(request, json!({}));
            q.source = None;
            let job = json!({"where": "shut", "out": out,
                "ask": {"way": "text", "fields": {"text": "a"}}});
            q.job = Which::Whole(serde_json::from_value(job).expect("a job"));
            Ask::Queue(q)
        };
        let more = asks("request-1", json!({"files": 1, "to": "there"}));
        let e = p.refused("alice", more).await;
        assert!(e.contains("out is the operator's"), "{e}");
        let ask = asks("request-2", json!({"to": {"there": {"as": "disk"}}}));
        let Answer::Queued(j) = p.ask("alice", ask).await else {
            panic!("not queued")
        };
        let sent = over(&p, j.id).await.sent.expect("it goes somewhere");
        assert_eq!((sent.state, sent.files), (Sending::Done, 1));
    });
}

/// Clients of version 1 reject the whole answer if the job in it has an unknown field.
#[test]
fn version_1_client_can_parse_answers() {
    run(async {
        let stub = Stub::new().await;
        stub.with(|i| i.files.insert(ONE.into(), "one"));
        let p = place("older", &stub, &[("made/a", "one")]).await;
        let uses = json!({"it": {"sha256": ONE, "from": "there"}});
        let job = json!({"out": {"files": 9, "to": "none"}, "uses": uses});
        let queue = Ask::Queue(p.whole("request-1", job));
        let queue = serde_json::to_value(queue).expect("json");
        let mut id = Value::Null;
        for (op, v) in [
            ("queue", 1),
            ("status", 1),
            ("wait", 1),
            ("queue", 2),
            ("wait", 3),
        ] {
            let req = match op {
                "queue" => queue.clone(),
                _ => json!({"op": op, "id": id}),
            };
            let line = format!("{ASK}\n{}\n", json!({"v": v, "req": req}));
            let said = String::from_utf8(p.raw("alice", line.as_bytes()).await).expect("text");
            let said: Value = serde_json::from_str(said.trim()).expect("one answer");
            assert!(said["id"].is_u64(), "{op} in {v}: {said}");
            id = said["id"].clone();
            assert_eq!(said["runs"], "build disk", "{said}");
            // Only version 1 gets the answer without the full job.
            assert_eq!(said.get("ran").is_some(), v > 1, "{op} in {v}: {said}");
        }
    });
}
