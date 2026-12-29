//! `botq` as it is called, against a stand-in for the API: a socket that has an answer for each connection, and takes a
//! push by git's own receive-pack.

use std::{
    io::{Read, Write},
    net::{Shutdown, TcpListener},
    os::{
        fd::OwnedFd,
        unix::net::{UnixListener, UnixStream},
    },
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
    sync::{Arc, Mutex},
    thread,
};

use botq_contract::door::{plain, read, request, wanted, Ask, Wanted, TROUBLE};
use serde_json::{json, Value};
use tempfile::TempDir;

struct Stand {
    dir: TempDir,
    asked: Arc<Mutex<Vec<Ask>>>,
}

fn serve(mut s: UnixStream, repo: &Path, answers: &Mutex<Vec<String>>, asked: &Mutex<Vec<Ask>>) {
    let mut first = Vec::new();
    let mut b = [0];
    while s.read_exact(&mut b).is_ok() && b != *b"\n" {
        first.push(b[0]);
    }
    let first = String::from_utf8(first).expect("a line of text");
    match wanted(&first, &["toy".into()]) {
        Ok(Wanted::Ask) => {
            let mut all = Vec::new();
            s.read_to_end(&mut all).expect("a request");
            let ask = read(&mut &all[..]).expect("a right request");
            asked.lock().expect("asked").push(ask);
            let answer = answers.lock().expect("answers").remove(0);
            let _ = s.write_all(answer.as_bytes());
        }
        Ok(Wanted::Push(_)) => {
            let end = |s: &UnixStream| Stdio::from(OwnedFd::from(s.try_clone().expect("an end")));
            let mut git = Command::new("git");
            git.arg("receive-pack")
                .arg(repo)
                .stdin(end(&s))
                .stdout(end(&s));
            assert!(git.status().expect("git").success());
        }
        Err(m) => {
            let _ = s.write_all(botq_contract::door::refusal(&m).as_bytes());
        }
    }
    let _ = s.shutdown(Shutdown::Write);
    let _ = s.read_to_end(&mut Vec::new());
}

fn git(at: &Path, args: &[&str]) -> String {
    let who = ["-c", "user.name=t", "-c", "user.email=t@example.com"];
    let out = Command::new("git")
        .arg("-C")
        .arg(at)
        .args(who)
        .args(args)
        .output();
    let out = out.expect("git");
    assert!(
        out.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

impl Stand {
    /// With what it says, a connection each.
    fn new(answers: &[String]) -> Self {
        let dir = TempDir::new().expect("a directory");
        let repo = dir.path().join("pushed.git");
        git(dir.path(), &["init", "-q", "--bare", "pushed.git"]);
        let listener = UnixListener::bind(dir.path().join("door")).expect("a socket");
        let asked = Arc::new(Mutex::new(Vec::new()));
        let (answers, all) = (Mutex::new(answers.to_vec()), asked.clone());
        thread::spawn(move || {
            for s in listener.incoming() {
                serve(s.expect("a connection"), &repo, &answers, &all);
            }
        });
        Stand { dir, asked }
    }

    fn at(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn botq(&self, args: &[&str]) -> Output {
        run(
            &self.at("door").display().to_string(),
            self.dir.path(),
            args,
        )
    }

    fn asked(&self) -> Vec<Value> {
        let asked = std::mem::take(&mut *self.asked.lock().expect("asked"));
        let asked = asked.into_iter().map(|a| {
            let v: Value = serde_json::from_str(&request(a)).expect("JSON");
            v["req"].clone()
        });
        asked.collect()
    }

    /// A checkout with one commit, by its hash.
    fn toy(&self) -> String {
        let toy = self.at("toy");
        std::fs::create_dir(&toy).expect("a directory");
        git(&toy, &["init", "-q"]);
        std::fs::write(toy.join("a"), "a").expect("a file");
        git(&toy, &["add", "."]);
        git(&toy, &["commit", "-qm", "a"]);
        git(&toy, &["rev-parse", "HEAD"])
    }
}

fn run(address: &str, dir: &Path, args: &[&str]) -> Output {
    let mut c = Command::new(env!("CARGO_BIN_EXE_botq"));
    c.args(args).current_dir(dir).env("BOTQ", address);
    c.stdin(Stdio::null()).output().expect("botq runs")
}

fn info(state: &str, more: Value) -> Value {
    let mut j = json!({"r": "job", "id": 7, "where": "rust", "runs": "cargo test", "state": state, "cpu_milli": 1000,
        "memory": 1 << 30, "disk": 1 << 30, "duration_secs": 900, "queued_at": 1000, "started_at": 1010,
        "finished_at": 1044, "exit_code": null});
    let more = more.as_object().expect("fields").clone();
    j.as_object_mut().expect("fields").extend(more);
    j
}

fn line(v: Value) -> String {
    format!("{v}\n")
}

fn log(texts: &[&str], total: u64) -> String {
    let first = total - texts.len() as u64 + 1;
    let lines = (first..).zip(texts);
    let lines: Vec<_> = lines
        .map(|(n, text)| json!({"n": n, "text": text}))
        .collect();
    line(json!({"r": "log", "lines": lines, "total": total, "found": total, "done": true}))
}

fn queued() -> String {
    line(info(
        "queued",
        json!({"r": "queued", "started_at": null, "finished_at": null}),
    ))
}

/// Its exit code, its stdout and its stderr.
fn said(o: &Output) -> (i32, String, String) {
    let text = |b: &[u8]| String::from_utf8(b.to_vec()).expect("text");
    (
        o.status.code().expect("a code"),
        text(&o.stdout),
        text(&o.stderr),
    )
}

#[test]
fn a_job_by_its_name_is_pushed_and_waited_for() {
    let ended = line(info("succeeded", json!({"named": "test", "exit_code": 0})));
    let s = Stand::new(&[queued(), format!("\n\n{ended}"), log(&["one", "two"], 9)]);
    let commit = s.toy();
    // Neither a hook of the checkout's nor its settings have a say.
    let hook = s.at("toy/.git/hooks/pre-push");
    std::fs::create_dir_all(hook.parent().expect("hooks")).expect("a directory");
    std::fs::write(&hook, "#!/bin/sh\nexit 1\n").expect("a hook");
    Command::new("chmod")
        .arg("+x")
        .arg(&hook)
        .status()
        .expect("chmod");
    git(&s.at("toy"), &["config", "push.pushOption", "x"]);
    std::fs::write(s.at("toy/b"), "b").expect("a file");

    let (code, out, err) = said(&s.botq(&[
        "run", "test", "-C", "toy", "--name", "a try", "--issue", "12",
    ]));
    assert_eq!(
        (code, &*out),
        (0, "8: one\n9: two\n7 test in rust: succeeded in 34s\n"),
        "{err}"
    );
    assert!(
        err.contains("1 files here aren't as in the last commit"),
        "{err}"
    );
    assert!(
        err.contains("job 7 cargo test in rust: queued for"),
        "{err}"
    );
    assert!(err.contains("2 lines of 9"), "{err}");
    assert_eq!(
        git(
            &s.at("pushed.git"),
            &["rev-parse", &format!("refs/jobs/{commit}")]
        ),
        commit
    );

    let asked = s.asked();
    assert_eq!(asked[0]["source"], json!({"repo": "toy", "commit": commit}));
    assert_eq!(
        (&asked[0]["job"], &asked[0]["name"], &asked[0]["issue"]),
        (&json!("test"), &json!("a try"), &json!("12"))
    );
    assert_eq!(asked[0]["request"].as_str().map(str::len), Some(24));
    assert_eq!(asked[1], json!({"op": "wait", "id": 7}));
    assert_eq!(
        (&asked[2]["op"], &asked[2]["lines"]),
        (&json!("log"), &json!(20))
    );
}

/// Or the API's git, which has little memory, would have to hold it and the one before it.
#[test]
fn a_large_file_goes_whole() {
    let s = Stand::new(&[queued()]);
    s.toy();
    let toy = s.at("toy");
    git(&s.at("pushed.git"), &["config", "receive.unpackLimit", "1"]);
    let mut large = vec![0; 9 << 20];
    let mut random = std::fs::File::open("/dev/urandom").expect("urandom");
    random.read_exact(&mut large).expect("bytes");
    for last in [1, 2] {
        large.push(last);
        std::fs::write(toy.join("large"), &large).expect("a file");
        git(&toy, &["add", "large"]);
        git(&toy, &["commit", "-qm", "large"]);
    }
    let (code, _, err) = said(&s.botq(&["queue", "test", "-C", "toy"]));
    assert_eq!(code, 0, "{err}");
    let every = "--batch-check=%(objectsize) %(objectsize:disk)";
    let all = git(
        &s.at("pushed.git"),
        &["cat-file", "--batch-all-objects", every],
    );
    let sizes = all.lines().map(|l| l.split_once(' ').expect("two"));
    let large: Vec<_> = sizes.filter(|(size, _)| size.len() > 6).collect();
    assert!(
        large.len() == 2 && large.iter().all(|(_, disk)| disk.len() > 6),
        "{all}"
    );
}

#[test]
fn a_whole_job_needs_no_commit() {
    let s = Stand::new(&[queued()]);
    let job = json!({"where": "text", "ask": {"way": "text", "fields": {"text": "x"}}});
    std::fs::write(s.at("job"), job.to_string()).expect("a file");
    assert_eq!(
        said(&s.botq(&["queue", "--file", "job"])),
        (0, "7\n".into(), "".into())
    );
    let asked = s.asked();
    assert_eq!(
        (&asked[0]["job"]["where"], asked[0].get("source")),
        (&json!("text"), None)
    );

    // What is no job isn't asked for.
    std::fs::write(s.at("job"), r#"{"where": "text", "rnu": ["id"]}"#).expect("a file");
    let (code, _, err) = said(&s.botq(&["queue", "--file", "job"]));
    assert!(
        code == 2 && err.contains("unknown field `rnu`"),
        "{code} {err}"
    );
    assert!(s.asked().is_empty());
}

#[test]
fn it_ends_as_the_job_did() {
    for (state, code, words) in [
        ("failed", 1, "7 cargo test in rust: failed (3) in 34s\n"),
        ("timed_out", 1, "7 cargo test in rust: timed out in 34s\n"),
        ("cancelled", 1, "7 cargo test in rust: cancelled in 34s\n"),
    ] {
        let s = Stand::new(&[line(info(state, json!({"exit_code": 3})))]);
        let got = said(&s.botq(&["wait", "7", "--lines", "0"]));
        assert_eq!(got, (code, words.into(), "".into()));
    }
}

#[test]
fn a_refusal_is_no_failure() {
    let no = |m: &str| line(json!({"r": "error", "message": m}));
    let s = Stand::new(&[no("no job 7"), no("x\u{1b}[31m\u{7}y")]);
    let botq = |args: &[&str]| said(&s.botq(args));
    assert_eq!(
        botq(&["wait", "7"]),
        (2, "".into(), "botq: no job 7\n".into())
    );
    assert_eq!(botq(&["status", "7"]), (2, "".into(), "botq: xy\n".into()));

    s.toy();
    let (code, _, err) = botq(&["queue", "test", "-C", "toy", "--repo", "other"]);
    assert!(
        code == 2 && err.contains("no such repository here; there are: toy"),
        "{code} {err}"
    );
    let (code, _, err) = botq(&["queue", "test", "-C", "toy", "--commit", "none"]);
    assert!(code == 2 && err.contains("has no none"), "{code} {err}");
}

#[test]
fn a_lost_answer_is_asked_for_once_more_as_the_same_job() {
    let job = r#"{"where": "text", "run": ["id"]}"#;
    let trouble = line(json!({"r": "error", "message": format!("{TROUBLE}: the store")}));
    let s = Stand::new(&["".into(), queued(), trouble, r#"{"r": "que"#.into()]);
    std::fs::write(s.at("job"), job).expect("a file");
    assert_eq!(said(&s.botq(&["queue", "--file", "job"])).0, 0);
    let asked = s.asked();
    assert_eq!((asked.len(), &asked[0]), (2, &asked[1]));

    let (code, out, err) = said(&s.botq(&["queue", "--file", "job", "--request", "mine"]));
    assert_eq!((code, &*out), (3, ""), "{err}");
    assert!(
        err.contains("it broke off") && err.contains("--request mine"),
        "{err}"
    );
}

#[test]
fn a_log_in_few_lines_and_a_list() {
    let long = "x".repeat(400);
    let seen = json!({"id": 9, "owner": "bob", "where": "image", "issue": "other work", "state": "running", "since": 1000});
    let jobs = json!({"r": "jobs", "jobs": [info("failed", json!({}))], "others": [seen]});
    let s = Stand::new(&[log(&["a\u{1b}[2J", &long], 2), log(&[&long], 1), line(jobs)]);
    let (code, out, err) = said(&s.botq(&["log", "7", "--from", "1", "--search", "x"]));
    assert_eq!((code, &*err), (0, ""));
    assert_eq!(out, format!("1: a\n2: {} ...\n", &long[..300]));
    let asked = s.asked();
    assert_eq!(
        (&asked[0]["from"], &asked[0]["search"]),
        (&json!(1), &json!("x"))
    );
    assert_eq!(
        said(&s.botq(&["log", "7", "--wide"])).1,
        format!("1: {long}\n")
    );

    let (_, out, _) = said(&s.botq(&["list"]));
    let lines: Vec<_> = out.lines().collect();
    assert_eq!(lines[0], "7 cargo test in rust: failed in 34s");
    assert!(
        lines[1].starts_with("9 bob's other work in image: running for "),
        "{out}"
    );
}

#[test]
fn json_is_the_answer_itself() {
    let ended = info("failed", json!({"exit_code": 3}));
    let s = Stand::new(&[line(ended.clone())]);
    let (code, out, err) = said(&s.botq(&["wait", "7", "--json"]));
    let got: Value = serde_json::from_str(&out).expect("JSON");
    assert_eq!(
        (code, &got["state"], &got["exit_code"]),
        (1, &json!("failed"), &json!(3)),
        "{err}"
    );
}

#[test]
fn by_a_port_and_only_on_this_machine() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a port");
    let at = listener.local_addr().expect("its address").to_string();
    thread::spawn(move || {
        let (mut s, _) = listener.accept().expect("a connection");
        s.read_to_end(&mut Vec::new()).expect("a request");
        s.write_all(line(info("succeeded", json!({}))).as_bytes())
            .expect("an answer");
    });
    let dir = TempDir::new().expect("a directory");
    let (code, out, err) = said(&run(&at, dir.path(), &["status", "7"]));
    assert!(
        code == 0 && out.starts_with("7 cargo test in rust: succeeded in 34s\nruns"),
        "{out}{err}"
    );
    for elsewhere in ["", "192.0.2.1:7447"] {
        let (code, _, err) = said(&run(elsewhere, dir.path(), &["list"]));
        assert!(code == 2 && err.contains("on the loopback"), "{err}");
    }
    // Nobody listens there any more.
    let (code, _, err) = said(&run(&at, dir.path(), &["list"]));
    assert!(
        code == 3 && err.contains("no answer from botq"),
        "{}",
        plain(&err)
    );
}
