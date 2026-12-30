//! Tests the `botq` command against a mock API: a Unix socket that returns one prepared response per connection, and
//! accepts pushes with `git receive-pack`.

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
            let ask = read(&mut &all[..]).expect("a right request").req;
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
    /// Starts a mock API with these responses, one per connection.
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

    /// Creates a checkout with one commit, and returns the commit's hash.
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

/// Returns the exit code, stdout and stderr.
fn said(o: &Output) -> (i32, String, String) {
    let text = |b: &[u8]| String::from_utf8(b.to_vec()).expect("text");
    (
        o.status.code().expect("a code"),
        text(&o.stdout),
        text(&o.stderr),
    )
}

#[test]
fn run_pushes_the_commit_and_waits_for_the_job() {
    let ended = line(info("succeeded", json!({"named": "test", "exit_code": 0})));
    let runs = json!({"named": "test", "finished_at": null});
    let s = Stand::new(&[
        queued(),
        line(info("running", runs)),
        format!("\n\n{ended}"),
        log(&["two"], 9),
    ]);
    let commit = s.toy();
    // The checkout's hooks and push settings must be ignored.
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
        (0, "9: two\n7 test in rust: succeeded in 34s\n"),
        "{err}"
    );
    assert!(err.contains("uncommitted changes in 1 file(s)"), "{err}");
    assert!(
        err.contains("job 7 cargo test in rust: queued for"),
        "{err}"
    );
    assert!(err.contains("job 7 test in rust: running for"), "{err}");
    assert!(err.contains("1 of 9 lines"), "{err}");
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
    assert_eq!(asked[2], json!({"op": "wait", "id": 7, "sent": false}));
    assert_eq!(
        (&asked[3]["op"], &asked[3]["lines"]),
        (&json!("log"), &json!(1))
    );
}

#[test]
fn push_prints_the_repository_and_the_full_hash() {
    let s = Stand::new(&[]);
    let commit = s.toy();
    let pushed = || {
        let refs = format!("refs/jobs/{commit}");
        git(
            &s.at("pushed.git"),
            &["for-each-ref", "--format=%(objectname)", &refs],
        )
    };
    assert_eq!(pushed(), "");
    let (code, out, err) = said(&s.botq(&["push", "-C", "toy"]));
    assert_eq!((code, &*out, &*err), (0, &*format!("toy {commit}\n"), ""));
    assert_eq!(pushed(), commit);

    // A short hash is printed in full, and uncommitted changes are only a warning.
    std::fs::write(s.at("toy/b"), "b").expect("a file");
    let (code, out, err) = said(&s.botq(&["push", &commit[..8], "-C", "toy", "--json"]));
    let got: Value = serde_json::from_str(&out).expect("JSON");
    assert_eq!((code, got), (0, json!({"repo": "toy", "commit": commit})));
    assert!(err.contains("uncommitted changes in 1 file(s)"), "{err}");

    let (code, out, err) = said(&s.botq(&["push", "none", "-C", "toy"]));
    assert_eq!((code, &*out), (2, ""));
    assert!(err.contains("has no commit none\n"), "{err}");
    // No job was queued.
    assert!(s.asked().is_empty());
}

/// Large files must not be sent as deltas: the API's git has limited memory, and would have to hold two versions at
/// once.
#[test]
fn large_files_are_not_sent_as_deltas() {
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
fn a_job_definition_needs_no_commit() {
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

    // An invalid job definition is rejected without a request.
    std::fs::write(s.at("job"), r#"{"where": "text", "rnu": ["id"]}"#).expect("a file");
    let (code, _, err) = said(&s.botq(&["queue", "--file", "job"]));
    assert!(
        code == 2 && err.contains("unknown field `rnu`"),
        "{code} {err}"
    );
    assert!(s.asked().is_empty());
}

#[test]
fn exit_code_is_that_of_the_job() {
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
fn a_failed_job_shows_more_of_its_log() {
    let failed = line(info("failed", json!({"exit_code": 3})));
    let s = Stand::new(&[failed, log(&["one", "two"], 2)]);
    let (code, out, err) = said(&s.botq(&["wait", "7"]));
    assert!(
        code == 1 && out.starts_with("1: one\n2: two\n"),
        "{out}{err}"
    );
    assert_eq!(s.asked()[1]["lines"], json!(20));
}

#[test]
fn empty_results_are_reported() {
    let none = |total: u64, done: bool| {
        line(json!({"r": "log", "lines": [], "total": total, "found": 0, "done": done}))
    };
    let s = Stand::new(&[
        line(json!({"r": "jobs", "jobs": [], "others": []})),
        none(53, true),
        none(0, false),
        made(&[]),
    ]);
    let botq = |args: &[&str]| said(&s.botq(args));
    let only = |words: &str| (0, String::new(), format!("botq: {words}\n"));
    assert_eq!(botq(&["list"]), only("no jobs"));
    assert_eq!(
        botq(&["log", "7", "--search", "x"]),
        only("none of the 53 lines match")
    );
    assert_eq!(botq(&["log", "7"]), only("the log is empty so far"));
    assert_eq!(botq(&["files", "7"]), only("no files"));
}

#[test]
fn a_refused_request_has_its_own_exit_code() {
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
        code == 2 && err.contains("no such repository here"),
        "{code} {err}"
    );
    let (code, _, err) = botq(&["queue", "test", "-C", "toy", "--commit", "none"]);
    assert!(
        code == 2 && err.contains("has no commit none\n"),
        "{code} {err}"
    );
}

#[test]
fn a_lost_response_is_retried_with_the_same_request_id() {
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
        err.contains("connection closed") && err.contains("--request mine"),
        "{err}"
    );
}

#[test]
fn log_and_list_are_short() {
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

fn made(paths: &[&str]) -> String {
    let files: Vec<_> = paths
        .iter()
        .map(|p| json!({"path": p, "size": 5}))
        .collect();
    line(json!({"r": "made", "files": files, "more": false}))
}

fn file(size: u64, bytes: &str) -> String {
    format!("{}{bytes}", line(json!({"r": "file", "size": size})))
}

#[test]
fn get_never_leaves_an_incomplete_file() {
    let one = || made(&["disk/a"]);
    let s = Stand::new(&[
        one(),
        file(5, "a\nb\n\n"),
        one(),
        file(5, "abc"),
        file(2, "xy"),
        file(0, ""),
    ]);
    let get = |args: &[&str]| said(&s.botq(&[&["get", "7"], args].concat()));
    let here = || {
        let names = std::fs::read_dir(s.dir.path()).expect("a directory");
        let mut names: Vec<_> = names.map(|n| n.expect("a name").file_name()).collect();
        names.sort();
        names
    };
    let before = here();
    assert_eq!(get(&[]), (0, "5 B  a\n".into(), "".into()));
    assert_eq!(std::fs::read_to_string(s.at("a")).expect("it"), "a\nb\n\n");
    assert_eq!(here().len(), before.len() + 1);
    let fetch = json!({"op": "fetch", "id": 7, "path": "disk/a"});
    assert_eq!(s.asked(), [json!({"op": "made", "id": 7}), fetch]);

    // An existing file is not overwritten.
    let (code, _, err) = get(&["disk/a", "--to", "."]);
    assert!(code == 2 && err.contains("already exists"), "{code} {err}");
    // An incomplete download leaves no file behind.
    let (code, out, err) = get(&["--to", "b"]);
    assert_eq!((code, &*out), (3, ""));
    assert!(
        err.contains("connection closed after 3 of 5 bytes"),
        "{err}"
    );
    assert_eq!(here().len(), before.len() + 1);

    assert_eq!(get(&["disk/a", "--to", "-"]), (0, "xy".into(), "".into()));
    assert_eq!(
        get(&["disk/a", "--to", "empty"]),
        (0, "0 B  empty\n".into(), "".into())
    );
}

/// The file name comes from the job, and the user hasn't seen it.
#[test]
fn get_refuses_hidden_files_by_default() {
    let one = || made(&["x/.envrc"]);
    let s = Stand::new(&[one(), one(), one(), file(1, "a"), file(1, "b")]);
    let get = |args: &[&str]| said(&s.botq(&[&["get", "7"], args].concat()));
    for args in [&[][..], &["--to", "."]] {
        let (code, _, err) = get(args);
        assert!(
            code == 2 && err.contains("Give its path explicitly"),
            "{code} {err}"
        );
    }
    assert_eq!(
        get(&["--to", "envrc"]),
        (0, "1 B  envrc\n".into(), "".into())
    );
    assert_eq!(get(&["x/.envrc"]), (0, "1 B  .envrc\n".into(), "".into()));
}

#[test]
fn get_handles_long_names_and_missing_directories() {
    let long = "n".repeat(255);
    let s = Stand::new(&[file(1, "a")]);
    let (code, _, err) = said(&s.botq(&["get", "7", &long]));
    assert_eq!(code, 0, "{err}");
    assert_eq!(std::fs::read_to_string(s.at(&long)).expect("it"), "a");
    for to in ["none/", "./none/"] {
        let (code, _, err) = said(&s.botq(&["get", "7", "a", "--to", to]));
        assert!(
            code == 2 && err.contains("is not a directory"),
            "{to:?}: {code} {err}"
        );
    }
    let (code, _, err) = said(&s.botq(&["get", "7", "a", "--to", "none/a"]));
    assert!(
        code == 2 && err.contains("none/a: No such file"),
        "{code} {err}"
    );
}

#[test]
fn get_rejects_ambiguous_and_invalid_paths() {
    let s = Stand::new(&[
        made(&["a", "b\u{1b}[31m"]),
        made(&["a", "b"]),
        made(&[]),
        made(&["../x"]),
    ]);
    let botq = |args: &[&str]| said(&s.botq(args));
    let files = "     5 B  a\n     5 B  b\n";
    assert_eq!(botq(&["files", "7"]), (0, files.into(), "".into()));
    for (args, why) in [
        (&["get", "7"][..], "more than one output file"),
        (&["get", "7"], "has no output files"),
        // Control characters are removed from the API's messages too.
        (&["get", "7"], "is not a valid output file path"),
        (&["get", "7", "../x"], "is not a valid output file path"),
        (&["get", "7", "/etc/x"], "is not a valid output file path"),
    ] {
        let (code, _, err) = botq(args);
        assert!(code == 2 && err.contains(why), "{args:?}: {code} {err}");
    }
    assert_eq!(s.asked().len(), 4);
}

#[test]
fn cancel_drop_and_capacity() {
    let node = json!({"name": "build-1", "capacity_cpu_milli": 8000, "capacity_memory": 16u64 << 30,
        "free_cpu_milli": 6500, "free_memory": 12u64 << 30, "running": 1});
    let room = json!({"r": "capacity", "capacity_cpu_milli": 8000, "capacity_memory": 16u64 << 30,
        "committed_cpu_milli": 1500, "committed_memory": 4u64 << 30, "free_cpu_milli": 6500,
        "free_memory": 12u64 << 30, "running": 1, "queued": 2, "nodes": [node]});
    let s = Stand::new(&[
        line(json!({"r": "cancelled", "id": 7})),
        line(json!({"r": "dropped", "id": 7, "freed": 3 << 20})),
        line(room),
    ]);
    let botq = |args: &[&str]| said(&s.botq(args));
    assert_eq!(
        botq(&["cancel", "7"]),
        (0, "job 7 is being cancelled\n".into(), "".into())
    );
    assert_eq!(
        botq(&["drop", "7"]),
        (0, "job 7 deleted, 3 MiB freed\n".into(), "".into())
    );
    let free = "6.5 of 8.0 CPUs and 12.0 GiB of 16.0 GiB free, 1 running";
    let both = format!("{free}, 2 queued\nbuild-1: {free}\n");
    assert_eq!(botq(&["capacity"]), (0, both, "".into()));
    let ops: Vec<_> = s.asked().iter().map(|a| a["op"].clone()).collect();
    assert_eq!(ops, ["cancel", "drop", "capacity"]);
}

#[test]
fn capacity_shows_requests_of_other_pods() {
    let amount = |cpu: u64, gib: u64| json!({"cpu_milli": cpu, "memory": gib << 30, "disk": 0});
    let node = |name: &str| {
        json!({"name": name, "capacity_cpu_milli": 4000, "capacity_memory": 8u64 << 30, "free_cpu_milli": 4000,
            "free_memory": 8u64 << 30, "running": 0, "whole": amount(4000, 8), "jobs": amount(0, 0)})
    };
    let mut known = node("build-1");
    known["others"] = amount(1500, 3);
    let room = json!({"r": "capacity", "capacity_cpu_milli": 8000, "capacity_memory": 16u64 << 30,
        "committed_cpu_milli": 0, "committed_memory": 0, "free_cpu_milli": 8000, "free_memory": 16u64 << 30,
        "running": 0, "queued": 0, "nodes": [known, node("build-2")]});
    let s = Stand::new(&[line(room)]);
    let (code, out, _) = said(&s.botq(&["capacity"]));
    let ends: Vec<_> = out
        .lines()
        .skip(1)
        .map(|l| l.split("0 running, ").last())
        .collect();
    let (one, two) = (
        "others there have 1.5 CPUs and 3.0 GiB",
        "what others have there isn't known",
    );
    assert_eq!((code, ends), (0, vec![Some(one), Some(two)]));
}

#[test]
fn json_prints_the_full_response() {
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
fn only_loopback_addresses_are_accepted() {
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
        assert!(code == 2 && err.contains("loopback address"), "{err}");
    }
    // Nothing is listening on this port any more.
    let (code, _, err) = said(&run(&at, dir.path(), &["list"]));
    assert!(
        code == 3 && err.contains("request to botq failed"),
        "{}",
        plain(&err)
    );
}
