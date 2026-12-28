//! The program as the pod and the API start it, on jobs of a line or two.

use std::{
    fs::{self, Permissions},
    io::{BufRead, BufReader, Write},
    os::unix::{fs::PermissionsExt, process::CommandExt},
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    time::{Duration, Instant},
};

use botq_contract::{
    ask::Asked,
    door::Answer,
    parcel::{self, Next},
    pod,
    protocol::Source,
    End, Work,
};
use nix::{
    sys::signal::{kill, Signal},
    unistd::Pid,
};

struct Pod {
    work: PathBuf,
    first: Child,
}

impl Drop for Pod {
    fn drop(&mut self) {
        let _ = self.first.kill();
        let _ = self.first.wait();
        let _ = fs::remove_file(its_program(&self.work));
        // Some of it is closed.
        let mut open = Command::new("chmod");
        let _ = open.args(["-R", "u+rwx"]).arg(&self.work).output();
        let _ = fs::remove_dir_all(&self.work);
    }
}

/// A process that ends with its test, also if that fails: one that is left holds the tests' output open, and whoever
/// reads that waits for ever.
struct Ends(Child);

impl Drop for Ends {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The same for one that isn't this process's own child.
struct EndsToo(Pid);

impl Drop for EndsToo {
    fn drop(&mut self) {
        let _ = kill(self.0, Signal::SIGKILL);
    }
}

/// Beside its directory, where it would count as the job's.
fn its_program(work: &Path) -> PathBuf {
    work.with_extension("program")
}

/// `first` is the process that runs the job.
fn program(work: &Path, first: u32) -> Command {
    let mut c = Command::new(its_program(work));
    c.arg("--in").arg(work).arg(first.to_string());
    c.arg(work.join("own/memory.stat"));
    // What an image might say in the hope that it is heard.
    c.env("BOTQ_JOB_WORK", "/").env("BOTQ_JOB_FIRST", "2");
    c
}

impl Pod {
    fn new(name: &str) -> Pod {
        let work = std::env::temp_dir().join(format!("botq-job-pod-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&work);
        // What the tests give it beside the pod's own.
        fs::create_dir_all(work.join("own")).expect("own");
        // As the images have it, whose user isn't its owner: nobody can read it. By `cp`, as a program that
        // any of the tests' threads has open to write can't be started.
        let own = its_program(&work);
        let _ = fs::remove_file(&own);
        let mut cp = Command::new("cp");
        cp.arg(env!("CARGO_BIN_EXE_botq-job")).arg(&own);
        assert!(cp.status().expect("cp").success());
        fs::set_permissions(&own, Permissions::from_mode(0o111)).expect("mode");
        let first = program(&work, 1)
            .stdout(Stdio::null())
            .spawn()
            .expect("the pod's process");
        Pod { work, first }
    }

    fn call(&self, args: &[&str], stdin: &[u8]) -> Output {
        let mut c = program(&self.work, self.first.id());
        c.args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut c = c.spawn().expect("a verb");
        // One that needs none of it may have ended already.
        match c.stdin.take().expect("stdin").write_all(stdin) {
            Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe => {}
            written => written.expect("written"),
        }
        c.wait_with_output().expect("its output")
    }

    /// Gives it a commit with this script, which is what `work` runs.
    fn run(&self, script: &str, work: Work) {
        let script = format!("#!/bin/sh\n{script}\n");
        assert_eq!(self.put(&[("job", &script)], work), Some(0));
    }

    /// Gives it a commit with these files, and a job.
    fn put(&self, files: &[(&str, &str)], work: Work) -> Option<i32> {
        let commit = self.work.join("commit");
        fs::create_dir_all(&commit).expect("commit");
        for (path, text) in files {
            let file = commit.join(path);
            fs::create_dir_all(file.parent().expect("a directory")).expect("made");
            fs::write(&file, text).expect("written");
            let mode = if text.starts_with("#!") { 0o755 } else { 0o644 };
            fs::set_permissions(&file, Permissions::from_mode(mode)).expect("mode");
        }
        let tar = Command::new("tar")
            .arg("-cC")
            .arg(&commit)
            .arg(".")
            .output()
            .expect("tar");
        let job = serde_json::to_vec(&work).expect("job");
        let mut p = Vec::new();
        let all: [(&str, &[u8]); 3] = [
            ("job.json", &job),
            ("tree.tar", &tar.stdout),
            ("uses/a/used", b"used\n"),
        ];
        for (path, bytes) in all {
            parcel::pack(&mut p, path, bytes.len() as u64, bytes).expect("packed");
        }
        p.extend(Next::End.line().as_bytes());
        self.call(&[pod::PUT], &p).status.code()
    }

    fn end(&self) -> End {
        self.ends_within(60).expect("it ends")
    }

    /// None if it doesn't end within so many seconds.
    fn ends_within(&self, secs: u64) -> Option<End> {
        let mut c = program(&self.work, self.first.id());
        let mut c = c
            .arg(pod::WAIT)
            .stdout(Stdio::piped())
            .spawn()
            .expect("a wait");
        let until = Instant::now() + Duration::from_secs(secs);
        while c.try_wait().expect("the wait").is_none() {
            if Instant::now() > until {
                let _ = c.kill();
                let _ = c.wait();
                return None;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        let said = c.wait_with_output().expect("its output").stdout;
        serde_json::from_slice(&said).ok()
    }

    fn log(&self, args: &[&str]) -> (Vec<String>, bool) {
        let args = [&[pod::LOG_OF], args].concat();
        match serde_json::from_slice(&self.call(&args, b"").stdout).expect("an answer") {
            Answer::Log { lines, done, .. } => (lines.into_iter().map(|l| l.text).collect(), done),
            other => panic!("{other:?}"),
        }
    }

    fn take(&self) -> Vec<(String, String)> {
        let mut got = Vec::new();
        parcel::unpack(
            &self.call(&[pod::TAKE], b"").stdout[..],
            |path, _, bytes| {
                got.push((path.to_string(), std::io::read_to_string(bytes)?));
                Ok(())
            },
        )
        .expect("a parcel");
        got
    }
}

/// Runs the commit's `job`.
fn work() -> Work {
    Work {
        id: 12,
        command: vec!["./job".into(), "$(x) `y`".into()],
        asked: Some(Asked {
            way: "run".into(),
            fields: [("text".to_string(), "$(x)\n\"y\"".into())].into(),
        }),
        source: Some(Source {
            repo: "some-repo".into(),
            commit: "c0".into(),
        }),
        cpu_milli: 1500,
        memory: 5 << 30,
        disk: 1 << 30,
        timeout_secs: 60,
    }
}

fn exited(code: i32) -> End {
    End {
        exit_code: Some(code),
        timed_out: false,
    }
}

#[test]
fn a_job_from_its_files_to_its_leave() {
    let mut pod = Pod::new("whole");
    assert_eq!(pod.log(&["0", "50"]), (vec![], false));
    assert!(!pod.call(&[pod::TAKE], b"").status.success());
    pod.run("echo first; sleep 300 & echo last; exit 7", work());
    let began = Instant::now();
    assert_eq!(pod.end(), exited(7));
    assert!(
        began.elapsed() < Duration::from_secs(30),
        "what it left running held it up"
    );
    assert_eq!(pod.put(&[], work()), Some(pod::HAS));

    let log = ["botq-job: some-repo at c0", "first", "last"];
    assert_eq!(
        pod.log(&["0", "50"]),
        (log.map(String::from).to_vec(), true)
    );
    assert_eq!(pod.log(&["2", "1"]).0, ["first"]);
    assert_eq!(pod.log(&["0", "9", "last"]).0, ["last"]);
    assert_eq!(pod.take(), [("log".to_string(), log.join("\n") + "\n")]);

    assert!(
        pod.first.try_wait().expect("the pod").is_none(),
        "it stays until it is told"
    );
    assert!(pod.call(&[pod::LEAVE], b"").status.success());
    assert!(pod.first.wait().expect("the pod").success());
}

#[test]
fn a_pod_says_that_it_waits_for_the_files() {
    let mut pod = Pod::new("waits");
    let _ = pod.first.kill();
    let _ = pod.first.wait();
    let mut first = program(&pod.work, 1);
    pod.first = first.stdout(Stdio::piped()).spawn().expect("the pod's");
    let mut said = BufReader::new(pod.first.stdout.take().expect("stdout")).lines();
    let mut line = || said.next().expect("a line").expect("read");
    // Before anything has come.
    assert_eq!(line(), "botq-job: waiting for the job's files");
    std::thread::sleep(Duration::from_secs(1));
    let big = "x".repeat(3 << 20);
    let files = [("job", "#!/bin/sh\necho ran\n"), ("big", &big)];
    assert_eq!(pod.put(&files, work()), Some(0));
    let here = line();
    let took = here.strip_prefix("botq-job: the job's files are here: 4 MiB, after ");
    let took = took.and_then(|t| t.strip_suffix(" seconds")?.parse::<u64>().ok());
    assert!(took.is_some_and(|t| (1..30).contains(&t)), "{here}");
    assert_eq!(line(), "botq-job: some-repo at c0");
    assert_eq!(pod.end(), exited(0));
    // What is said to the pod's watcher isn't the job's.
    assert_eq!(pod.log(&["1", "1"]).0, ["botq-job: some-repo at c0"]);
}

#[test]
fn a_job_has_what_was_asked_and_what_it_made_is_kept() {
    let pod = Pod::new("asked");
    let script = r#"
echo "$1"; pwd | sed 's,.*/,,'; cat ../ask.json; echo; cat ../uses/a/used
echo "$BOTQ_CPUS $BOTQ_MEMORY_MIB $BOTQ_DISK_MIB"
echo kept > ../out/it; ln -s /etc/passwd ../out/link
"#;
    pod.run(script, work());
    assert_eq!(pod.end(), exited(0));
    let asked = r#"{"way":"run","fields":{"text":"$(x)\n\"y\""}}"#;
    let want = [
        "$(x) `y`",
        "tree",
        asked,
        "used",
        "2 5120 1024",
        "botq-job: 1 links or other things in out aren't kept",
    ];
    assert_eq!(pod.log(&["2", "50"]).0, want);
    let made = ("made/it".to_string(), "kept\n".to_string());
    assert_eq!(pod.take()[1..], [made]);
}

#[test]
fn a_job_without_a_commit() {
    let pod = Pod::new("none");
    let job = Work {
        command: ["/bin/sh", "-c", "ls; cp ask.json out/"]
            .map(String::from)
            .into(),
        source: None,
        ..work()
    };
    assert_eq!(pod.put(&[], job), Some(0));
    assert_eq!(pod.end(), exited(0));
    let (log, _) = pod.log(&["0", "50"]);
    assert!(log.contains(&"ask.json".into()), "{log:?}");
    assert!(!log.contains(&"tree".into()), "{log:?}");
    assert_eq!(pod.take()[1].0, "made/ask.json");
}

#[test]
fn a_command_that_is_not_there_has_no_exit_code() {
    for command in [vec!["/no/such".to_string()], vec![]] {
        let pod = Pod::new("command");
        assert_eq!(pod.put(&[], Work { command, ..work() }), Some(0));
        let end = pod.end();
        assert_eq!((end.exit_code, end.timed_out), (None, false));
        let (log, _) = pod.log(&["2", "9"]);
        assert!(log[0].starts_with("botq-job: "), "{log:?}");
    }
}

#[test]
fn a_job_whose_time_is_over_is_asked_to_end() {
    let pod = Pod::new("time");
    let job = Work {
        timeout_secs: 1,
        ..work()
    };
    let began = Instant::now();
    pod.run("trap 'echo asked; exit 0' TERM; sleep 300 & wait", job);
    assert!(pod.end().timed_out);
    assert!(
        began.elapsed() < Duration::from_secs(15),
        "{:?}",
        began.elapsed()
    );
    let (log, _) = pod.log(&["2", "9"]);
    assert_eq!(log, ["asked", "botq-job: ended: its 1 seconds are over"]);
}

#[test]
fn a_job_says_what_memory_and_disk_it_took() {
    let pod = Pod::new("memory");
    let stat = pod.work.join("own/memory.stat");
    let has = |anon: u64| format!("anon {anon}\nfile 99999999999\nshmem 1048576\nanon_thp 5\n");
    fs::write(&stat, has(300 << 20)).expect("written");
    let less = format!(
        "head -c 8M /dev/urandom > big; sleep 2; rm big; printf '{}' > '{}'; sleep 2",
        has(7),
        stat.display()
    );
    pod.run(&less, work());
    assert_eq!(pod.end(), exited(0));
    let (log, _) = pod.log(&["2", "9"]);
    let said = "botq-job: memory: 301 MiB at the most, of the 5120 that it asked for; disk: 8 MiB, of the ";
    // A few files of its own come on top.
    let said = log[0]
        .strip_prefix(said)
        .or(log[0].strip_prefix(&said.replace(": 8 M", ": 9 M")));
    assert!(
        said.is_some_and(|rest| rest.ends_with(" set aside for it")),
        "{log:?}"
    );
    assert_eq!(log.len(), 1);
}

#[test]
fn a_job_that_is_over_its_disk_is_ended_and_its_log_kept() {
    let pod = Pod::new("disk");
    let job = Work {
        disk: 4 << 20,
        ..work()
    };
    pod.run("head -c 9000000 /dev/zero > z; exec sleep 300", job);
    assert_eq!(
        pod.end(),
        End {
            exit_code: None,
            timed_out: false
        }
    );
    let (log, _) = pod.log(&["2", "9"]);
    assert!(log[0].ends_with("MiB on disk, and asked for 4"), "{log:?}");
}

#[test]
fn a_file_without_a_name_counts_as_long_as_it_is_open() {
    let pod = Pod::new("nameless");
    let held = "exec 3> z; rm z; head -c 9000000 /dev/zero >&3; exec sleep 20";
    let job = Work {
        disk: 4 << 20,
        ..work()
    };
    pod.run(held, job);
    let over = End {
        exit_code: None,
        timed_out: false,
    };
    assert_eq!(pod.ends_within(40), Some(over));
    let (log, _) = pod.log(&["2", "9"]);
    assert!(log[0].ends_with("MiB on disk, and asked for 4"), "{log:?}");
}

#[test]
fn a_log_that_the_job_removed_counts_too() {
    let pod = Pod::new("log-gone");
    let gone = "rm ../.botq/log; yes | head -c 9000000; exec sleep 20";
    let job = Work {
        disk: 4 << 20,
        ..work()
    };
    pod.run(gone, job);
    let over = End {
        exit_code: None,
        timed_out: false,
    };
    assert_eq!(pod.ends_within(40), Some(over));
    let (_, log) = &pod.take()[0];
    assert!(
        log.ends_with("MiB on disk, and asked for 4\n"),
        "{}",
        log.len()
    );
}

#[test]
fn a_job_has_no_say_in_how_or_when_it_ended() {
    let pod = Pod::new("word");
    let says = r#"
cd ..; echo '{"exit_code":0,"timed_out":false}' > .botq/end.json; : > .botq/left; : > said
sleep 3; exit 7
"#;
    pod.run(says, work());
    let began = Instant::now();
    while !pod.work.join("said").exists() {
        assert!(began.elapsed() < Duration::from_secs(20), "it never began");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(!pod.log(&["0", "9"]).1, "it runs still");
    assert!(!pod.call(&[pod::TAKE], b"").status.success());
    assert_eq!(pod.ends_within(30), Some(exited(7)));
    assert_eq!(pod.take().len(), 1, "its log is still to be had");
}

#[test]
fn a_job_cannot_hold_up_its_end() {
    let pod = Pod::new("hold");
    let holds = "echo first; cd ../.botq; mkfifo end.new; mkdir -p end.json/a/b; : > end.json/x; chmod 0 end.json/a\n\
                 rm log; mkfifo log; echo m > ../out/m; chmod 0 ../out/m; chmod 500 .";
    pod.run(holds, work());
    assert_eq!(pod.ends_within(30), Some(exited(0)));
    let took = pod.take();
    assert!(took[0].1.contains("\nfirst\n"), "{took:?}");
    assert_eq!(took[1], ("made/m".to_string(), "m\n".to_string()));

    // Deeper than a path can be long.
    let pod = Pod::new("deep");
    let deep = r#"cd ../.botq; mkdir end.json; cd end.json; d=$(printf '%0200d' 0)
for i in $(seq 40); do mkdir $d; cd -P $d; done; chmod 0 .; echo last"#;
    pod.run(deep, work());
    assert_eq!(pod.ends_within(30), Some(exited(0)));
    assert!(pod.take()[0].1.contains("\nlast\n"));

    let pod = Pod::new("gone");
    let gone = "echo first; cd ..; rm -r .botq out; ln -s uses .botq; ln -s uses out";
    pod.run(gone, work());
    assert_eq!(pod.ends_within(30), Some(exited(0)));
    let took = pod.take();
    assert_eq!(took.len(), 1, "a link is no directory of its own");
    assert!(took[0].1.contains("\nfirst\n"), "{took:?}");
    assert!(
        took[0].1.contains("nothing that it made is kept"),
        "{took:?}"
    );
}

/// What the API starts in the pod is no child of the job program, and a job of the same user can make
/// it work for itself.
#[test]
#[ignore = "needs a machine that gives a user namespaces of its own"]
fn as_the_first_process_it_ends_all_the_others() {
    let mut apart = Command::new("unshare");
    apart.args(["--user", "--map-current-user", "--pid", "--mount-proc"]);
    apart.args(["--kill-child", "--"]);
    let may = Command::new(apart.get_program())
        .args(apart.get_args())
        .arg("true")
        .output()
        .expect("unshare");
    assert!(may.status.success(), "no namespaces: {may:?}");
    let mut pod = Pod::new("others");
    let work_dir = pod.work.clone();
    let _ = pod.first.kill();
    let _ = pod.first.wait();
    let its = program(&work_dir, 1);
    apart.arg(its.get_program()).args(its.get_args());
    let mut outer = Ends(apart.stdout(Stdio::null()).spawn().expect("unshare"));
    let children = format!("/proc/{0}/task/{0}/children", outer.0.id());
    let until = Instant::now() + Duration::from_secs(20);
    let first = loop {
        let said = fs::read_to_string(&children).unwrap_or_default();
        if let Some(pid) = said.split_whitespace().next() {
            break pid.parse().expect("a pid");
        }
        let ended = outer.0.try_wait().expect("unshare");
        assert!(ended.is_none(), "unshare: {ended:?}");
        assert!(Instant::now() < until, "unshare started nothing");
        std::thread::sleep(Duration::from_millis(20));
    };
    // It can outlive `unshare`: the kernel forgets `--kill-child` if AppArmor gives the program another profile.
    let _first = EndsToo(Pid::from_raw(first));
    // As the API does by exec.
    let mut other = Command::new("nsenter");
    other.args(["-t", &first.to_string(), "--user", "--preserve-credentials"]);
    other.args(["--pid", "--mount", "--", "sleep", "60"]);
    let mut other = Ends(other.spawn().expect("nsenter"));
    std::thread::sleep(Duration::from_secs(1));
    let ended = other.0.try_wait().expect("the other");
    assert!(ended.is_none(), "nsenter: {ended:?}");
    pod.run("true", work());
    let until = Instant::now() + Duration::from_secs(20);
    let gone = loop {
        if other.0.try_wait().expect("the other").is_some() {
            break true;
        }
        if Instant::now() > until {
            break false;
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    assert!(gone, "it was let alone");
}

#[test]
fn a_pod_that_is_told_to_end_takes_its_job_with_it() {
    let mut pod = Pod::new("term");
    pod.run("echo $$ > pid; exec sleep 300", work());
    let pid = pod.work.join("tree/pid");
    let began = Instant::now();
    while fs::read_to_string(&pid).unwrap_or_default().is_empty() {
        assert!(
            began.elapsed() < Duration::from_secs(20),
            "it never started"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    let job = fs::read_to_string(pid).expect("pid");
    let first = Pid::from_raw(pod.first.id() as i32);
    kill(first, Signal::SIGTERM).expect("told");
    assert_eq!(pod.first.wait().expect("the pod").code(), Some(143));
    assert!(
        !Path::new("/proc").join(job.trim()).exists(),
        "the job is still there"
    );
}

#[test]
fn a_program_that_the_job_could_read_does_not_start() {
    let work = std::env::temp_dir().join(format!("botq-job-open-{}", std::process::id()));
    // Where any user gets at it: root can read every program, so it isn't root that tries.
    let own = its_program(&work);
    let mut cp = Command::new("cp");
    cp.arg(env!("CARGO_BIN_EXE_botq-job")).arg(&own);
    assert!(cp.status().expect("cp").success());
    fs::set_permissions(&own, Permissions::from_mode(0o755)).expect("mode");
    let its = |args: &[&str]| {
        let mut c = Command::new(&own);
        if nix::unistd::geteuid().is_root() {
            c.uid(65534).gid(65534);
        }
        c.arg("--in")
            .args([&work, Path::new("1"), &work])
            .args(args);
        c.output().expect("its output")
    };
    for args in [&[][..], &[pod::PUT], &[pod::WAIT]] {
        let said = its(args);
        assert_eq!(said.status.code(), Some(1), "{args:?}");
        assert!(
            String::from_utf8_lossy(&said.stderr).contains("0711"),
            "{args:?}"
        );
    }
    assert!(!work.exists(), "it did nothing");
    assert!(its(&["--help"]).status.success());
    fs::remove_file(own).expect("removed");
}

#[test]
fn a_commit_is_unpacked_without_the_image() {
    let pod = Pod::new("tree");
    let long = format!("{}/{}", "d".repeat(120), "f".repeat(120));
    let files = [
        ("job", "#!/bin/sh\nexec ./to/b\n"),
        ("a/b", "#!/bin/sh\nstat -c %a a a/b plain; ls d*\n"),
    ];
    let files = [&files[..], &[("plain", "p"), (&long, "l")]].concat();
    std::fs::create_dir_all(pod.work.join("commit")).expect("commit");
    std::os::unix::fs::symlink("a", pod.work.join("commit/to")).expect("link");
    assert_eq!(pod.put(&files, work()), Some(0));
    assert_eq!(pod.end(), exited(0));
    let want = ["755", "755", "644", &"f".repeat(120)];
    assert_eq!(pod.log(&["2", "9"]).0, want);

    // Longer to unpack than it may take.
    let pod = Pod::new("tree-time");
    let job = Work {
        timeout_secs: 0,
        ..work()
    };
    assert_eq!(pod.put(&[("job", "#!/bin/sh\necho ran\n")], job), Some(0));
    assert!(pod.end().timed_out);
    assert_eq!(
        pod.log(&["2", "9"]).0,
        ["botq-job: ended: its 0 seconds are over"]
    );
}
