use std::{
    collections::BTreeSet,
    path::Path,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
};

use super::*;
use crate::{
    disk::tests::disk,
    form::FILE,
    git::tests::Forge,
    place::{Dir, File, Place},
    secrets::tests::deck_tar,
};

const TWO: &str = "
mains: 1
images:
  base: {is: container, build: base, file: out/base.tar, paths: [base]}
  top: {is: container, build: top, file: top.tar, first: [base], tests: [top-test, top-more], paths: [top]}
";
const FOUR: &str = "
botq: 1
jobs:
  base: {where: image, run: [make, base], out: {file: out/base.tar}}
  top: {where: image, run: [make, top], out: {file: top.tar}}
  top-test: {where: scripts, run: [test/top]}
  top-more: {where: scripts, run: [test/more]}
";

/// A simulated botq that runs nothing. The result of each job is set by the test, by command.
#[derive(Default)]
struct Plays {
    asked: Mutex<Vec<Asks>>,
    fails: Mutex<BTreeSet<&'static str>>,
    /// botq is unreachable for these jobs.
    away: Mutex<BTreeSet<&'static str>>,
    pushed: AtomicU64,
    /// Jobs with a different result.
    ends: Mutex<BTreeMap<&'static str, &'static str>>,
    /// The final state of each job. It doesn't change anymore if the settings above are changed later.
    ended: Mutex<BTreeMap<JobId, (&'static str, Option<i32>)>>,
    /// The output of a job, if it isn't a container.
    leaves: Mutex<BTreeMap<&'static str, Option<Vec<u8>>>>,
    forgot: Mutex<BTreeSet<JobId>>,
    /// The deleted jobs that botq still has a record of.
    known: Mutex<BTreeSet<JobId>>,
    /// The jobs whose files were deleted long ago.
    aged: Mutex<BTreeSet<JobId>>,
    kept: Mutex<BTreeSet<JobId>>,
    /// The jobs whose files were deleted to make room for others.
    emptied: Mutex<BTreeSet<JobId>>,
}

impl Plays {
    fn command(&self, id: JobId) -> String {
        self.asked.lock().unwrap()[id as usize].job.run.join(" ")
    }

    fn commands(&self) -> Vec<String> {
        let asked = self.asked.lock().unwrap();
        let mut all: Vec<_> = asked.iter().map(|a| a.job.run.join(" ")).collect();
        all.sort();
        all
    }
}

impl Botq for Plays {
    fn push(&self, git: &Path, _: &str, _: &str) -> Result<(), String> {
        assert!(git.join("HEAD").exists());
        self.pushed.fetch_add(1, Relaxed);
        Ok(())
    }
    fn queue(&self, asks: Asks) -> Result<JobId, Fails> {
        assert!(asks.request.len() <= 64);
        let gone = |u: &Use| matches!(u, Use::Job(id) if self.forgot.lock().unwrap().contains(id));
        if asks.job.uses.values().any(gone) {
            return Err(Fails::Refused("its files are gone".into()));
        }
        let mut all = self.asked.lock().unwrap();
        // Like botq, return the same job for the same request.
        let had = all.iter().position(|a| a.request == asks.request);
        if let Some(id) = had {
            assert_eq!(all[id], asks);
            return Ok(id as JobId);
        }
        all.push(asks);
        Ok(all.len() as JobId - 1)
    }
    fn wait(&self, id: JobId) -> Result<JobInfo, String> {
        let command = self.command(id);
        if self.away.lock().unwrap().contains(&command[..]) {
            return Err("botq is away".into());
        }
        let fails = self.fails.lock().unwrap().contains(&command[..]);
        let ends = self.ends.lock().unwrap().get(&command[..]).copied();
        let end = match (ends, fails) {
            (Some(how), _) => (how, None),
            (None, true) => ("failed", Some(3)),
            (None, false) => ("succeeded", Some(0)),
        };
        let (state, code) = *self.ended.lock().unwrap().entry(id).or_insert(end);
        let info = serde_json::json!({
            "id": id, "where": "image", "runs": command, "state": state, "cpu_milli": 1, "memory": 1, "disk": 1,
            "duration_secs": 1, "queued_at": 1, "started_at": 1, "finished_at": 2, "exit_code": code,
            "emptied": self.emptied.lock().unwrap().contains(&id).then_some(3),
        });
        Ok(serde_json::from_value(info).unwrap())
    }
    fn forget(&self, id: JobId, files: bool) {
        self.forgot.lock().unwrap().insert(id);
        let mut known = self.known.lock().unwrap();
        match files {
            true => known.insert(id),
            false => known.remove(&id),
        };
    }
    fn left(&self, repo: &str) -> Vec<(JobId, String)> {
        let (asked, forgot) = (self.asked.lock().unwrap(), self.forgot.lock().unwrap());
        let ended = self.ended.lock().unwrap();
        let all = asked.iter().enumerate().map(|(id, a)| (id as JobId, a));
        let left =
            all.filter(|(id, a)| a.repo == repo && ended.contains_key(id) && !forgot.contains(id));
        left.map(|(id, a)| (id, a.commit.clone())).collect()
    }
    fn old(&self, repo: &str) -> Vec<(JobId, String)> {
        let (asked, known) = (self.asked.lock().unwrap(), self.known.lock().unwrap());
        let aged = self.aged.lock().unwrap();
        let old = aged.iter().filter(|id| known.contains(id));
        old.map(|id| (*id, &asked[*id as usize]))
            .filter(|(_, a)| a.repo == repo)
            .map(|(id, a)| (id, a.commit.clone()))
            .collect()
    }
    fn keep(&self, id: JobId) {
        self.kept.lock().unwrap().insert(id);
    }
    fn log(&self, id: JobId) -> io::Result<Box<dyn Read + Send>> {
        Ok(Box::new(io::Cursor::new(self.command(id))))
    }
    fn file(&self, id: JobId, path: &str) -> io::Result<Box<dyn Read + Send>> {
        assert!(!self.forgot.lock().unwrap().contains(&id));
        match self.leaves.lock().unwrap().get(&self.command(id)[..]) {
            Some(None) => return Err(io::ErrorKind::NotFound.into()),
            Some(Some(bytes)) => return Ok(Box::new(io::Cursor::new(bytes.clone()))),
            None => {}
        }
        assert!(path.ends_with(".tar"));
        Ok(Box::new(io::Cursor::new(deck_tar())))
    }
}

struct Breaks(Dir, Option<&'static str>);

impl Place for Breaks {
    fn put(&self, name: &str, from: &mut dyn Read) -> io::Result<()> {
        match self.1.is_some_and(|b| name.ends_with(b)) {
            true => Err(io::Error::other("broken")),
            false => self.0.put(name, from),
        }
    }
    fn get(&self, name: &str) -> io::Result<Option<File>> {
        self.0.get(name)
    }
    fn list(&self, prefix: &str) -> io::Result<Vec<String>> {
        self.0.list(prefix)
    }
    fn remove(&self, name: &str) -> io::Result<()> {
        self.0.remove(name)
    }
}

struct World {
    forge: Forge,
    home: tempfile::TempDir,
    plays: Plays,
}

impl World {
    fn new() -> World {
        let w = World {
            forge: Forge::empty(),
            home: tempfile::tempdir().unwrap(),
            plays: Plays::default(),
        };
        w.forge
            .commit(&[(FILE, TWO), (JOBS, FOUR), ("base/x", "1"), ("top/x", "1")]);
        w
    }

    /// Runs one round in a newly started program.
    fn round(&self) -> Result<Vec<String>, String> {
        self.round_with(None)
    }

    /// Runs a round that is interrupted when it writes a file with this name.
    fn round_with(&self, breaks: Option<&'static str>) -> Result<Vec<String>, String> {
        self.round_at(breaks, || 1000)
    }

    fn round_at(
        &self,
        breaks: Option<&'static str>,
        now: fn() -> u64,
    ) -> Result<Vec<String>, String> {
        let git = Git::new(&self.home.path().join("git")).unwrap();
        git.fetch("r", &self.forge.url()).unwrap();
        let dir = Dir::new(&self.home.path().join("place")).unwrap();
        let place = Breaks(dir, breaks);
        let rounds = Rounds {
            git: &git,
            shop: Shop(&place),
            botq: &self.plays,
            now,
        };
        let mut said = rounds.round("r")?;
        said.sort();
        // Leaves out the commit.
        Ok(said
            .iter()
            .map(|l| l.replace(&git.newest("r").unwrap()[0], "C"))
            .collect())
    }

    fn made(&self, name: &str) -> Made {
        let git = Git::new(&self.home.path().join("git")).unwrap();
        let place = Dir::new(&self.home.path().join("place")).unwrap();
        let i = Image {
            repo: "r".into(),
            name: name.into(),
            commit: git.newest("r").unwrap()[0].clone(),
        };
        Shop(&place).made(&i).unwrap().unwrap()
    }
}

#[test]
fn builds_tests_and_publishes_due_images() {
    let w = World::new();
    assert_eq!(w.round().unwrap(), ["r base C: pass", "r top C: pass"]);
    let all = ["make base", "make top", "test/more", "test/top"];
    assert_eq!(w.plays.commands(), all);
    // The record contains the jobs and their input.
    let top = w.made("top");
    let base = w.made("base").steps[0].id;
    let step = |name: &str| top.steps.iter().find(|s| s.step == name).unwrap();
    assert_eq!(step("build").uses, [("base".to_string(), base)]);
    let built = step("build").id;
    for test in ["test-top-test", "test-top-more"] {
        assert_eq!(step(test).uses, [("top".to_string(), built)]);
        assert!(step(test).passed);
    }
    // These are the only jobs that were requested.
    let asked = w.plays.asked.lock().unwrap()[built as usize].clone();
    assert_eq!(
        asked.job.uses,
        BTreeMap::from([("base".into(), Use::Job(base))])
    );
    // Nothing is due anymore, and no job is queued.
    assert!(w.round().unwrap().is_empty());
    assert_eq!(w.plays.pushed.load(Relaxed), 1);
}

#[test]
fn failed_test_prevents_publishing() {
    let w = World::new();
    w.plays.fails.lock().unwrap().insert("test/top");
    let said = w.round().unwrap();
    assert_eq!(said[0], "r base C: pass");
    assert!(
        said[1].starts_with("r top C: fail: test-top-test: job"),
        "{said:?}"
    );
    // The result of the other test is recorded too.
    let how = |s: &Step| (s.step.clone(), s.state, s.exit_code);
    let mut all: Vec<_> = w.made("top").steps.iter().map(how).collect();
    all.sort_by(|a, b| a.0.cmp(&b.0));
    let want = [
        ("build", State::Succeeded, Some(0)),
        ("test-top-more", State::Succeeded, Some(0)),
        ("test-top-test", State::Failed, Some(3)),
    ];
    assert_eq!(
        all,
        want.map(|(s, state, code)| (s.to_string(), state, code))
    );
    // Within a week, it isn't built again until one of its sources changes.
    assert!(w.round().unwrap().is_empty());
    w.plays.fails.lock().unwrap().clear();
    w.forge.commit(&[("top/x", "2")]);
    assert_eq!(w.round().unwrap(), ["r base C: pass", "r top C: pass"]);
}

#[test]
fn image_with_failed_dependency_is_not_built() {
    let w = World::new();
    w.plays.fails.lock().unwrap().insert("make base");
    let said = w.round().unwrap();
    assert!(
        said[0].starts_with("r base C: fail: build: job"),
        "{said:?}"
    );
    assert_eq!(said[1], "r top C: fail: base, which it depends on, failed");
    assert_eq!(w.plays.commands(), ["make base"]);
}

#[test]
fn continues_after_interruption() {
    let w = World::new();
    // botq becomes unreachable while one test runs and the other has failed.
    w.plays.away.lock().unwrap().insert("test/more");
    w.plays.fails.lock().unwrap().insert("test/top");
    let said = w.round().unwrap();
    assert_eq!(said[1], "r top C: later: botq is away");
    w.plays.away.lock().unwrap().clear();
    let said = w.round().unwrap();
    assert!(
        said[0].starts_with("r top C: fail: test-top-test"),
        "{said:?}"
    );
    // No job was queued twice.
    assert_eq!(w.plays.commands().len(), 4);
}

#[test]
fn missing_job_is_a_failure() {
    let w = World::new();
    w.forge
        .commit(&[(JOBS, &FOUR.replace("top-more:", "top-less:"))]);
    let said = w.round().unwrap();
    assert!(
        said[1].ends_with("botq.yaml has no job \"top-more\""),
        "{said:?}"
    );
    w.forge.commit(&[("base/x", "2"), (JOBS, "botq: 7")]);
    assert!(w.round().is_err());
}

#[test]
fn nothing_is_deleted_if_a_main_cannot_be_read() {
    let w = World::new();
    w.round().unwrap();
    let git = Git::new(&w.home.path().join("git")).unwrap();
    let place = Dir::new(&w.home.path().join("place")).unwrap();
    let rounds = Rounds {
        git: &git,
        shop: Shop(&place),
        botq: &w.plays,
        now: || 1000,
    };
    assert_eq!(
        rounds.shop.names("r").unwrap(),
        ["base", "top"].map(String::from).into()
    );
    let mut mains = BTreeMap::from([("r".to_string(), w.forge.url())]);
    assert!(rounds.clear("r", &mains).unwrap().is_empty());
    // This repository was fetched before, but its current state is unknown.
    git.fetch("other", &w.forge.url()).unwrap();
    mains.insert("other".into(), "/nowhere".into());
    assert!(rounds.clear("r", &mains).is_err());
}

#[test]
fn job_can_also_use_files_by_checksum() {
    let w = World::new();
    let with = |name: &str| {
        let uses = format!(
            "top-test: {{uses: {{{name}: {{sha256: {}}}}}, ",
            "0a".repeat(32)
        );
        FOUR.replace("top-test: {", &uses)
    };
    w.forge.commit(&[(JOBS, &with("disk")), ("top/x", "2")]);
    w.round().unwrap();
    let asked = w.plays.asked.lock().unwrap();
    let test = asked.iter().find(|a| a.name.ends_with("test-top-test"));
    let uses: Vec<_> = test.unwrap().job.uses.keys().cloned().collect();
    assert_eq!(uses, ["disk", "top"]);
    drop(asked);
    w.forge.commit(&[(JOBS, &with("top")), ("top/x", "3")]);
    let said = w.round().unwrap();
    assert!(
        said.iter()
            .any(|l| l.contains("already uses something named \"top\"")),
        "{said:?}"
    );
}

#[test]
fn interrupted_round_leaves_no_result() {
    for at in ["top.tar", "SHA256SUMS", "made.json", "commit", "/result"] {
        let w = World::new();
        w.round_with(Some("base.tar")).unwrap();
        let said = w.round_with(Some(at)).unwrap();
        assert!(
            said.iter().all(|l| !l.starts_with("r top C: pass")),
            "{at}: {said:?}"
        );
        // Files that may still be needed aren't deleted.
        assert!(w.plays.forgot.lock().unwrap().is_empty(), "{at}");
        let said = w.round().unwrap();
        assert!(said.contains(&"r top C: pass".into()), "{at}: {said:?}");
        assert_eq!(w.plays.commands().len(), 4, "{at}");
    }
}

#[test]
fn job_files_are_deleted_after_all_jobs_finished() {
    let w = World::new();
    w.round().unwrap();
    assert_eq!(w.plays.forgot.lock().unwrap().len(), 4);
    // The checksums of the two build jobs are still available in botq.
    let known: Vec<_> = w.plays.known.lock().unwrap().iter().copied().collect();
    let builds = known.iter().map(|id| w.plays.command(*id));
    assert_eq!(builds.collect::<Vec<_>>(), ["make base", "make top"]);
}

#[test]
fn permanent_errors_are_final() {
    let w = World::new();
    for (how, why) in [("cancelled", "was cancelled"), ("timed_out", "timed out")] {
        w.plays.ends.lock().unwrap().insert("test/top", how);
        w.forge.commit(&[("top/x", how)]);
        let said = w.round().unwrap();
        assert!(
            said[1].starts_with("r top C: fail: ") && said[1].ends_with(why),
            "{said:?}"
        );
        assert!(w.round().unwrap().is_empty());
    }
    w.plays.ends.lock().unwrap().clear();
    w.plays.leaves.lock().unwrap().insert("make top", None);
    w.forge.commit(&[("top/x", "none")]);
    let said = w.round().unwrap();
    assert!(said[1].starts_with("r top C: fail: no top.tar"), "{said:?}");
}

/// An image job has `ask`, and no `uses`.
#[test]
fn image_job_gets_dependency_in_a_field() {
    let jobs = "
botq: 1
jobs:
  base: {where: image, run: [make, base], out: {file: out/base.tar}}
  top: {where: image, ask: {way: pushed, fields: {path: top/Dockerfile}}}
  top-test: {where: scripts, run: [test/top]}
  top-more: {where: scripts, run: [test/more]}
";
    let with = |asks: &str| TWO.replace("first: [base]", &format!("first: [base]{asks}"));
    let w = World::new();
    let good = with(", asks: {base: base, files: base}");
    w.forge.commit(&[(FILE, &good), (JOBS, jobs)]);
    assert_eq!(w.round().unwrap(), ["r base C: pass", "r top C: pass"]);
    let asked = w.plays.asked.lock().unwrap().clone();
    let id = |what: &str| asked.iter().position(|a| a.name.ends_with(what)).unwrap();
    let top = &asked[id("top: build")].job;
    let base = serde_json::json!(id("base: build"));
    let fields = &top.ask.as_ref().unwrap().fields;
    assert_eq!((&fields["base"], &fields["files"]), (&base, &base));
    assert!(top.uses.is_empty() && fields["path"] == "top/Dockerfile");
    assert!(asked[id("top: test-top-test")].job.uses.contains_key("top"));

    for (form, jobs, why) in [
        (with(""), jobs.into(), "has no field for \"base\""),
        (
            good.clone(),
            jobs.replace("path: top/Dockerfile", "base: 7"),
            "already sets \"base\"",
        ),
        (good.clone(), FOUR.into(), "which has no `ask`"),
    ] {
        w.forge.commit(&[(FILE, &form), (JOBS, &jobs)]);
        let said = w.round().unwrap();
        let top = said.iter().find(|l| l.starts_with("r top C: fail: "));
        assert!(top.is_some_and(|l| l.contains(why)), "{said:?}");
    }
}

#[test]
fn builds_and_tests_a_disk() {
    let w = World::new();
    let form = "
mains: 1
images:
  vm: {is: disk, build: base, file: out/vm.qcow2, tests: [top-test], paths: [base]}
";
    w.forge.commit(&[(FILE, form)]);
    w.plays
        .leaves
        .lock()
        .unwrap()
        .insert("make base", Some(disk("one")));
    assert_eq!(w.round().unwrap(), ["r vm C: pass"]);
    // A container that is declared as a disk.
    w.plays
        .leaves
        .lock()
        .unwrap()
        .insert("make base", Some(deck_tar()));
    w.forge.commit(&[("base/x", "2")]);
    assert_eq!(w.round().unwrap(), ["r vm C: fail: vm.qcow2 isn't a qcow2"]);
}

#[test]
fn failed_image_waits_for_change_or_request() {
    let w = World::new();
    w.plays.fails.lock().unwrap().insert("make base");
    w.round().unwrap();
    for _ in 0..3 {
        assert!(w.round().unwrap().is_empty());
    }
    // An unrelated change on main isn't a reason either.
    w.forge.commit(&[("other", "1")]);
    assert!(w.round().unwrap().is_empty());
    assert_eq!(w.plays.commands(), ["make base"]);

    let w = World::new();
    w.plays.fails.lock().unwrap().insert("test/top");
    w.round().unwrap();
    let made = w.made("top");
    let place = Dir::new(&w.home.path().join("place")).unwrap();
    let i = |name: &str| Image {
        repo: made.repo.clone(),
        name: name.into(),
        commit: made.commit.clone(),
    };
    assert!(Shop(&place).again(&i("base")).is_err());
    Shop(&place).again(&i("top")).unwrap();
    assert!(Shop(&place).again(&i("top")).is_err());
    // Its dependency still has its files. They are deleted once the image has passed.
    w.plays.fails.lock().unwrap().clear();
    let base = w.made("base").steps[0].id;
    assert!(!w.plays.forgot.lock().unwrap().contains(&base));
    assert_eq!(w.round_at(None, || 2000).unwrap(), ["r top C: pass"]);
    assert!(w.plays.forgot.lock().unwrap().contains(&base));

    // If the files are gone, the image fails too.
    let w = World::new();
    w.plays.fails.lock().unwrap().insert("test/top");
    w.round().unwrap();
    let base = w.made("base").steps[0].id;
    w.plays.forgot.lock().unwrap().insert(base);
    let place = Dir::new(&w.home.path().join("place")).unwrap();
    let commit = w.made("top").commit;
    let top = Image { commit, ..i("top") };
    Shop(&place).again(&top).unwrap();
    for now in [|| 2000, || 6000, || 10000] {
        w.round_at(None, now).unwrap();
        w.round_at(None, now).unwrap();
    }
    let why = w.made("top").result;
    assert!(why.ends_with("its files are gone, 3 times"), "{why}");
    assert!(w.round_at(None, || 99999).unwrap().is_empty());
}

#[test]
fn job_that_botq_could_not_run_is_retried() {
    let w = World::new();
    w.plays.ends.lock().unwrap().insert("make base", "failed");
    let later = "r base C: later: build: job 0 ended without an exit code";
    for _ in 0..2 {
        assert_eq!(w.round().unwrap()[0], later);
    }
    assert_eq!(w.plays.commands().len(), 1);
    // After an hour, and after another hour.
    for now in [|| 5000, || 9000] {
        w.round_at(None, now).unwrap();
        let said = w.round_at(None, now).unwrap();
        assert!(said[0].contains("base C: "), "{said:?}");
    }
    assert_eq!(w.plays.commands(), ["make base"; 3]);
    assert!(w
        .made("base")
        .result
        .ends_with("without an exit code, 3 times"));
    assert!(w.round_at(None, || 99999).unwrap().is_empty());

    let w = World::new();
    w.plays.ends.lock().unwrap().insert("make base", "failed");
    w.round().unwrap();
    w.plays.ends.lock().unwrap().clear();
    // Within the hour it is still the same job.
    assert_eq!(w.round().unwrap()[0], later);
    assert_eq!(w.round_at(None, || 5000).unwrap()[0], later);
    assert_eq!(
        w.round_at(None, || 5000).unwrap(),
        ["r base C: pass", "r top C: pass"]
    );
}

/// Another image had to wait, so that round deleted nothing.
#[test]
fn files_of_older_commits_are_deleted() {
    let w = World::new();
    w.plays.away.lock().unwrap().insert("make top");
    w.round().unwrap();
    let base = w.made("base").steps[0].id;
    assert!(w.plays.kept.lock().unwrap().contains(&base));
    assert!(!w.plays.forgot.lock().unwrap().contains(&base));
    w.plays.away.lock().unwrap().clear();
    w.forge.commit(&[("base/file", "another")]);
    w.round().unwrap();
    assert!(w.plays.forgot.lock().unwrap().contains(&base));
}

/// Otherwise botq would eventually reject new jobs.
#[test]
fn only_old_job_records_are_deleted() {
    let w = World::new();
    w.round().unwrap();
    let (base, top) = (w.made("base").steps[0].id, w.made("top").steps[0].id);
    let known = || w.plays.known.lock().unwrap().clone();
    assert!(known().contains(&base) && known().contains(&top));
    w.plays.aged.lock().unwrap().insert(base);
    // At the same commit nothing is due, and nothing is deleted.
    w.round().unwrap();
    assert!(known().contains(&base));
    w.forge.commit(&[("base/file", "another")]);
    w.round().unwrap();
    assert!(!known().contains(&base) && known().contains(&top));
}

#[test]
fn build_with_deleted_files_is_repeated() {
    let w = World::new();
    w.plays.emptied.lock().unwrap().insert(0);
    let said = w.round().unwrap();
    assert!(
        said[0].contains("later") && said[0].contains("were deleted"),
        "{said:?}"
    );
    w.round_at(None, || 5000).unwrap();
    let said = w.round_at(None, || 5000).unwrap();
    assert_eq!(said, ["r base C: pass", "r top C: pass"]);
}

#[test]
fn old_files_are_deleted_even_if_round_fails() {
    let w = World::new();
    w.round().unwrap();
    let old = w.made("top").commit;
    for n in ["2", "3", "4"] {
        w.forge.commit(&[("base/x", n)]);
        w.round_at(None, || 2000).unwrap();
    }
    w.forge
        .commit(&[(FILE, &TWO.replace("mains: 1", "mains: 7"))]);
    let git = Git::new(&w.home.path().join("git")).unwrap();
    let place = Dir::new(&w.home.path().join("place")).unwrap();
    let rounds = Rounds {
        git: &git,
        shop: Shop(&place),
        botq: &w.plays,
        now: || 3000,
    };
    let mains = BTreeMap::from([("r".to_string(), w.forge.url())]);
    let mut cleared = None;
    let (did, wrong) = rounds.turn("r", &mains, &mut cleared);
    assert!(wrong.unwrap().contains("version 1"));
    let gone = ["base", "top"].map(|n| format!("r {n} {old}: its file was deleted"));
    assert_eq!(did, gone);
    assert!(cleared.is_some());
    // Not again within the hour.
    assert!(rounds.turn("r", &mains, &mut cleared).0.is_empty());
}

#[test]
fn error_in_one_repository_does_not_block_others() {
    let w = World::new();
    let broken = Forge::empty();
    broken.commit(&[(FILE, "mains: 7")]);
    let git = Git::new(&w.home.path().join("git")).unwrap();
    git.fetch("s", &broken.url()).unwrap();
    let place = Dir::new(&w.home.path().join("place")).unwrap();
    let rounds = Rounds {
        git: &git,
        shop: Shop(&place),
        botq: &w.plays,
        now: || 1000,
    };
    assert!(rounds.round("s").is_err());
    assert_eq!(w.round().unwrap(), ["r base C: pass", "r top C: pass"]);
}

#[test]
fn only_newest_of_several_merges_is_built() {
    let w = World::new();
    w.round().unwrap();
    w.forge.commit(&[("base/x", "2")]);
    w.forge.commit(&[("top/x", "2")]);
    let head = w.forge.commit(&[("other", "2")]);
    assert_eq!(w.round().unwrap(), ["r base C: pass", "r top C: pass"]);
    let asked = w.plays.asked.lock().unwrap();
    assert_eq!(asked.len(), 8);
    assert!(asked[4..].iter().all(|a| a.commit == head));
}
