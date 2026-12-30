//! An environment: where a job can run, and every limit. The operator writes them, one file for each, and they are
//! all that has to be configured before a job. FORMS.md says it in words.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{
    ask::{self, is_name, is_path, Amount, Way},
    job::{is_command, Image, Job, Out},
    pod::Size,
    protocol::{Kept, Use},
    validate::MIB,
    JobId,
};

/// The version of this form, and of a job's.
pub const VERSION: u32 = 1;
/// The end of the name of the namespace in which main's jobs run.
const MAIN: &str = "-main";
/// `botq-jobs` is a namespace of botq's own.
const OURS: &str = "jobs";
/// The most that an environment can say: a week, and a PiB. So nothing that is made of them is too large a number.
const MINUTES_MOST: u64 = 7 * 24 * 60;
const BYTES_MOST: u64 = 1 << 50;
/// How many files a job may leave anywhere: the names of all of them are in the API's memory.
pub const FILES_MOST: u32 = 1999;

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Environment {
    /// VERSION.
    pub botq: u32,
    pub name: String,
    /// What it is for, in a line.
    pub says: String,
    /// What a node must have, in words that only the operator and the nodes give a meaning.
    #[serde(default)]
    pub needs: Vec<String>,
    /// What its walls let through that others hold.
    #[serde(default)]
    pub loosens: Vec<Loosened>,
    /// Jobs run in a namespace of their own. This is always the case for an environment that loosens `root`.
    #[serde(default)]
    pub apart: bool,
    /// The operator's own, for a job that names none: NAME@sha256:DIGEST.
    pub image: String,
    /// The registries, or parts of one, whose images a job may name. Each ends in `/`.
    #[serde(default)]
    pub images: Vec<String>,
    /// The same for images that a job may mount with `uses`.
    #[serde(default)]
    pub mounts: Vec<String>,
    pub size: Sizes,
    /// The most that a job may leave.
    pub out: Most,
    /// Where output files may be sent. By default, any sink that the API's configuration allows for the client.
    #[serde(default)]
    pub to: Option<Ways>,
    /// What its exit codes mean.
    #[serde(default)]
    pub exits: BTreeMap<i32, String>,
    /// If the operator says what runs, and a job only asks.
    #[serde(default)]
    pub closed: Option<Closed>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Loosened {
    /// The device. It alone may be had by any image and any command.
    Kvm,
    /// Root in the pod, and what else that takes.
    Root,
    /// To reach more than the base rule lets.
    Network,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Closed {
    /// The program and its arguments.
    pub run: Vec<String>,
    /// The ways to ask for a job, of which a job names one.
    pub ask: BTreeMap<String, Way>,
    /// The one file that a job has to leave; else any, as `out` has it.
    #[serde(default)]
    pub file: Option<String>,
}

/// What a job gets if it says nothing, and the most that one may say.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Sizes {
    pub usual: Resources,
    pub most: Resources,
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Resources {
    pub cpu: f64,
    pub memory: Amount,
    pub disk: Amount,
    pub minutes: u64,
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Most {
    pub files: u32,
    /// Bytes, of all together.
    pub most: Amount,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Ways {
    /// The default for jobs that don't set one: a sink's name, or `none`.
    pub usual: String,
    /// Other sinks that a job may choose. `none` is always allowed.
    #[serde(default)]
    pub may: Vec<String>,
}

/// A job as it runs, with all that it left out: what its record has.
#[derive(Debug, Clone, PartialEq)]
pub struct Settled {
    pub image: String,
    pub run: Vec<String>,
    /// The earlier jobs whose files it has, by the names of their directories.
    pub uses: BTreeMap<String, JobId>,
    /// Files that the job uses from sinks.
    pub kept: BTreeMap<String, Kept>,
    /// Images that the job mounts, by the names of their directories.
    pub mounts: BTreeMap<String, String>,
    pub size: Size,
    /// The one file that it has to leave, if it is one.
    pub file: Option<String>,
    pub files: u32,
    pub out: u64,
}

/// One line of plain words: it is shown to people.
fn is_line(s: &str) -> bool {
    !s.trim().is_empty() && s.len() <= 200 && !s.chars().any(char::is_control)
}

/// Not by a tag: that could be another image tomorrow. And with its registry: a name without one is some
/// registry's by the node's own settings.
pub(crate) fn is_image(s: &str) -> bool {
    s.split_once("@sha256:").is_some_and(|(name, digest)| {
        is_place(name)
            && !name.ends_with('/')
            && digest.len() == 64
            && digest
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    })
}

/// A registry with at least a `/` behind it.
fn is_place(s: &str) -> bool {
    let Some((host, path)) = s.split_once('/') else {
        return false;
    };
    let plain = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit() || b"._-".contains(&b);
    host.starts_with(|c: char| c.is_ascii_alphanumeric())
        && host.contains(['.', ':'])
        && host.bytes().all(|b| plain(b) || b == b':')
        && path.bytes().all(|b| plain(b) || b == b'/')
        && !s.contains("//")
        && path.split('/').all(|p| !p.starts_with('.'))
}

/// Checks that an image is given by digest and comes from one of the listed places.
fn from(places: &[String], name: &str) -> Result<(), String> {
    if !is_image(name) {
        return Err("one by its digest, HOST/NAME@sha256:DIGEST".into());
    }
    match places.iter().any(|p| name.starts_with(p)) {
        true => Ok(()),
        false if places.is_empty() => Err("a job can't name one here".into()),
        false => Err(format!("only from {}", places.join(", "))),
    }
}

impl Sizes {
    fn check(&self) -> Result<(), String> {
        let (u, m) = (&self.usual, &self.most);
        let cpus = u.cpu >= 0.001 && u.cpu <= m.cpu && m.cpu <= 1024.0;
        let rest = [
            (u.memory.0, m.memory.0, BYTES_MOST),
            (u.disk.0, m.disk.0, BYTES_MOST),
            (u.minutes, m.minutes, MINUTES_MOST),
        ];
        match cpus && rest.iter().all(|(u, m, cap)| *u > 0 && u <= m && m <= cap) {
            true => Ok(()),
            false => Err(
                "what is usual has to be above zero, and `most` at least that, with a week and \
                          1024 CPUs at the most"
                    .into(),
            ),
        }
    }
}

impl Environment {
    /// Whether it is one. The first thing that is wrong, if any.
    pub fn check(&self) -> Result<(), String> {
        let at = |what: &str, e: String| format!("{what}: {e}");
        if self.botq != VERSION {
            return Err(format!(
                "botq: this is version {VERSION} of the form, and not {}",
                self.botq
            ));
        }
        if !is_name(&self.name, b'-') || self.name.ends_with(MAIN) {
            return Err(format!(
                "name: lower-case letters, digits and `-`, 32 at most, with no `{MAIN}` at its end"
            ));
        }
        if self.name == OURS {
            return Err(format!("name: `botq-{OURS}` is botq's own"));
        }
        if !is_line(&self.says) {
            return Err("says: one line, 200 bytes at most".into());
        }
        if let Some(n) = self.needs.iter().find(|n| !is_name(n, b'-')) {
            return Err(format!("needs: {n:?} isn't a word of a-z, 0-9 and `-`"));
        }
        // By that label every job finds the build nodes.
        if self.needs.iter().any(|n| n == "role") {
            return Err("needs: `role` is botq's own word".into());
        }
        if self.loosens.contains(&Loosened::Kvm) && !self.needs.iter().any(|n| n == "kvm") {
            return Err(
                "loosens: with kvm it `needs` kvm too: not every node has the device".into(),
            );
        }
        if !is_image(&self.image) {
            return Err("image: one by its digest, HOST/NAME@sha256:DIGEST".into());
        }
        for (what, places) in [("images", &self.images), ("mounts", &self.mounts)] {
            if let Some(i) = places.iter().find(|i| !is_place(i) || !i.ends_with('/')) {
                return Err(format!(
                    "{what}: {i:?} is no registry, or part of one, with a `/` at its end"
                ));
            }
        }
        self.size.check().map_err(|e| at("size", e))?;
        if self.out.most.0 > BYTES_MOST || self.out.files > FILES_MOST {
            return Err(format!("out: {FILES_MOST} files at most, and a PiB"));
        }
        if let Some(to) = &self.to {
            let mut all = to.may.iter().chain([&to.usual]);
            if let Some(n) = all.find(|n| !is_name(n, b'-')) {
                return Err(format!("to: {n:?} isn't the name of a sink"));
            }
        }
        if let Some((code, _)) = self
            .exits
            .iter()
            .find(|(c, says)| !(1..=255).contains(*c) || !is_line(says))
        {
            return Err(format!(
                "exits: {code}: a code from 1 to 255, and one line of what it means"
            ));
        }
        match &self.closed {
            None if self.loosens.iter().any(|l| *l != Loosened::Kvm) => Err(
                "loosens: with more than kvm it has to be `closed`: what runs is the operator's"
                    .into(),
            ),
            None => Ok(()),
            Some(_) if !self.images.is_empty() => {
                Err("images: a closed one has its own image and no other".into())
            }
            Some(_) if !self.mounts.is_empty() => {
                Err("mounts: in a closed one a job says no `uses`".into())
            }
            Some(c) => {
                is_command(&c.run).map_err(|e| at("closed: run", e))?;
                ask::check(&c.ask).map_err(|e| at("closed: ask", e))?;
                match &c.file {
                    // As root it can forge how it ended, so its word alone says nothing.
                    None if self.loosens.contains(&Loosened::Root) => Err(
                        "closed: file: with root a job has to leave something to look at".into(),
                    ),
                    Some(f) if f == "." || !is_path(f) => {
                        Err("closed: file: a path inside what the job leaves".into())
                    }
                    _ => Ok(()),
                }
            }
        }
    }

    /// The job as it would run here, or why it can't. `source` is whether it has a commit. Whose the jobs are that it
    /// uses, and whether they are there, isn't known here.
    pub fn takes(&self, job: &Job, source: bool) -> Result<Settled, String> {
        self.settled(job, source)
            .map_err(|e| format!("{}: {e}", self.name))
    }

    fn settled(&self, job: &Job, source: bool) -> Result<Settled, String> {
        let size = self.size_of(job)?;
        let most = self.out.most.0;
        if let Some(c) = &self.closed {
            for (what, there) in [
                ("image", job.image.is_some()),
                ("run", !job.run.is_empty()),
                ("uses", !job.uses.is_empty()),
                ("out", job.out.as_ref().is_some_and(Out::is_said)),
            ] {
                if there {
                    return Err(format!("{what} is the operator's here"));
                }
            }
            let ways: Vec<&str> = c.ask.keys().map(String::as_str).collect();
            let asked = job
                .ask
                .as_ref()
                .ok_or_else(|| format!("it is asked in one of these ways: {}", ways.join(", ")))?;
            let uses = asked
                .check(&c.ask, source)
                .map_err(|e| format!("ask: {e}"))?;
            return Ok(Settled {
                image: self.image.clone(),
                run: c.run.clone(),
                uses,
                kept: BTreeMap::new(),
                mounts: BTreeMap::new(),
                size,
                files: c.file.as_ref().map_or(self.out.files, |_| 1),
                file: c.file.clone(),
                out: most,
            });
        }
        if job.ask.is_some() {
            return Err("ask: a job says its command here, `run`".into());
        }
        is_command(&job.run).map_err(|e| format!("run: {e}"))?;
        let image = match &job.image {
            None => &self.image,
            Some(Image::Registry(name)) => {
                from(&self.images, name).map_err(|e| format!("image: {e}"))?;
                name
            }
        };
        let (mut uses, mut kept, mut mounts) = (BTreeMap::new(), BTreeMap::new(), BTreeMap::new());
        for (dir, used) in &job.uses {
            match used {
                Use::Job(id) => {
                    uses.insert(dir.clone(), *id);
                }
                Use::Kept(k) => {
                    kept.insert(dir.clone(), k.clone());
                }
                Use::Image(name) => {
                    from(&self.mounts, name).map_err(|e| format!("uses: {dir}: {e}"))?;
                    mounts.insert(dir.clone(), name.clone());
                }
            }
        }
        let (file, files, out) = match &job.out {
            None => (None, 0, 0),
            Some(o) => {
                o.check().map_err(|e| format!("out: {e}"))?;
                let files = o.files.unwrap_or(1);
                let bytes = o.most.map_or(most, |m| m.0);
                if files > self.out.files || bytes > most {
                    return Err(format!(
                        "out: {} files at most, and {most} bytes",
                        self.out.files
                    ));
                }
                (o.file.clone(), files, bytes)
            }
        };
        Ok(Settled {
            image: image.clone(),
            run: job.run.clone(),
            uses,
            kept,
            mounts,
            size,
            file,
            files,
            out,
        })
    }

    fn size_of(&self, job: &Job) -> Result<Size, String> {
        let (u, m, j) = (&self.size.usual, &self.size.most, &job.size);
        let cpu = j.cpu.unwrap_or(u.cpu);
        // One that is no number is under nothing.
        if !(cpu >= 0.001 && cpu <= m.cpu) {
            return Err(format!("size: cpu: above 0 and {} at most", m.cpu));
        }
        let of = |what: &str, wanted: Option<u64>, usual: u64, most: u64, shown: String| {
            let n = wanted.unwrap_or(usual);
            match n > 0 && n <= most {
                true => Ok(n),
                false => Err(format!("size: {what}: above 0 and {shown} at most")),
            }
        };
        let mib = |a: Amount| format!("{}Mi", a.0 / MIB);
        let bytes = |what, wanted: Option<Amount>, usual: Amount, most: Amount| {
            of(what, wanted.map(|a| a.0), usual.0, most.0, mib(most))
        };
        let minutes = of(
            "minutes",
            j.minutes,
            u.minutes,
            m.minutes,
            m.minutes.to_string(),
        )?;
        Ok(Size {
            cpu_milli: (cpu * 1000.0).round() as u64,
            memory: bytes("memory", j.memory, u.memory, m.memory)?,
            disk: bytes("disk", j.disk, u.disk, m.disk)?,
            timeout_secs: minutes * 60,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn image(name: &str) -> String {
        format!("{name}@sha256:{}", "0a".repeat(32))
    }

    /// Any command, in images of two places.
    fn plain() -> Value {
        json!({
            "botq": 1, "name": "plain", "says": "Any program", "needs": ["kvm"], "loosens": ["kvm"],
            "image": image("a.example/usual"), "images": ["a.example/team/", "b.example:5000/"],
            "size": {"usual": {"cpu": 0.5, "memory": "64Mi", "disk": "1Gi", "minutes": 1},
                     "most": {"cpu": 2, "memory": "1Gi", "disk": "2Gi", "minutes": 5}},
            "out": {"files": 3, "most": "1Mi"},
            "exits": {"3": "it was told to fail"}})
    }

    /// The operator's command, and every form of field.
    fn shut() -> Value {
        let mut e = plain();
        e["name"] = json!("shut");
        e["loosens"] = json!(["root", "network"]);
        e["images"] = json!([]);
        e["closed"] = json!({
            "run": ["/usr/local/bin/toy", "now"], "file": "made.tar",
            "ask": {
                "all": {"source": "pushed", "fields": {
                    "path": {"is": "path"},
                    "commit": {"is": "commit", "optional": true},
                    "url": {"is": "https", "optional": true},
                    "word": {"is": "word", "most": 5, "optional": true},
                    "number": {"is": "number", "least": 2, "most": 9, "optional": true},
                    "choice": {"is": "choice", "of": ["a", "b"], "optional": true},
                    "text": {"is": "text", "most": "1Ki", "optional": true},
                    "list": {"is": "list", "most": 2, "optional": true},
                    "job": {"is": "job", "optional": true}}},
                "nothing": {}}});
        e
    }

    fn read(v: Value) -> Result<Environment, String> {
        let e: Environment = serde_json::from_value(v).map_err(|e| e.to_string())?;
        e.check().map(|()| e)
    }

    /// `v`, with the value at a JSON pointer another one, or gone.
    fn with(mut all: Value, at: &str, v: Value) -> Value {
        let (parent, key) = at.rsplit_once('/').expect("a pointer");
        let parent = all.pointer_mut(parent).expect("its parent");
        match v {
            Value::Null => drop(parent.as_object_mut().expect("an object").remove(key)),
            v => parent[key] = v,
        }
        all
    }

    fn job(v: Value) -> Job {
        serde_json::from_value(v).expect("a job")
    }

    #[test]
    fn an_environment() {
        let e = read(plain()).expect("plain");
        assert_eq!(e.size.most.disk, Amount(2 << 30));
        for (at, v, says) in [
            ("/botq", json!(2), "version 1"),
            ("/botq", Value::Null, "botq"),
            ("/colour", json!("red"), "colour"),
            ("/name", json!("Plain"), "name"),
            ("/name", json!("plain-main"), "-main"),
            ("/name", json!("jobs"), "botq-jobs"),
            ("/name", json!("../plain"), "name"),
            ("/says", json!("two\nlines"), "says"),
            ("/needs", json!(["a b"]), "needs"),
            ("/needs", json!(["kvm", "big-"]), "big-"),
            ("/name", json!("plain-"), "name"),
            ("/needs", json!(["kvm", "role"]), "own word"),
            ("/needs", json!([]), "not every node"),
            ("/loosens", json!(["all"]), "all"),
            ("/apart", json!("yes"), "yes"),
            ("/loosens", json!(["kvm", "root"]), "closed"),
            ("/loosens", json!(["network"]), "closed"),
            ("/image", Value::Null, "image"),
            ("/image", json!("a.example/usual:1"), "digest"),
            ("/image", json!(image("usual")), "digest"),
            ("/image", json!(image("team/usual")), "digest"),
            ("/images", json!(["a.example"]), "a.example"),
            ("/images", json!(["a.example/team"]), "team"),
            ("/images", json!(["team/"]), "team"),
            ("/images", json!([""]), "images"),
            ("/size/usual/cpu", json!(0), "size"),
            ("/size/usual/cpu", json!(3), "size"),
            ("/size/usual/disk", json!("3Gi"), "size"),
            ("/size/usual/disk", json!("3GB"), "3GB"),
            ("/size/usual/disk", json!("+3Gi"), "+3Gi"),
            ("/size/most/disk", json!("99999999999Gi"), "99999999999Gi"),
            ("/size/most/disk", json!(1u64 << 51), "size"),
            ("/size/most/minutes", json!(u64::MAX), "size"),
            ("/size/most/minutes", Value::Null, "minutes"),
            ("/out", json!({"files": 1}), "most"),
            ("/out", json!({"files": 2000, "most": 1}), "1999"),
            ("/exits", json!({"0": "well"}), "255"),
            ("/exits", json!({"256": "none"}), "255"),
            ("/exits", json!({"-1": "none"}), "255"),
        ] {
            let e = read(with(plain(), at, v.clone())).expect_err(&format!("{at} {v}"));
            assert!(e.contains(says), "{at} {v}: {e}");
        }
    }

    #[test]
    fn a_closed_one() {
        read(shut()).expect("shut");
        let x = "/closed/ask/all/fields/x";
        for (at, v, says) in [
            ("/closed", Value::Null, "closed"),
            ("/images", json!(["a.example/"]), "images"),
            ("/closed/colour", json!(1), "colour"),
            ("/closed/run", json!([]), "run"),
            ("/closed/file", json!("../a"), "file"),
            ("/closed/file", json!("."), "file"),
            ("/closed/file", Value::Null, "with root"),
            ("/closed/ask", json!({}), "ask"),
            ("/closed/ask/A", json!({}), "\"A\""),
            ("/closed/ask/all/source", json!("mine"), "mine"),
            ("/closed/ask/all/colour", json!(1), "colour"),
            ("/closed/ask/all/fields/a-b", json!({"is": "word"}), "a-b"),
            (x, json!({"is": "image"}), "image"),
            (x, json!({"is": "word", "of": ["a"]}), "`of`"),
            (x, json!({"is": "path", "most": 3}), "`most`"),
            (x, json!({"is": "word", "least": 3}), "`least`"),
            (x, json!({"is": "word", "colour": 3}), "colour"),
            (x, json!({"is": "text"}), "`most`"),
            (x, json!({"is": "text", "most": "65Ki"}), "65536"),
            (x, json!({"is": "list", "most": 0}), "256"),
            (x, json!({"is": "number", "least": 3, "most": 2}), "over"),
            (x, json!({"is": "choice"}), "`of`"),
            (x, json!({"is": "choice", "of": ["-a"]}), "choice"),
        ] {
            let e = read(with(shut(), at, v.clone())).expect_err(&format!("{at} {v}"));
            assert!(e.contains(says), "{at} {v}: {e}");
        }
    }

    #[test]
    fn mounted_image_must_be_from_listed_source() {
        let asked = |mounts: Value, name: &str| {
            let mut e = plain();
            e["mounts"] = mounts;
            let e: Environment = serde_json::from_value(e).expect("an environment");
            e.check()?;
            let uses = json!({"disk": {"image": name}, "first": {"job": 4}});
            let job = json!({"where": "plain", "run": ["a"], "uses": uses});
            let job: Job = serde_json::from_value(job).expect("a job");
            job.check()?;
            e.takes(&job, false)
        };
        let good = image("c.example/disks/base");
        let s = asked(json!(["c.example/disks/"]), &good).expect("taken");
        assert_eq!(s.mounts, [("disk".into(), good.clone())].into());
        assert_eq!(s.uses, [("first".into(), 4)].into());
        for (mounts, name, says) in [
            (json!([]), good.as_str(), "uses: disk: a job can't name one"),
            // `images` and `mounts` are separate lists.
            (
                json!(["c.example/disks/"]),
                &image("a.example/team/x"),
                "only from c.example/disks/",
            ),
            (
                json!(["c.example/disks/"]),
                &image("c.example/disks-of-others/x"),
                "only from",
            ),
            (
                json!(["c.example/disks/"]),
                "c.example/disks/base:latest",
                "by its digest",
            ),
            (json!(["c.example/disks"]), &good, "mounts: "),
        ] {
            let e = asked(mounts, name).expect_err(name);
            assert!(e.contains(says), "{e}");
        }
        let mut e = shut();
        e["mounts"] = json!(["c.example/"]);
        let e: Environment = serde_json::from_value(e).expect("an environment");
        assert!(e.check().expect_err("closed").starts_with("mounts: "));
    }

    #[test]
    fn a_way_has_no_more_jobs_than_uses() {
        let e = |n: usize| {
            let of = (0..n).map(|i| (format!("job{i}"), json!({"is": "job", "optional": true})));
            let fields = Value::Object(of.collect());
            read(with(shut(), "/closed/ask/all/fields", fields))
        };
        assert!(e(8).is_ok());
        assert!(e(9).is_err_and(|e| e.contains("8 fields that are jobs")));
    }

    #[test]
    fn a_job_has_what_it_says_and_the_rest_is_usual() {
        let e = read(plain()).expect("plain");
        let least = json!({"where": "plain", "run": ["cargo", "test", ""]});
        assert_eq!(
            e.takes(&job(least.clone()), true),
            Ok(Settled {
                image: image("a.example/usual"),
                run: ["cargo", "test", ""].map(String::from).into(),
                uses: BTreeMap::new(),
                kept: BTreeMap::new(),
                mounts: BTreeMap::new(),
                size: Size {
                    cpu_milli: 500,
                    memory: 64 << 20,
                    disk: 1 << 30,
                    timeout_secs: 60
                },
                file: None,
                files: 0,
                out: 0,
            })
        );
        let mut all = least.clone();
        all["image"] = json!({"registry": image("a.example/team/x")});
        all["size"] = json!({"cpu": 2, "minutes": 5});
        all["out"] = json!({"file": "a/b", "most": 7});
        all["uses"] = json!({"disk": {"job": 4}});
        let s = e.takes(&job(all), false).expect("a job");
        assert_eq!(s.uses, [("disk".into(), 4)].into());
        assert_eq!(s.image, image("a.example/team/x"));
        assert_eq!((s.size.cpu_milli, s.size.memory), (2000, 64 << 20));
        assert_eq!((s.size.timeout_secs, s.files, s.out), (300, 1, 7));
        assert_eq!(s.file.as_deref(), Some("a/b"));

        for (at, v, says) in [
            ("/run", json!([]), "run"),
            ("/run", json!([""]), "run"),
            ("/run", json!(["a", "b\u{0}"]), "run"),
            ("/run", json!(["a", "\u{1b}[31m"]), "control"),
            ("/ask", json!({"way": "all"}), "ask"),
            (
                "/image",
                json!({"registry": image("a.example/other/x")}),
                "only from",
            ),
            (
                "/image",
                json!({"registry": image("a.example/teamx/x")}),
                "only from",
            ),
            (
                "/image",
                json!({"registry": image("a.example/team/../other/x")}),
                "digest",
            ),
            (
                "/image",
                json!({"registry": "a.example/team/x:1"}),
                "digest",
            ),
            ("/image", json!({"registry": image("ubuntu")}), "digest"),
            ("/size", json!({"cpu": 2.5}), "cpu"),
            ("/size", json!({"cpu": 0}), "cpu"),
            ("/size", json!({"memory": "2Gi"}), "1024Mi"),
            ("/size", json!({"disk": 0}), "disk"),
            ("/size", json!({"minutes": 6}), "5 at most"),
            ("/size", json!({"minutes": u64::MAX}), "5 at most"),
            ("/out", json!({"files": 4}), "3 files"),
            ("/out", json!({"files": 1, "most": "2Mi"}), "1048576"),
            ("/out", json!({}), "out"),
            ("/out", json!({"file": "a", "files": 1}), "out"),
            ("/out", json!({"file": "../a"}), "out"),
        ] {
            let e = e
                .takes(&job(with(least.clone(), at, v.clone())), true)
                .expect_err(&format!("{at} {v}"));
            assert!(
                e.contains(says) && e.starts_with("plain: "),
                "{at} {v}: {e}"
            );
        }
        let none = read(with(plain(), "/images", json!([]))).expect("plain");
        let named = with(
            least,
            "/image",
            json!({"registry": image("a.example/team/x")}),
        );
        assert!(none
            .takes(&job(named), true)
            .is_err_and(|e| e.contains("can't name")));
    }

    #[test]
    fn a_closed_one_is_only_asked() {
        let e = read(shut()).expect("shut");
        let asked = |fields: Value| {
            let ask = json!({"way": "all", "fields": fields});
            e.takes(&job(json!({"where": "shut", "ask": ask})), true)
        };
        let s = asked(json!({"path": "."})).expect("a job");
        assert_eq!(s.run, ["/usr/local/bin/toy", "now"]);
        assert_eq!(
            (s.file.as_deref(), s.files, s.out),
            (Some("made.tar"), 1, 1 << 20)
        );
        let all = json!({"path": "a/b-c", "commit": "0a".repeat(20), "url": "https://a.example/b?c=d@e",
            "word": "a.b_c", "number": 9, "choice": "b", "text": "$(x)\n`y` {{z}}", "list": ["--x", ""],
            "job": 7});
        // Nothing of it gets into what the job is, but for an earlier job whose files it has.
        let uses = [("job".into(), 7)].into();
        assert_eq!(asked(all), Ok(Settled { uses, ..s }));
        for (field, bad) in [
            ("path", json!("")),
            ("path", json!("/a")),
            ("path", json!("a/../b")),
            ("path", json!("a//b")),
            ("path", json!("a\nb")),
            ("path", json!("-a")),
            ("path", json!(1)),
            ("commit", json!("main")),
            ("commit", json!("0A".repeat(20))),
            ("url", json!("http://a.example")),
            ("url", json!("https://")),
            ("url", json!("https://me:key@a.example/b")),
            ("url", json!("https://a.example\\@b.example")),
            ("url", json!("https://a.example/ b")),
            ("word", json!("-a")),
            ("word", json!("a b")),
            ("word", json!("")),
            ("word", json!("abcdef")),
            ("number", json!(1)),
            ("number", json!(10)),
            ("number", json!(-3)),
            ("number", json!(2.5)),
            ("number", json!("3")),
            ("choice", json!("c")),
            ("text", json!("a\0b")),
            ("text", json!("a".repeat(1025))),
            ("list", json!("a")),
            ("list", json!(["a", 1])),
            ("list", json!(["a", "b", "c"])),
            ("list", json!(["a".repeat(4097)])),
            ("job", json!("7")),
            ("colour", json!("red")),
        ] {
            let mut fields = json!({"path": "a"});
            fields[field] = bad.clone();
            let e = asked(fields).expect_err(&format!("{field} {bad}"));
            assert!(e.contains(field), "{field} {bad}: {e}");
        }
        assert!(asked(json!({})).is_err_and(|e| e.contains("path is missing")));

        let nothing = json!({"where": "shut", "ask": {"way": "nothing"}});
        assert!(e.takes(&job(nothing.clone()), false).is_ok());
        assert!(e
            .takes(&job(nothing.clone()), true)
            .is_err_and(|e| e.contains("no commit")));
        let all = with(
            nothing.clone(),
            "/ask",
            json!({"way": "all", "fields": {"path": "a"}}),
        );
        assert!(e
            .takes(&job(all), false)
            .is_err_and(|e| e.contains("needs a commit")));
        for (at, v, says) in [
            ("/ask", Value::Null, "all, nothing"),
            ("/ask", json!({"way": "some"}), "all, nothing"),
            ("/run", json!(["true"]), "run is the operator's"),
            (
                "/image",
                json!({"registry": "x"}),
                "image is the operator's",
            ),
            ("/uses", json!({"a": {"job": 1}}), "uses is the operator's"),
            ("/out", json!({"files": 1}), "out is the operator's"),
        ] {
            let e = e
                .takes(&job(with(nothing.clone(), at, v.clone())), false)
                .expect_err(&format!("{at} {v}"));
            assert!(e.contains(says), "{at} {v}: {e}");
        }
        // Its size is the job's own.
        let sized = with(nothing, "/size", json!({"minutes": 3}));
        let s = e.takes(&job(sized), false).expect("a job");
        assert_eq!(s.size.timeout_secs, 180);
    }
}
