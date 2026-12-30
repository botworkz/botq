//! A job, as whoever wants it says it: a repository, under names in its `botq.yaml`, or a call. The form is the same in
//! both. It only chooses what an environment offers. FORMS.md says it in words.

use std::{collections::BTreeMap, fmt};

use serde::{
    de::{self, value::MapAccessDeserializer},
    Deserialize, Deserializer, Serialize,
};

use crate::{
    ask::{is_name, is_path, is_word, once, Amount, Asked},
    environment::VERSION,
    protocol::Use,
    sink::{is_sum, To},
};

/// The repository's file, at the top of a commit.
pub const FILE: &str = "botq.yaml";
/// The most that it may have, in bytes.
pub const FILE_MOST: usize = 64 << 10;
/// The most that a job has, as JSON: it stands in an annotation of the Kubernetes Job, and all of an object's
/// annotations have 256 KiB.
pub const JOB_MOST: usize = 128 << 10;
/// The maximum number of entries in `uses`.
pub(crate) const USES_MOST: usize = 8;
/// Of a job's name in a repository's file.
pub const NAME_MOST: usize = 100;

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Job {
    /// The environment's name.
    #[serde(rename = "where")]
    pub on: String,
    /// The environment's own, if it says none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<Image>,
    /// The program and its arguments, which no shell of ours sees.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub run: Vec<String>,
    /// In place of `run`, where the environment is closed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ask: Option<Asked>,
    /// What it doesn't say is the environment's usual.
    #[serde(default)]
    pub size: Wanted,
    /// Output files of earlier jobs, files from sinks, and images to mount. Each has a directory of this name.
    #[serde(
        default,
        skip_serializing_if = "BTreeMap::is_empty",
        deserialize_with = "once"
    )]
    pub uses: BTreeMap<String, Use>,
    /// What it leaves. Without it that is its log alone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub out: Option<Out>,
}

impl Job {
    /// Returns false if the job uses fields from version 2: `to`, or files and images in `uses`.
    pub(crate) fn is_of_version_1(&self) -> bool {
        let sent = self.out.as_ref().is_some_and(|o| o.to.is_some());
        !sent && self.uses.values().all(|u| matches!(u, Use::Job(_)))
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Image {
    /// HOST/NAME@sha256:DIGEST, from a place that the environment lists.
    Registry(String),
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Default)]
#[serde(deny_unknown_fields)]
pub struct Wanted {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub minutes: Option<u64>,
}

/// Exactly one file, without which the job has failed, or up to so many.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Out {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub files: Option<u32>,
    /// Bytes, of all together. If it isn't said, what the environment allows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub most: Option<Amount>,
    /// Where to send the output files once the job has succeeded. The default is set by the operator.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<To>,
}

/// What a call names: a job of its commit's `botq.yaml`, or one that it says in full. Never a name with changes to
/// it: then a name would say nothing of what ran.
#[derive(Serialize, Debug, Clone, PartialEq)]
#[serde(untagged)]
pub enum Which {
    Named(String),
    Whole(Box<Job>),
}

/// By hand, as serde's own way for these gives no reason when it refuses one.
impl<'de> Deserialize<'de> for Which {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Either;
        impl<'de> de::Visitor<'de> for Either {
            type Value = Which;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                write!(f, "the name of a job in {FILE}, or a whole job")
            }
            fn visit_str<E: de::Error>(self, s: &str) -> Result<Which, E> {
                Ok(Which::Named(s.into()))
            }
            fn visit_map<A: de::MapAccess<'de>>(self, m: A) -> Result<Which, A::Error> {
                Job::deserialize(MapAccessDeserializer::new(m)).map(|j| Which::Whole(Box::new(j)))
            }
        }
        d.deserialize_any(Either)
    }
}

/// `botq.yaml`.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Jobs {
    /// VERSION.
    pub botq: u32,
    pub jobs: BTreeMap<String, Job>,
}

/// Words, the first of them a program.
pub(crate) fn is_command(run: &[String]) -> Result<(), String> {
    if run.first().is_none_or(|p| p.is_empty()) {
        return Err("a program and its arguments".into());
    }
    let bad = |c: char| c.is_control() && !matches!(c, '\n' | '\t');
    match run.iter().any(|w| w.contains(bad)) {
        true => Err("a word has no control characters but tabs and line ends".into()),
        false => Ok(()),
    }
}

impl Out {
    /// Whether anything is set about the files themselves, not only where to send them.
    pub(crate) fn is_said(&self) -> bool {
        self.file.is_some() || self.files.is_some() || self.most.is_some()
    }

    pub(crate) fn check(&self) -> Result<(), String> {
        match (&self.file, self.files) {
            (Some(f), None) if f != "." && is_path(f) => Ok(()),
            (None, Some(_)) => Ok(()),
            _ => Err("either `file`, a path, or `files`, how many at most".into()),
        }
    }
}

impl Job {
    /// What can be said of it without its environment, which says the rest by `Environment::takes`.
    pub fn check(&self) -> Result<(), String> {
        if !is_name(&self.on, b'-') {
            return Err("where: the name of an environment".into());
        }
        if self.run.is_empty() == self.ask.is_none() {
            return Err(
                "it has either a command, `run`, or in a closed environment an `ask`".into(),
            );
        }
        if let Some(name) = self.uses.keys().find(|n| !is_name(n, b'-')) {
            return Err(format!("uses: {name:?} isn't a name of a-z, 0-9 and `-`"));
        }
        if let Some(to) = self.out.as_ref().and_then(|o| o.to.as_ref()) {
            to.check().map_err(|e| format!("out: {e}"))?;
        }
        for (name, used) in &self.uses {
            let Use::Kept(k) = used else { continue };
            let why = match () {
                _ if !is_sum(&k.sha256) => "sha256: 64 hex digits, in lower case",
                _ if k.from.as_ref().is_some_and(|f| !is_name(f, b'-')) => "from: a sink's name",
                _ if k.path == "." || !is_path(&k.path) => "path: one inside the directory",
                _ => continue,
            };
            return Err(format!("uses: {name}: {why}"));
        }
        if self.uses.len() > USES_MOST {
            return Err(format!("uses: {USES_MOST} at most"));
        }
        let long = serde_json::to_vec(self).map_or(usize::MAX, |v| v.len());
        match long > JOB_MOST {
            true => Err(format!(
                "it has {long} bytes as JSON, and {JOB_MOST} is the most"
            )),
            false => Ok(()),
        }
    }
}

impl Jobs {
    /// The first thing that is wrong, if any.
    pub fn check(&self) -> Result<(), String> {
        if self.botq != VERSION {
            return Err(format!(
                "botq: this is version {VERSION} of the form, and not {}",
                self.botq
            ));
        }
        for (name, job) in &self.jobs {
            if !is_word(name) || name.len() > NAME_MOST {
                return Err(format!(
                    "jobs: a name has letters, digits, `.`, `_` and `-`, {NAME_MOST} at most"
                ));
            }
            job.check().map_err(|e| format!("jobs: {name}: {e}"))?;
            if job.uses.values().any(|u| matches!(u, Use::Job(_))) {
                return Err(format!(
                    "jobs: {name}: uses: a job's number means nothing in a commit"
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn jobs(v: Value) -> Result<Jobs, String> {
        let j: Jobs = serde_json::from_value(v).map_err(|e| e.to_string())?;
        j.check().map(|()| j)
    }

    #[test]
    fn a_repository_says_its_jobs_by_name() {
        let test = json!({"where": "rust", "run": ["cargo", "test", "--locked"]});
        let of = |job: &Value| json!({"botq": 1, "jobs": {"test": job}});
        let j = jobs(of(&test)).expect("its jobs");
        assert_eq!(j.jobs["test"].run[0], "cargo");
        // A checksum is valid in any commit.
        let mut uses = test.clone();
        uses["uses"] = json!({"disk": {"sha256": "0a".repeat(32), "from": "garage"}});
        let j2 = jobs(of(&uses)).expect("its jobs");
        assert_eq!(
            serde_json::to_value(&j2.jobs["test"].uses).expect("json"),
            uses["uses"]
        );
        assert_eq!(
            serde_json::to_value(&j.jobs["test"].out).expect("json"),
            Value::Null
        );
        for (key, v, says) in [
            ("where", json!("Rust"), "where"),
            ("on", json!("rust"), "on"),
            ("run", json!([]), "either"),
            ("run", json!("cargo test"), "sequence"),
            ("ask", json!({"way": "a"}), "either"),
            ("uses", json!({"disk": {"job": 4}}), "number"),
            ("uses", json!({"../disk": {"job": 4}}), "../disk"),
            ("uses", json!({"disk": {"sha256": "0a"}}), "64 hex"),
            ("uses", json!({"disk": {}}), "either"),
            (
                "uses",
                json!({"disk": {"job": 4, "sha256": "0a".repeat(32)}}),
                "either",
            ),
            (
                "uses",
                json!({"disk": {"sha256": "0a".repeat(32), "path": "../a"}}),
                "path",
            ),
            ("image", json!("a.example/x"), "a.example/x"),
            ("image", json!({"tag": "a"}), "tag"),
            ("size", json!({"cpus": 2}), "cpus"),
            ("run", json!(["a".repeat(JOB_MOST)]), "131072"),
        ] {
            let mut job = test.clone();
            job[key] = v.clone();
            let e = jobs(of(&job)).expect_err(&format!("{key} {v}"));
            assert!(e.contains(says), "{key}: {e}");
        }
        assert!(jobs(json!({"botq": 2, "jobs": {}})).is_err_and(|e| e.contains("version 1")));
        assert!(jobs(json!({"botq": 1, "jobs": {"a b": test}})).is_err_and(|e| e.contains("name")));
    }

    #[test]
    fn a_call_has_a_name_or_a_whole_job() {
        let read = |v: Value| serde_json::from_value::<Which>(v).map_err(|e| e.to_string());
        assert_eq!(read(json!("test")), Ok(Which::Named("test".into())));
        let whole = json!({"where": "plain", "run": ["true"], "uses": {"disk": {"job": 4}}});
        let Ok(Which::Whole(job)) = read(whole) else {
            panic!("a whole job");
        };
        assert_eq!((job.check(), &job.uses["disk"]), (Ok(()), &Use::Job(4)));
        // An image digest never changes, so a commit may refer to one. A job number is not allowed there.
        for (used, right) in [
            (json!({"image": "a.example/b@sha256:1"}), true),
            (json!({"job": 4}), false),
        ] {
            let one = json!({"where": "plain", "run": ["true"], "uses": {"disk": used}});
            let all = jobs(json!({"botq": 1, "jobs": {"one": one}}));
            assert_eq!(all.is_ok(), right, "{all:?}");
        }
        let back = serde_json::to_value(Which::Whole(job.clone())).expect("json");
        assert_eq!(read(back), Ok(Which::Whole(job)));
        for twice in [
            r#"{"where": "a", "ask": {"way": "b", "fields": {"c": 1, "c": 2}}}"#,
            r#"{"where": "a", "run": ["b"], "uses": {"c": {"job": 1}, "c": {"job": 2}}}"#,
        ] {
            let e = serde_json::from_str::<Which>(twice).expect_err("refused");
            assert!(e.to_string().contains("twice"), "{e}");
        }
        // The reason is the one that helps.
        let e = read(json!({"where": "plain", "run": ["true"], "colour": 1})).expect_err("refused");
        assert!(e.contains("colour"), "{e}");
        assert!(read(json!(4)).is_err_and(|e| e.contains("botq.yaml")));
    }
}
