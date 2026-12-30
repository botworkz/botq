//! What a closed environment may be asked: ways, each with fields. FORMS.md says it in words.
//!
//! A job gives values for fields that the environment has named. They are checked here, and handed to the job as a
//! file. None of them ever becomes a part of the pod or of the command.

use std::{collections::BTreeMap, fmt, marker::PhantomData};

use serde::{de, Deserialize, Deserializer, Serialize};
use serde_json::Value;

use crate::{job::USES_MOST, JobId};

/// The most that one `text` may be allowed.
pub const TEXT_MOST: u64 = 64 << 10;
/// The most that a list may be allowed, and that one of its words has.
pub const LIST_MOST: u64 = 256;
const LISTED_MOST: usize = 4096;
const WORD_MOST: u64 = 100;
const PATH_MOST: usize = 1000;
const URL_MOST: usize = 2000;

/// A number of bytes, or of things: 100, or 64Ki, 512Mi, 10Gi.
#[derive(Serialize, Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Amount(pub u64);

impl Amount {
    fn read(s: &str) -> Option<u64> {
        let units = [("Ki", 10), ("Mi", 20), ("Gi", 30)];
        let (number, shift) = units
            .iter()
            .find_map(|(unit, shift)| Some((s.strip_suffix(unit)?, *shift)))
            .unwrap_or((s, 0));
        // `parse` alone would take a sign.
        if !number.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        number.parse::<u64>().ok()?.checked_mul(1 << shift)
    }
}

impl<'de> Deserialize<'de> for Amount {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Either {
            Number(u64),
            Text(String),
        }
        match Either::deserialize(d)? {
            Either::Number(n) => Ok(Amount(n)),
            Either::Text(s) => Amount::read(&s).map(Amount).ok_or_else(|| {
                de::Error::custom(format!(
                    "{s:?} is no amount, such as 100, 64Ki, 512Mi or 10Gi"
                ))
            }),
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Default)]
#[serde(deny_unknown_fields)]
pub struct Way {
    #[serde(default)]
    pub source: Option<Source>,
    #[serde(default)]
    pub fields: BTreeMap<String, Field>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    /// A commit that the client has pushed: the job finds its files in the tree.
    Pushed,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Field {
    pub is: Is,
    #[serde(default)]
    pub optional: bool,
    /// Of a number.
    #[serde(default)]
    pub least: Option<Amount>,
    /// Of a number; a word's or a text's bytes; how many a list has.
    #[serde(default)]
    pub most: Option<Amount>,
    /// The words to choose from.
    #[serde(default)]
    pub of: Vec<String>,
}

/// What a value can be. An environment can't bring a form of its own.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Is {
    /// Inside the job's files; `.` is the top of them. Whether it's there, the job sees.
    Path,
    /// 40 hex digits.
    Commit,
    /// A URL with no login in it. Nobody opens it but the job.
    Https,
    /// Letters, digits, `.`, `_` and `-`, a letter or a digit first.
    Word,
    Number,
    Choice,
    Text,
    /// Words of any form.
    List,
    /// An earlier job of the same client, by its number.
    Job,
}

/// What a job asks: `ask.json`, as the job finds it.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Asked {
    pub way: String,
    #[serde(default, deserialize_with = "once")]
    pub fields: BTreeMap<String, Value>,
}

/// A map with no key twice: JSON has the last one win without a word.
pub(crate) fn once<'de, D: Deserializer<'de>, V: Deserialize<'de>>(
    d: D,
) -> Result<BTreeMap<String, V>, D::Error> {
    struct Once<V>(PhantomData<V>);
    impl<'de, V: Deserialize<'de>> de::Visitor<'de> for Once<V> {
        type Value = BTreeMap<String, V>;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("names, each once, with their values")
        }
        fn visit_map<A: de::MapAccess<'de>>(self, mut m: A) -> Result<Self::Value, A::Error> {
            let mut all = BTreeMap::new();
            while let Some((name, v)) = m.next_entry::<String, V>()? {
                if all.contains_key(&name) {
                    return Err(de::Error::custom(format!("{name:?} stands there twice")));
                }
                all.insert(name, v);
            }
            Ok(all)
        }
    }
    d.deserialize_map(Once(PhantomData))
}

/// Of a name as `is_name` has it, in bytes.
pub(crate) const NAME_MOST: usize = 32;

pub(crate) fn is_name(s: &str, also: u8) -> bool {
    s.len() <= NAME_MOST
        && s.starts_with(|c: char| c.is_ascii_lowercase())
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == also)
        // Some are labels, which end in a letter or a digit.
        && !s.ends_with(char::from(also))
}

pub(crate) fn is_word(s: &str) -> bool {
    s.starts_with(|c: char| c.is_ascii_alphanumeric())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

pub(crate) fn is_path(s: &str) -> bool {
    s == "."
        || s.len() <= PATH_MOST
            && !s.starts_with('-')
            && !s.chars().any(char::is_control)
            && s.split('/').all(|p| !matches!(p, "" | "." | ".."))
}

fn is_https(s: &str) -> bool {
    s.len() <= URL_MOST
        && s.bytes().all(|b| b.is_ascii_graphic() && b != b'\\')
        && s.strip_prefix("https://").is_some_and(|rest| {
            let host = rest.split(['/', '?', '#']).next().unwrap_or_default();
            !host.is_empty() && !host.contains('@')
        })
}

impl Field {
    /// Whether the environment gives it what such a field has, and no more.
    pub(crate) fn check(&self) -> Result<(), String> {
        let (least, most, of) = match self.is {
            Is::Number => (true, true, false),
            Is::Word | Is::List | Is::Text => (false, true, false),
            Is::Choice => (false, false, true),
            Is::Path | Is::Commit | Is::Https | Is::Job => (false, false, false),
        };
        for (word, there, may) in [
            ("least", self.least.is_some(), least),
            ("most", self.most.is_some(), most),
            ("of", !self.of.is_empty(), of),
        ] {
            if there && !may {
                return Err(format!("such a field has no `{word}`"));
            }
        }
        let over = |cap: u64| self.most.is_some_and(|m| m.0 == 0 || m.0 > cap);
        match self.is {
            Is::Text if self.most.is_none() => Err("a text needs its `most`".into()),
            Is::Text if over(TEXT_MOST) => Err(format!("a text has 1 to {TEXT_MOST} bytes")),
            Is::List if over(LIST_MOST) => Err(format!("a list has 1 to {LIST_MOST} words")),
            Is::Word if over(WORD_MOST) => Err(format!("a word has 1 to {WORD_MOST} bytes")),
            Is::Number if self.least > self.most && self.most.is_some() => {
                Err("its `least` is over its `most`".into())
            }
            Is::Choice if self.of.is_empty() => Err("a choice needs its words, `of`".into()),
            Is::Choice if !self.of.iter().all(|w| is_word(w)) => {
                Err("the words of a choice have letters, digits, `.`, `_` and `-`".into())
            }
            _ => Ok(()),
        }
    }

    /// Whether a job's value is as it has to be. What is wrong is said without the value.
    fn takes(&self, v: &Value) -> Result<(), String> {
        let text = || v.as_str().ok_or_else(|| "has to be a text".to_string());
        let must = |ok: bool, what: &str| match ok {
            true => Ok(()),
            false => Err(format!("has to be {what}")),
        };
        let most = |usual: u64| self.most.map_or(usual, |m| m.0);
        match self.is {
            Is::Path => must(is_path(text()?), "a path inside the job's files"),
            Is::Commit => must(is_commit(text()?), "a commit's 40 hex digits"),
            Is::Https => must(is_https(text()?), "a URL with https:// and no login in it"),
            Is::Word => {
                let (s, most) = (text()?, most(WORD_MOST));
                must(
                    is_word(s) && s.len() as u64 <= most,
                    &format!("a word of letters, digits, `.`, `_` and `-`, {most} at most"),
                )
            }
            Is::Number => {
                let n = v.as_u64().ok_or("has to be a whole number")?;
                let (least, most) = (self.least.map_or(0, |l| l.0), most(u64::MAX));
                must(
                    (least..=most).contains(&n),
                    &format!("{least} at least and {most} at most"),
                )
            }
            Is::Choice => {
                let s = text()?;
                must(
                    self.of.iter().any(|w| w == s),
                    &format!("one of: {}", self.of.join(", ")),
                )
            }
            Is::Text => {
                let (s, most) = (text()?, most(TEXT_MOST));
                must(
                    s.len() as u64 <= most && !s.contains('\0'),
                    &format!("{most} bytes at most, and none of them 0"),
                )
            }
            Is::List => {
                let most = most(LIST_MOST);
                let word = |v: &Value| {
                    v.as_str()
                        .is_some_and(|s| s.len() <= LISTED_MOST && !s.contains('\0'))
                };
                must(
                    v.as_array()
                        .is_some_and(|l| l.len() as u64 <= most && l.iter().all(word)),
                    &format!("a list of {most} texts at most, each of {LISTED_MOST} bytes at most"),
                )
            }
            Is::Job => must(v.as_u64().is_some(), "a job's number"),
        }
    }
}

pub(crate) fn is_commit(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// The first thing that is wrong with the ways of an environment, if any.
pub(crate) fn check(ways: &BTreeMap<String, Way>) -> Result<(), String> {
    if ways.is_empty() {
        return Err("there has to be a way to ask".into());
    }
    for (way, w) in ways {
        if !is_name(way, b'_') {
            return Err(format!("{way:?} isn't a name of a-z, 0-9 and `_`"));
        }
        for (name, field) in &w.fields {
            if !is_name(name, b'_') {
                return Err(format!("{way}: {name:?} isn't a name of a-z, 0-9 and `_`"));
            }
            field.check().map_err(|e| format!("{way}: {name}: {e}"))?;
        }
        if w.fields.values().filter(|f| f.is == Is::Job).count() > USES_MOST {
            return Err(format!("{way}: {USES_MOST} fields that are jobs at most"));
        }
    }
    Ok(())
}

/// Checks values against the fields that are defined for them.
pub(crate) fn takes(
    fields: &BTreeMap<String, Field>,
    values: &BTreeMap<String, Value>,
) -> Result<(), String> {
    if let Some(name) = values.keys().find(|f| !fields.contains_key(*f)) {
        return Err(format!("there is no field {name:?}"));
    }
    for (name, field) in fields {
        match values.get(name) {
            None if field.optional => {}
            None => return Err(format!("{name} is missing")),
            Some(v) => field.takes(v).map_err(|e| format!("{name} {e}"))?,
        }
    }
    Ok(())
}

impl Asked {
    /// Whether this can be asked in these ways, and the earlier jobs that it names, by their fields. `source` is
    /// whether the job has a commit.
    pub(crate) fn check(
        &self,
        ways: &BTreeMap<String, Way>,
        source: bool,
    ) -> Result<BTreeMap<String, JobId>, String> {
        let Some(way) = ways.get(&self.way) else {
            let ways: Vec<&str> = ways.keys().map(String::as_str).collect();
            return Err(format!("the way is one of: {}", ways.join(", ")));
        };
        match (way.source, source) {
            (Some(Source::Pushed), false) => {
                return Err(format!("{}: it needs a commit", self.way));
            }
            (None, true) => return Err(format!("{}: it takes no commit", self.way)),
            _ => {}
        }
        takes(&way.fields, &self.fields).map_err(|e| format!("{}: {e}", self.way))?;
        let jobs = way.fields.iter().filter(|(_, f)| f.is == Is::Job);
        Ok(jobs
            .filter_map(|(name, _)| Some((name.clone(), self.fields.get(name)?.as_u64()?)))
            .collect())
    }
}
