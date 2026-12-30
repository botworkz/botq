//! A sink is a service that keeps output files in one place. Only the sink has the credentials for that place. The API
//! calls it over HTTP. See CONTRACT.md.

use std::collections::BTreeMap;

use serde::{de, Deserialize, Deserializer, Serialize};
use serde_json::Value;

use crate::{
    ask::{is_name, once, Field},
    protocol::Source,
    JobId,
};

/// The version of this interface.
pub const VERSION: u32 = 1;
/// GET. Returns `About`.
pub const ABOUT: &str = "/about";
/// POST with a `Put`. The sink returns status 200 immediately. While it works, it sends an empty line at least every
/// `EVERY_SECS`. The last line is a `PutAnswer`.
pub const PUT: &str = "/put";
pub const EVERY_SECS: u64 = 20;
/// POST with a `Get`. Returns a `LookAnswer`. The caller is about to use the file, so the sink restarts the file's
/// retention period.
pub const LOOK: &str = "/look";
/// POST with a `Get`. Returns the file's contents with a content length, or 404.
pub const GET: &str = "/get";
/// How long the URL in a `Put` is valid. A download that has started by then may take longer.
pub const OPEN_SECS: u64 = 3600;
/// The maximum size of an answer, except for file contents.
pub const ANSWER_MOST: usize = 64 << 10;
/// The maximum length of `At::at`.
pub const AT_MOST: usize = 1000;
/// Used in place of a sink's name: the output files are not sent anywhere.
pub const NONE: &str = "none";
/// The maximum number of fields of a sink.
const FIELDS_MOST: usize = 32;

/// Where to send output files: `none`, a sink's name, or a sink's name with values for its fields.
#[derive(Debug, Clone, PartialEq)]
pub struct To {
    pub sink: String,
    pub fields: BTreeMap<String, Value>,
}

impl Serialize for To {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self.fields.is_empty() {
            true => s.serialize_str(&self.sink),
            false => s.collect_map([(&self.sink, &self.fields)]),
        }
    }
}

impl<'de> Deserialize<'de> for To {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Fields(BTreeMap<String, Value>);
        impl<'de> Deserialize<'de> for Fields {
            fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                once(d).map(Fields)
            }
        }
        struct Either;
        impl<'de> de::Visitor<'de> for Either {
            type Value = To;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                write!(f, "a sink's name, `{NONE}`, or one name with its fields")
            }
            fn visit_str<E: de::Error>(self, s: &str) -> Result<To, E> {
                Ok(To {
                    sink: s.into(),
                    fields: BTreeMap::new(),
                })
            }
            fn visit_map<A: de::MapAccess<'de>>(self, mut m: A) -> Result<To, A::Error> {
                let one = m.next_entry::<String, Fields>()?;
                let more = m.next_key::<String>()?;
                match (one, more) {
                    (Some((sink, Fields(fields))), None) => Ok(To { sink, fields }),
                    _ => Err(de::Error::custom("what a job made goes to one sink")),
                }
            }
        }
        d.deserialize_any(Either)
    }
}

impl To {
    pub(crate) fn check(&self) -> Result<(), String> {
        if !is_name(&self.sink, b'-') {
            return Err("to: the name of a sink".into());
        }
        match self.sink == NONE && !self.fields.is_empty() {
            true => Err(format!("to: `{NONE}` has no fields")),
            false => Ok(()),
        }
    }
}

/// A sink's description of itself.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct About {
    /// The version of the interface: `VERSION`.
    pub sink: u32,
    /// A one-line description.
    pub says: String,
    /// Fields that a job can set.
    #[serde(default, deserialize_with = "once")]
    pub fields: BTreeMap<String, Field>,
    /// Whether files can be read back with `LOOK` and `GET`.
    #[serde(default)]
    pub gives: bool,
}

impl About {
    pub fn check(&self) -> Result<(), String> {
        if self.sink != VERSION {
            return Err(format!(
                "it speaks version {}, and not {VERSION}",
                self.sink
            ));
        }
        if self.fields.len() > FIELDS_MOST {
            return Err(format!("it has {FIELDS_MOST} fields at most"));
        }
        for (name, field) in &self.fields {
            if !is_name(name, b'_') {
                return Err(format!("{name:?} isn't a name of a-z, 0-9 and `_`"));
            }
            // A job number has no meaning for a sink.
            if field.is == crate::ask::Is::Job {
                return Err(format!("{name}: a sink's field is no job"));
            }
            field.check().map_err(|e| format!("{name}: {e}"))?;
        }
        Ok(())
    }

    /// Checks the values that a job sets.
    pub fn takes(&self, fields: &BTreeMap<String, Value>) -> Result<(), String> {
        crate::ask::takes(&self.fields, fields)
    }
}

/// One file to store. The sink downloads it from `from` and refuses it if the size or checksum doesn't match.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct Put {
    pub sha256: String,
    pub size: u64,
    /// The file's path within the job's output.
    pub path: String,
    /// A URL that gives read access to the file, so it must not appear in logs or answers. It can be downloaded more
    /// than once, and in parts with `Range`, as long as each request starts within `OPEN_SECS`.
    pub from: String,
    pub by: By,
    #[serde(default, deserialize_with = "once")]
    pub fields: BTreeMap<String, Value>,
}

/// Who made a file. This is set by the API, not by the job.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct By {
    pub owner: String,
    pub job: JobId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<Source>,
    /// The job's name in the commit's `botq.yaml`, if it was started by name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub named: Option<String>,
    /// Whether the client's jobs are hidden from other clients.
    #[serde(default)]
    pub hidden: bool,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum PutAnswer {
    /// The sink has the complete file.
    Done(At),
    /// The sink doesn't accept this file, and won't if asked again. Gives the reason in one line.
    Refused(String),
    /// The sink can't store the file now. The API tries again later.
    Trouble(String),
}

/// A file that a job needs.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct Get {
    pub sha256: String,
    /// The job's owner. A file that only hidden jobs of other clients made is reported as missing.
    pub owner: String,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum LookAnswer {
    /// The file exists and has this size.
    There(u64),
    /// The file doesn't exist, or isn't visible to this client.
    None,
    Trouble(String),
}

/// Where a file is stored.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct At {
    /// The sink's own reference, which a later job can use: a checksum, or an image by digest.
    pub at: String,
    /// When the file expires, in Unix seconds. `None` if it has no expiry time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until: Option<u64>,
}

/// The progress of sending a job's output files.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct Sent {
    pub to: String,
    pub state: Sending,
    /// The number of files that have been stored.
    pub files: u32,
    /// Why files haven't been stored, or not yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Sending {
    /// In progress, or waiting for a retry.
    Waits,
    /// All files have been stored.
    Done,
    /// Some files weren't stored, and there are no more retries.
    Failed,
}

/// Checks for 64 lowercase hex digits.
pub fn is_sum(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn sink_is_given_by_one_name() {
        let to = |v: &Value| {
            let to = serde_json::from_value::<To>(v.clone()).map_err(|e| e.to_string())?;
            to.check().map(|()| to)
        };
        for v in [
            json!("garage"),
            json!("none"),
            json!({"registry": {"name": "a", "as": "disk"}}),
        ] {
            let back = to(&v).unwrap_or_else(|e| panic!("{v}: {e}"));
            assert_eq!(serde_json::to_value(back).expect("json"), v);
        }
        for (v, says) in [
            (json!("../a"), "name"),
            (json!(["garage"]), "a sink's name"),
            (json!({}), "one sink"),
            (json!({"a": {}, "b": {}}), "one sink"),
            (json!({"none": {"a": 1}}), "no fields"),
            (json!({"a": 1}), "names"),
        ] {
            let e = to(&v).expect_err("refused");
            assert!(e.contains(says), "{v}: {e}");
        }
        let twice = serde_json::from_str::<To>(r#"{"a": {"b": 1, "b": 2}}"#);
        assert!(twice.is_err_and(|e| e.to_string().contains("twice")));
    }

    #[test]
    fn sink_description_is_checked() {
        let about = |more: Value| {
            let mut a = json!({"sink": 1, "says": "a place",
                "fields": {"as": {"is": "choice", "of": ["disk", "image"]},
                           "name": {"is": "word", "optional": true}}});
            for (k, v) in more.as_object().expect("an object") {
                a[k] = v.clone();
            }
            serde_json::from_value::<About>(a).expect("its form")
        };
        let a = about(json!({}));
        assert_eq!(a.check(), Ok(()));
        let takes = |v: Value| a.takes(&serde_json::from_value(v).expect("fields"));
        assert_eq!(takes(json!({"as": "disk", "name": "x"})), Ok(()));
        for (v, says) in [
            (json!({}), "as is missing"),
            (json!({"as": "tar"}), "one of"),
            (json!({"as": "disk", "tag": "x"}), "no field"),
        ] {
            assert!(takes(v).is_err_and(|e| e.contains(says)), "{says}");
        }
        for (more, says) in [
            (json!({"sink": 2}), "version 2"),
            (json!({"fields": {"job": {"is": "job"}}}), "no job"),
            (json!({"fields": {"a": {"is": "text"}}}), "most"),
            (json!({"fields": {"A": {"is": "word"}}}), "name"),
        ] {
            assert!(
                about(more).check().is_err_and(|e| e.contains(says)),
                "{says}"
            );
        }
    }
}
