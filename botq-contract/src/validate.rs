//! What a request may name and how much it may ask for, checked from its text alone.

use crate::ask::is_word;
use crate::door::Queue;
use crate::job::{Which, NAME_MOST};
use crate::pod::Size;
use crate::protocol::Source;

pub const MIB: u64 = 1 << 20;
pub const GIB: u64 = 1 << 30;

/// How a job's issue is given. Everybody sees it, so it is of a form that can't say more.
#[derive(Clone, Copy, Debug, Default, PartialEq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Issues {
    /// By its number, as a forge's: 123 or #123.
    #[default]
    Number,
    /// By an id in hex, as git's or Radicle's: its first 7 digits or more.
    Id,
}

/// The most that one job may have, whatever its environment says.
#[derive(Clone, Copy, Debug)]
pub struct Policy {
    pub max_cpu_milli: u64,
    pub max_memory: u64,
    pub max_disk: u64,
    pub max_timeout_secs: u64,
}

impl Policy {
    pub fn holds(&self, size: &Size) -> Result<(), String> {
        for (what, asked, most) in [
            ("memory", size.memory, self.max_memory),
            ("disk", size.disk, self.max_disk),
        ] {
            if asked > most {
                return Err(format!(
                    "{what}: {} MiB, and a job has {} at most here",
                    asked / MIB,
                    most / MIB
                ));
            }
        }
        if size.cpu_milli > self.max_cpu_milli {
            return Err(format!(
                "cpu: {}, and a job has {} at most here",
                cpus(size.cpu_milli),
                cpus(self.max_cpu_milli)
            ));
        }
        if size.timeout_secs > self.max_timeout_secs {
            return Err(format!(
                "minutes: a job has {} at most here",
                self.max_timeout_secs / 60
            ));
        }
        Ok(())
    }
}

fn cpus(milli: u64) -> String {
    format!("{}", milli as f64 / 1000.0)
}

/// A source: a plain name, as it goes into a path, and a whole commit, as it goes to git.
pub fn source(s: &Source) -> Result<(), String> {
    let name = s.repo.len() <= 64
        && s.repo.starts_with(|c: char| c.is_ascii_lowercase())
        && s.repo
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    if !name {
        return Err(format!(
            "repo {:?}: a name of lower-case letters, digits and '-'",
            s.repo
        ));
    }
    let hex = |b: u8| b.is_ascii_digit() || (b'a'..=b'f').contains(&b);
    if s.commit.len() != 40 || !s.commit.bytes().all(hex) {
        return Err(format!(
            "commit {:?}: all 40 hex digits of it are needed",
            s.commit
        ));
    }
    Ok(())
}

/// An issue, in the one form that it is given in here.
pub fn issue(i: &str, by: Issues) -> Result<(), String> {
    let (ok, form) = match by {
        Issues::Id => (
            (7..=40).contains(&i.len())
                && i.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
            "its id: 7 to 40 of 0-9a-f",
        ),
        Issues::Number => {
            let n = i.strip_prefix('#').unwrap_or(i);
            let ok = (1..=9).contains(&n.len()) && n.bytes().all(|b| b.is_ascii_digit());
            (ok, "its number: 123 or #123")
        }
    };
    ok.then_some(())
        .ok_or_else(|| format!("an issue is given by {form}"))
}

/// What a job is, in words: plain ones, as a list, a page and a terminal show them. An id alone
/// says nothing to who reads those.
pub fn name(n: &str) -> Result<(), String> {
    let plain = n.bytes().all(|b| (b' '..=b'~').contains(&b));
    if plain && n.len() <= 60 && n.trim() == n && n.split_whitespace().count() > 1 {
        Ok(())
    } else {
        Err("a job's name is two words or more, in plain ASCII, 60 characters at most".into())
    }
}

/// The caller's name for its request.
pub fn request(r: &str) -> Result<(), String> {
    let ok =
        (8..=64).contains(&r.len()) && r.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-');
    if ok {
        Ok(())
    } else {
        Err("request must be 8 to 64 letters, digits and '-'".into())
    }
}

/// The form of a request, by its text alone.
pub fn queue(q: &Queue, issues: Issues) -> Result<(), String> {
    q.source.as_ref().map(source).transpose()?;
    request(&q.request)?;
    if let Some(i) = &q.issue {
        issue(i, issues)?;
    }
    q.name.as_deref().map(name).transpose()?;
    match &q.job {
        Which::Named(_) if q.source.is_none() => {
            Err("a job by its name is one of a commit's: give the commit too".into())
        }
        Which::Named(n) if !is_word(n) || n.len() > NAME_MOST => Err(format!(
            "a job's name in a repository has letters, digits, `.`, `_` and `-`, {NAME_MOST} at most"
        )),
        Which::Named(_) => Ok(()),
        Which::Whole(job) => job.check(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_size_has_a_cap() {
        let policy = Policy {
            max_cpu_milli: 8000,
            max_memory: 16 * GIB,
            max_disk: 40 * GIB,
            max_timeout_secs: 4 * 3600,
        };
        let most = Size {
            cpu_milli: 8000,
            memory: 16 * GIB,
            disk: 40 * GIB,
            timeout_secs: 4 * 3600,
        };
        policy.holds(&most).expect("the most");
        for (set, why) in [
            ((|s| s.cpu_milli = 8500) as fn(&mut Size), "8.5"),
            (|s| s.memory += 1, "memory"),
            (|s| s.disk = u64::MAX, "disk"),
            (|s| s.timeout_secs += 1, "240"),
        ] {
            let mut size = most;
            set(&mut size);
            assert!(policy.holds(&size).is_err_and(|e| e.contains(why)), "{why}");
        }
    }

    #[test]
    fn a_name_needs_a_commit_and_a_whole_job_none() {
        let q = |source: bool, job: serde_json::Value| Queue {
            source: source.then(|| Source {
                repo: "some-repo".into(),
                commit: "0a".repeat(20),
            }),
            request: "0f8b2c1e-7d".into(),
            job: serde_json::from_value(job).expect("a job"),
            name: None,
            issue: None,
        };
        let whole = serde_json::json!({"where": "plain", "run": ["true"]});
        for (source, job, ok) in [
            (true, "test".into(), true),
            (false, "test".into(), false),
            (true, "../test".into(), false),
            (true, "".into(), false),
            (false, whole.clone(), true),
            (true, whole, true),
            (false, serde_json::json!({"where": "plain"}), false),
        ] {
            let said = queue(&q(source, job.clone()), Issues::Id);
            assert_eq!(said.is_ok(), ok, "{source} {job}: {said:?}");
        }
    }

    #[test]
    fn sources() {
        let ok = Source {
            repo: "some-repo".into(),
            commit: "0a".repeat(20),
        };
        source(&ok).unwrap();
        for repo in [
            "",
            "-x",
            "../x",
            "a/b",
            "a.git",
            "A",
            "a b",
            &"x".repeat(65),
        ] {
            let bad = Source {
                repo: repo.into(),
                ..ok.clone()
            };
            assert!(source(&bad).is_err(), "{repo:?}");
        }
        for commit in ["", "HEAD", "0a0a0a0", &"0A".repeat(20), &"--".repeat(20)] {
            let bad = Source {
                commit: commit.into(),
                ..ok.clone()
            };
            assert!(source(&bad).is_err(), "{commit:?}");
        }
    }

    #[test]
    fn requests() {
        issue("0a1b2c3", Issues::Id).unwrap();
        for good in ["1", "#123"] {
            issue(good, Issues::Number).unwrap();
            assert!(issue(good, Issues::Id).is_err());
        }
        for bad in ["", "#", "0a1b2c3", "##1", "1 2", "1234567890"] {
            assert!(issue(bad, Issues::Number).is_err(), "{bad:?}");
        }
        for bad in ["", "0a1b2c", "0A1B2C3", "the-fix", &"a".repeat(41)] {
            assert!(issue(bad, Issues::Id).is_err(), "{bad:?}");
        }
        name("the installer: two VMs inside").unwrap();
        name(&"ab ".repeat(20)[..59]).unwrap();
        for bad in [
            "",
            "0a1b2c3",
            " two words",
            "two words ",
            "two\nwords",
            "two \u{1b}[1mwords",
            "two w\u{202e}ords",
            &"ab ".repeat(21)[..62],
        ] {
            assert!(name(bad).is_err(), "{bad:?}");
        }
        request("0f8b2c1e-7d").unwrap();
        for bad in ["", "short", "with space", "a/b/c/d/e", &"x".repeat(65)] {
            assert!(request(bad).is_err(), "{bad:?}");
        }
    }
}
