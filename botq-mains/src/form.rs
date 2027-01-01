//! `mains.yaml`, at the top of a repository: which images are built from its main branch, from which sources, and with
//! which jobs.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

pub const FILE: &str = "mains.yaml";
const VERSION: u32 = 1;

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Mains {
    /// Must be VERSION.
    pub mains: u32,
    pub images: BTreeMap<String, Makes>,
}

/// How one image is built. The jobs are defined in `botq.yaml` at the same commit.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Makes {
    pub is: Is,
    pub build: String,
    /// The output file of the build job.
    pub file: String,
    /// The file name to publish it as, if it is different.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publish: Option<String>,
    /// Images of this file that must be built first, at the same commit. The build job gets their files.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub first: Vec<String>,
    /// If the build job is an `ask`: which of its fields refers to which of these images. The field is set to the
    /// number of the job that built the image.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub asks: BTreeMap<String, String>,
    /// Test jobs. Each of them gets the image's file.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tests: Vec<String>,
    /// The paths of its sources. A `*` matches any part of a name.
    pub paths: Vec<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Is {
    /// A tar as written by `docker save`, or an OCI archive. Its config is checked for credentials before it is
    /// published.
    Container,
    /// A qcow2. Its contents aren't inspected here, so at least one test job must do that. Whoever reviews the
    /// repository has to make sure that the test does.
    Disk,
}

/// The maximum number of images in a file, and of tests, dependencies and paths for each.
const IMAGES: usize = 32;
const EACH: usize = 8;
const PATHS: usize = 64;

/// Whether a name is valid in a path and in a job's `uses`.
pub fn is_name(s: &str) -> bool {
    s.len() <= 32
        && s.starts_with(|c: char| c.is_ascii_lowercase())
        && !s.ends_with('-')
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

pub fn is_path(s: &str) -> bool {
    s.len() <= 1000
        && !s.starts_with([':', '-'])
        && !s.chars().any(char::is_control)
        && s.split('/').all(|p| !matches!(p, "" | "." | ".."))
}

impl Mains {
    pub fn read(text: &str) -> Result<Mains, String> {
        let read: Result<Mains, _> = serde_saphyr::from_str(text);
        let m = read.map_err(|e| format!("{FILE}: {e}"))?;
        m.check().map_err(|e| format!("{FILE}: {e}"))?;
        Ok(m)
    }

    fn check(&self) -> Result<(), String> {
        if self.mains != VERSION {
            return Err(format!(
                "mains: only version {VERSION} is supported, not {}",
                self.mains
            ));
        }
        if self.images.len() > IMAGES {
            return Err(format!("images: {IMAGES} at most"));
        }
        for (name, i) in &self.images {
            i.check(name, self)
                .map_err(|e| format!("images: {name}: {e}"))?;
        }
        self.waves().map(drop)
    }

    /// The images in build order, in waves: the images in a wave only depend on earlier waves.
    pub fn waves(&self) -> Result<Vec<Vec<&str>>, String> {
        let mut left: BTreeSet<&str> = self.images.keys().map(String::as_str).collect();
        let mut waves = Vec::new();
        while !left.is_empty() {
            let waits = |n: &&str| {
                let first = &self.images[*n].first;
                first.iter().any(|f| left.contains(f.as_str()))
            };
            let (later, now): (Vec<&str>, Vec<&str>) = left.iter().copied().partition(|n| waits(n));
            if now.is_empty() {
                return Err(format!("images: {} depend on each other", later.join(", ")));
            }
            waves.push(now);
            left = later.into_iter().collect();
        }
        Ok(waves)
    }

    /// The image and everything that it depends on.
    pub fn with_first<'a>(&'a self, name: &'a str) -> BTreeSet<&'a str> {
        let mut all = BTreeSet::new();
        let mut open = vec![name];
        while let Some(name) = open.pop() {
            if let Some(i) = self.images.get(name).filter(|_| all.insert(name)) {
                open.extend(i.first.iter().map(String::as_str));
            }
        }
        all
    }
}

impl Makes {
    fn check(&self, name: &str, all: &Mains) -> Result<(), String> {
        if !is_name(name) {
            return Err("a name can have up to 32 characters of a-z, 0-9 and `-`".into());
        }
        let plain = |c: char| c.is_ascii_alphanumeric() || "._-/".contains(c);
        if !is_path(&self.file) || !self.file.chars().all(plain) {
            return Err("file: must be a path of letters, digits, `.`, `_` and `-`".into());
        }
        let name = self.publish.as_deref().unwrap_or("a");
        if name.contains('/') || !is_path(name) || !name.chars().all(plain) {
            return Err("publish: must be a name of letters, digits, `.`, `_` and `-`".into());
        }
        if self.first.len() > EACH || self.tests.len() > EACH || self.paths.len() > PATHS {
            return Err(format!(
                "at most {EACH} `tests`, {EACH} `first` and {PATHS} `paths`"
            ));
        }
        if self.paths.is_empty() || !self.paths.iter().all(|p| is_path(p)) {
            return Err("paths: at least one is required".into());
        }
        if let Some(f) = self.first.iter().find(|f| !all.images.contains_key(*f)) {
            return Err(format!("first: there is no image {f:?}"));
        }
        if let Some(i) = self.asks.values().find(|i| !self.first.contains(i)) {
            return Err(format!("asks: {i:?} isn't in `first`"));
        }
        let tests: BTreeSet<_> = self.tests.iter().collect();
        if tests.len() != self.tests.len() || tests.contains(&self.build) {
            return Err("tests: a job is listed twice".into());
        }
        if self.is == Is::Disk && self.tests.is_empty() {
            return Err("tests: a disk needs at least one that checks it for secrets".into());
        }
        Ok(())
    }

    /// The name that its file is published as.
    pub fn file_name(&self) -> &str {
        let own = self.file.rsplit('/').next().unwrap_or(&self.file);
        self.publish.as_deref().unwrap_or(own)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TWO: &str = "
mains: 1
images:
  base: {is: container, build: base, file: out/base.tar, paths: [base]}
  top: {is: container, build: top, file: top.tar, first: [base], tests: [top-test], paths: [top, 'deps/*.pin']}
";

    #[test]
    fn parses_two_images() {
        let m = Mains::read(TWO).unwrap();
        assert_eq!(m.waves().unwrap(), [["base"], ["top"]]);
        assert_eq!(m.with_first("top"), BTreeSet::from(["base", "top"]));
        assert_eq!(m.images["base"].file_name(), "base.tar");
        let m = TWO.replace("out/base.tar", "out/base.tar, publish: b.tar");
        assert_eq!(Mains::read(&m).unwrap().images["base"].file_name(), "b.tar");
    }

    #[test]
    fn rejects_invalid_files() {
        for (from, to, why) in [
            ("mains: 1", "mains: 2", "version 1"),
            ("paths: [base]", "paths: []", "paths"),
            ("paths: [base]", "paths: [../base]", "paths"),
            ("paths: [base]", "paths: [':(top)x']", "paths"),
            ("file: top.tar", "file: /top.tar", "file"),
            ("file: top.tar", "file: top$.tar", "file"),
            ("file: top.tar", "file: t, publish: a/b", "publish"),
            ("file: top.tar", "file: t, publish: ..", "publish"),
            ("file: top.tar", "file: t, publish: a$", "publish"),
            ("file: top.tar", "file: t, publish: ''", "publish"),
            ("paths: [base]", "paths: [--output=x]", "paths"),
            (
                "tests: [top-test]",
                "tests: [a, b, c, d, e, f, g, h, i]",
                "8 `tests`",
            ),
            ("first: [base]", "first: [bose]", "no image \"bose\""),
            (
                "first: [base]",
                "asks: {base: base}",
                "\"base\" isn't in `first`",
            ),
            ("[top-test]", "[top-test, top-test]", "twice"),
            ("[top-test]", "[top]", "twice"),
            (
                "base: {is: container",
                "base: {is: disk",
                "checks it for secrets",
            ),
            (
                "base: {is: container",
                "base: {first: [top], is: container",
                "depend on each other",
            ),
            ("  base:", "  Base:", "a-z"),
            ("build: base", "built: base", "built"),
        ] {
            let text = TWO.replacen(from, to, 1);
            assert_ne!(text, TWO, "{from}");
            let e = Mains::read(&text).unwrap_err();
            assert!(e.contains(why), "{to}: {e}");
        }
    }

    #[test]
    fn limits_are_checked() {
        let list = |n: usize| {
            (0..n)
                .map(|i| format!("x{i}"))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let with = |images: usize, first: usize, tests: usize, paths: usize| {
            let one = "is: container, build: b, file: a.tar";
            let mut text = "mains: 1\nimages:\n".to_string();
            for n in 1..images {
                text += &format!("  x{}: {{{one}, paths: [p]}}\n", n - 1);
            }
            let (first, tests, paths) = (list(first), list(tests), list(paths));
            text += &format!(
                "  top: {{{one}, first: [{first}], tests: [{tests}], paths: [{paths}]}}\n"
            );
            Mains::read(&text)
        };
        with(32, 8, 8, 64).unwrap();
        for no in [
            (33, 8, 8, 64),
            (32, 9, 8, 64),
            (32, 8, 9, 64),
            (32, 8, 8, 65),
        ] {
            let e = with(no.0, no.1, no.2, no.3).unwrap_err();
            assert!(e.contains("at most"), "{no:?}: {e}");
        }
    }
}
