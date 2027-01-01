//! The published images. Each has a directory `REPO/NAME/COMMIT/` with its file, its checksums, its logs, and how it
//! was built.
//!
//! `asked` is written first and `result` last. An image that has only `asked` is being built, or was being built when
//! this program stopped. An image without `result` must not be used.

use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    io::Read,
};

use botq_contract::protocol::State;
use serde::{Deserialize, Serialize};

use crate::{
    disk,
    form::Is,
    place::{File, Place, Summing},
    secrets::credentials,
    Image,
};

const ASKED: &str = "asked";
const COMMIT: &str = "commit";
const SUMS: &str = "SHA256SUMS";
/// The digest of a container's manifest.
const IMAGE_ID: &str = "image-id";
/// The checksum of its `index.json`. containerd can use it as the name of a loaded image.
const INDEX: &str = "index-id";
const CONFIG_LOG: &str = "config.log";
/// How the image was built, for people and programs.
const MADE: &str = "made.json";
/// When a main branch was last seen to refer to the image, in Unix seconds.
const NAMED: &str = "named";
/// Marks an image whose file was deleted (see `prune`).
const PRUNED: &str = "pruned";
const RESULT: &str = "result";
/// The number of attempts in which botq failed to run a job.
const BROKE: &str = "broke";
pub const PASS: &str = "pass";

/// The maximum number of attempts if botq fails to run a job, and the delay between them.
pub const TRIES: u64 = 3;
const TRY_SECS: u64 = 3600;
/// The number of successful images to keep for each name.
const STAY: usize = 3;
/// The number of commits to keep the record and logs for after the file was deleted.
const RECORDS: usize = 500;
/// How long to keep an image after the last main branch stopped referring to it, so that a deployment can be rolled
/// back.
const BACK_SECS: u64 = 30 * 24 * 3600;
/// The maximum age of `named` before it is updated.
const NAMED_SECS: u64 = 24 * 3600;

/// A job that was used for an image.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct Step {
    /// `build`, or `test-NAME`.
    pub step: String,
    /// The job's number in botq, and its name in `botq.yaml`.
    pub id: u64,
    pub job: String,
    pub passed: bool,
    /// The final state, and the exit code if there is one.
    pub state: State,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    /// The digest of the environment's image that it ran in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    /// The images whose files it used, by name, with the numbers of the jobs that built them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub uses: Vec<(String, u64)>,
}

/// `made.json`: why an image was published or not.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct Made {
    pub repo: String,
    pub name: String,
    pub commit: String,
    pub result: String,
    pub steps: Vec<Step>,
    /// In Unix seconds.
    pub asked_at: u64,
    pub ended_at: u64,
}

pub struct Shop<'a>(pub &'a dyn Place);

fn other(e: impl Into<String>) -> io::Error {
    io::Error::other(e.into())
}

/// Whether a file describes how the image was built. These files are kept when the image itself is deleted.
fn stays(file: &str) -> bool {
    [
        ASKED, BROKE, COMMIT, SUMS, IMAGE_ID, INDEX, MADE, NAMED, PRUNED, RESULT,
    ]
    .contains(&file)
        || file.ends_with(".log")
}

fn dir(i: &Image) -> String {
    format!("{}/{}/{}/", i.repo, i.name, i.commit)
}

impl Shop<'_> {
    fn write(&self, i: &Image, file: &str, text: &str) -> io::Result<()> {
        self.0
            .put(&format!("{}{file}", dir(i)), &mut text.as_bytes())
    }

    fn read(&self, i: &Image, file: &str) -> io::Result<Option<String>> {
        self.0.text(&format!("{}{file}", dir(i)))
    }

    fn number(&self, i: &Image, file: &str) -> io::Result<Option<u64>> {
        let text = self.read(i, file)?;
        Ok(text.and_then(|t| t.trim().parse().ok()))
    }

    /// All images of a repository that were ever started, including those no longer in `mains.yaml`.
    pub fn names(&self, repo: &str) -> io::Result<BTreeSet<String>> {
        let top = format!("{repo}/");
        let name = |n: String| Some(n.strip_prefix(&top)?.split_once('/')?.0.to_string());
        Ok(self.0.list(&top)?.into_iter().filter_map(name).collect())
    }

    /// The files of an image, by commit.
    fn files(&self, repo: &str, name: &str) -> io::Result<BTreeMap<String, BTreeSet<String>>> {
        let top = format!("{repo}/{name}/");
        let mut all: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for n in self.0.list(&top)? {
            if let Some((commit, file)) = n.strip_prefix(&top).and_then(|n| n.split_once('/')) {
                let of = all.entry(commit.into()).or_default();
                of.insert(file.into());
            }
        }
        Ok(all)
    }

    /// The commits of an image that have a result, whether it passed or failed.
    pub fn ended(&self, repo: &str, name: &str) -> io::Result<BTreeSet<String>> {
        let mut all = self.files(repo, name)?;
        all.retain(|_, files| files.contains(RESULT));
        Ok(all.into_keys().collect())
    }

    fn passed(&self, i: &Image) -> io::Result<bool> {
        let result = self.read(i, RESULT)?;
        Ok(result.is_some_and(|r| r.trim_end() == PASS))
    }

    /// Whether it passed and its file still exists.
    pub fn whole(&self, i: &Image) -> io::Result<bool> {
        Ok(self.passed(i)? && self.read(i, PRUNED)?.is_none())
    }

    /// Fails if the image was already published, for example by another instance of this program. It must not be
    /// changed after that.
    fn not_yet(&self, i: &Image) -> io::Result<()> {
        match self.whole(i)? {
            true => Err(other(format!("{i} is published already"))),
            false => Ok(()),
        }
    }

    /// The newest of these commits that passed and still has its file, with the file's checksum.
    pub fn newest(
        &self,
        repo: &str,
        name: &str,
        commits: &[String],
    ) -> io::Result<Option<(String, String)>> {
        let all = self.files(repo, name)?;
        // Images whose file was deleted can be skipped without another request to the store.
        let has = |c: &&String| {
            all.get(*c)
                .is_some_and(|f| f.contains(RESULT) && !f.contains(PRUNED))
        };
        for commit in commits.iter().filter(has) {
            let i = Image {
                repo: repo.into(),
                name: name.into(),
                commit: commit.clone(),
            };
            if self.whole(&i)? {
                let sums = self.read(&i, SUMS)?.unwrap_or_default();
                let sum = sums.split("  ").next().unwrap_or_default();
                return Ok(Some((commit.clone(), sum.into())));
            }
        }
        Ok(None)
    }

    /// One of the files of an image that passed. The record is still available if the image itself was deleted.
    pub fn open(&self, i: &Image, file: &str) -> io::Result<Option<File>> {
        let there = match stays(file) {
            true => self.passed(i)?,
            false => self.whole(i)?,
        };
        match there {
            true => self.0.get(&format!("{}{file}", dir(i))),
            false => Ok(None),
        }
    }

    pub fn made(&self, i: &Image) -> io::Result<Option<Made>> {
        let text = self.read(i, MADE)?;
        text.map(|t| serde_json::from_str(&t).map_err(io::Error::other))
            .transpose()
    }

    /// When it was requested, in Unix seconds, or 0 if it never was.
    pub fn asked_at(&self, i: &Image) -> io::Result<u64> {
        Ok(self.number(i, ASKED)?.unwrap_or(0))
    }

    /// Starts an image, and returns the timestamp that its request IDs are derived from. If it was started before and
    /// has no result, this is the original timestamp, so that its jobs are found again and not queued twice.
    pub fn begin(&self, i: &Image, now: u64) -> io::Result<u64> {
        self.not_yet(i)?;
        if let (Some(at), None) = (self.number(i, ASKED)?, self.read(i, RESULT)?) {
            return Ok(at);
        }
        self.clear(i)?;
        self.write(i, ASKED, &now.to_string())?;
        Ok(now)
    }

    /// Records that botq failed to run a job, which says nothing about the image. After an hour, all jobs are requested
    /// again with a new timestamp. Returns false if the maximum number of attempts is reached.
    pub fn broke(&self, i: &Image, now: u64) -> io::Result<bool> {
        let before = self.number(i, BROKE)?.unwrap_or(0);
        if before + 1 >= TRIES {
            return Ok(false);
        }
        if self.asked_at(i)? + TRY_SECS <= now {
            self.write(i, BROKE, &(before + 1).to_string())?;
            self.write(i, ASKED, &now.to_string())?;
        }
        Ok(true)
    }

    /// Deletes a failed image so that it is built again.
    pub fn again(&self, i: &Image) -> io::Result<()> {
        match self.read(i, RESULT)? {
            None => Err(other(format!("{i} has no result"))),
            Some(r) if r.trim_end() == PASS => Err(other(format!("{i} passed"))),
            Some(_) => self.clear(i),
        }
    }

    /// Deletes everything, starting with the result. Without that, the image isn't published anymore.
    fn clear(&self, i: &Image) -> io::Result<()> {
        let dir = dir(i);
        self.0.remove(&format!("{dir}{RESULT}"))?;
        for name in self.0.list(&dir)? {
            self.0.remove(&name)?;
        }
        Ok(())
    }

    pub fn log(&self, i: &Image, step: &str, text: &mut dyn Read) -> io::Result<()> {
        self.0.put(&format!("{}{step}.log", dir(i)), text)
    }

    /// Publishes the file and its checksums. The inner error says why it is refused. `open` reads the file from its
    /// beginning. A container is read twice, and the published file must be identical to the one that was checked.
    pub fn file<R: Read>(
        &self,
        i: &Image,
        is: Is,
        file: &str,
        open: impl Fn() -> io::Result<R>,
    ) -> io::Result<Result<String, String>> {
        if stays(file) {
            return Ok(Err(format!(
                "{file:?} isn't allowed as the name of an image's file"
            )));
        }
        self.not_yet(i)?;
        match self.published(i, is, file, open) {
            // Retrying doesn't help in either case.
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Err(format!("no {file}: {e}"))),
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                Ok(Err(format!("{file} is truncated")))
            }
            done => done,
        }
    }

    fn published<R: Read>(
        &self,
        i: &Image,
        is: Is,
        file: &str,
        open: impl Fn() -> io::Result<R>,
    ) -> io::Result<Result<String, String>> {
        let mut looked_at = None;
        if is == Is::Container {
            let mut from = Summing::new(open()?);
            let looked = match credentials(&mut from)? {
                Ok(looked) => looked,
                Err(why) => return Ok(Err(why)),
            };
            self.write(i, IMAGE_ID, &format!("{}\n", looked.id))?;
            self.write(i, INDEX, &format!("{}\n", looked.index))?;
            self.write(i, CONFIG_LOG, &looked.said)?;
            // The file was read completely, or it was refused.
            looked_at = Some(from.sum());
        }
        let mut from = open()?;
        let mut head = Vec::new();
        (&mut from).take(512).read_to_end(&mut head)?;
        if is == Is::Disk {
            if let Err(why) = disk::check(&head) {
                return Ok(Err(format!("{file} {why}")));
            }
        }
        let mut from = Summing::new((&head[..]).chain(from));
        let to = format!("{}{file}", dir(i));
        self.0.put(&to, &mut from)?;
        let sum = from.sum();
        if looked_at.is_some_and(|l| l != sum) {
            self.0.remove(&to)?;
            return Ok(Err(
                "the file changed between the check and the upload".into()
            ));
        }
        self.write(i, SUMS, &format!("{sum}  {file}\n"))?;
        Ok(Ok(sum))
    }

    /// Writes the result, after everything else. The file of a failed image is deleted.
    pub fn end(&self, i: &Image, made: &Made) -> io::Result<()> {
        self.not_yet(i)?;
        if made.result != PASS {
            self.drop_file(i)?;
        } else if self.read(i, SUMS)?.is_none() {
            return Err(other(format!("{i} has no file to publish")));
        }
        let text = serde_json::to_string_pretty(made).map_err(io::Error::other)?;
        self.write(i, MADE, &format!("{text}\n"))?;
        self.write(i, COMMIT, &format!("{}\n", i.commit))?;
        self.write(i, RESULT, &format!("{}\n", made.result))
    }

    fn drop_file(&self, i: &Image) -> io::Result<()> {
        let dir = dir(i);
        for name in self.0.list(&dir)? {
            if name.strip_prefix(&dir).is_some_and(|f| !stays(f)) {
                self.0.remove(&name)?;
            }
        }
        Ok(())
    }

    /// Deletes the files of old images, and returns which. `newest` has the commits of main, newest first. An image is
    /// kept if it is one of the STAY newest that passed, if it was requested last, or if a main branch refers to it or
    /// did so within BACK_SECS. `named` returns whether any main branch contains one of these words. If it fails, no
    /// published image is deleted.
    ///
    /// Unfinished images are deleted completely if main has moved on, and all records except the RECORDS newest.
    /// Commits that aren't on main, for example after a force-push, are treated as older than all others.
    pub fn prune(
        &self,
        repo: &str,
        name: &str,
        newest: &[String],
        now: u64,
        named: impl Fn(&[String]) -> io::Result<bool>,
    ) -> io::Result<Vec<Image>> {
        let mut all = self.files(repo, name)?;
        let mut order = Vec::new();
        for commit in newest {
            order.extend(all.remove_entry(commit));
        }
        let on_main = order.len();
        order.extend(all);
        let (mut passed, mut others, mut records) = (Vec::new(), Vec::new(), 0);
        for (n, (commit, files)) in order.into_iter().enumerate() {
            let i = Image {
                repo: repo.into(),
                name: name.into(),
                commit,
            };
            if !files.contains(RESULT) {
                if newest.first() != Some(&i.commit) {
                    self.clear(&i)?;
                }
                continue;
            }
            records += 1;
            if files.contains(PRUNED) {
                // The file may still exist if the store was unreachable when it should have been deleted.
                if records > RECORDS {
                    self.clear(&i)?;
                } else if files.iter().any(|f| !stays(f)) {
                    self.drop_file(&i)?;
                }
                continue;
            }
            if self.whole(&i)? {
                let to = if n < on_main {
                    &mut passed
                } else {
                    &mut others
                };
                to.push((self.asked_at(&i)?, i));
            } else if records > RECORDS {
                self.clear(&i)?;
            }
        }
        others.sort_by_key(|(at, _)| std::cmp::Reverse(*at));
        passed.append(&mut others);
        let last = passed.iter().map(|(at, _)| *at).max();
        let mut old = Vec::new();
        // Check all images, including the newest. When they are older, it matters when they were last in use.
        for (n, (at, i)) in passed.into_iter().enumerate() {
            let before = self.number(&i, NAMED)?;
            if named(&self.words(&i)?)? {
                if before.is_none_or(|b| b + NAMED_SECS <= now) {
                    self.write(&i, NAMED, &now.to_string())?;
                }
                continue;
            }
            // `named` is only updated once in NAMED_SECS, so the image may have been in use for that much longer.
            let live = before.is_some_and(|b| b + NAMED_SECS + BACK_SECS > now);
            if n >= STAY && Some(at) != last && !live {
                old.push(i);
            }
        }
        for i in &old {
            // Mark it first. From then on it can be built again, even if some files still exist.
            let why = format!(
                "its file was deleted: {STAY} newer images had passed, and no main branch referred to it for 30 days\n"
            );
            self.write(i, PRUNED, &why)?;
            self.drop_file(i)?;
        }
        Ok(old)
    }

    /// The words that a main branch can use to refer to an image. A lock file has the commit or the file's checksum. A
    /// manifest has the image's digest, the checksum of its index, or a tag that starts with at least 7 digits of the
    /// commit.
    fn words(&self, i: &Image) -> io::Result<Vec<String>> {
        let mut words = vec![i.commit.chars().take(7).collect()];
        for file in [SUMS, IMAGE_ID, INDEX] {
            let text = self.read(i, file)?.unwrap_or_default();
            words.extend(text.lines().filter_map(|l| {
                let sum = l.split_whitespace().next()?;
                Some(sum.trim_start_matches("sha256:").to_owned())
            }));
        }
        Ok(words)
    }
}

#[cfg(test)]
#[path = "shop_tests.rs"]
pub mod tests;
