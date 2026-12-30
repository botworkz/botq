//! Stores a job's output file as an image, `jobs/OWNER@DIGEST`:
//!
//! - `as: disk`: an image that contains only this file, for a later job to mount;
//! - `as: image`: the file is an image archive as written by docker and BuildKit, and this is its image.
//!
//! The image's tag is `JOB-PATH-MIBm`, with its size in MiB. PATH is the start of the checksum of the file's path. The
//! tag `JOB-PATH-by` has a manifest without an image, which records who made the file, its path and when it was sent
//! (`Record`). It is used to detect files that have already been stored, and can be used to find old images. Nothing is
//! deleted yet.

use std::{
    collections::BTreeMap,
    sync::{Mutex, MutexGuard, PoisonError},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use botq_contract::{
    ask::{Field, Is},
    door::plain,
    sink::{is_sum, About, At, Put, PutAnswer, VERSION},
};
use reqwest::Url;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::{sync::Semaphore, time::timeout};

use crate::{
    archive::{digest, Archive, MANIFEST, TEXT},
    hex,
    registry::{Parts, Registry},
    source::Source,
    tar, Config, Not,
};

/// The empty descriptor of the OCI image specification, used in place of a config and a layer.
const NONE: (&str, &str) = ("application/vnd.oci.empty.v1+json", "{}");
const RECORD: &str = "application/vnd.botq.made.v1";
/// How many files are stored at the same time, and how long another one waits.
const AT_ONCE: usize = 2;
const WAITS: Duration = Duration::from_secs(600);
/// The maximum time for reading and checking an archive. Together with `WAITS`, it must be less than `OPEN_SECS`.
const READS: Duration = Duration::from_secs(45 * 60);
/// The maximum size of a file: 8 TiB.
const FILE: u64 = 8 << 40;

pub struct Keeper {
    config: Config,
    store: Url,
    registry: Registry,
    room: Semaphore,
    /// Files that are being stored, in order of arrival. Each one counts towards the limit for those after it.
    coming: Mutex<Vec<OnItsWay>>,
}

struct OnItsWay {
    repo: String,
    /// `JOB-PATH`.
    whose: String,
    mib: u64,
}

/// An entry in `coming`, by repository and `JOB-PATH`. It is removed on drop.
struct Coming<'a>(&'a Keeper, &'a str, &'a str);

impl Drop for Coming<'_> {
    fn drop(&mut self) {
        self.0
            .coming()
            .retain(|c| (c.repo.as_str(), c.whose.as_str()) != (self.1, self.2));
    }
}

/// Who made an image, and from which file.
#[derive(Serialize, Deserialize, PartialEq, Debug)]
struct Record {
    owner: String,
    job: u64,
    path: String,
    /// The size of the job's file.
    size: u64,
    sha256: String,
    /// The value of the job's field `as`.
    r#as: String,
    /// The image's digest.
    image: String,
    /// Unix seconds.
    sent: u64,
}

/// Splits a tag into `JOB-PATH` and the size in MiB.
fn of(tag: &str) -> Option<(&str, u64)> {
    let (whose, size) = tag.rsplit_once('-')?;
    Some((whose, size.strip_suffix('m')?.parse().ok()?))
}

fn is_owner(s: &str) -> bool {
    let plain = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-';
    let end = |c| s.starts_with(c) || s.ends_with(c);
    // The registry doesn't allow names that start or end with `-`.
    !s.is_empty() && s.len() <= 63 && s.bytes().all(plain) && !end('-')
}

fn refused<T>(why: impl Into<String>) -> Result<T, Not> {
    Err(Not::Refused(why.into()))
}

impl Keeper {
    pub fn new(config: Config) -> Result<Keeper, String> {
        let registry = Registry::new(&config.address)?;
        let store = Url::parse(&config.store).map_err(|e| format!("store: {e}"))?;
        if store.scheme() != "http" || store.path() != "/" || store.query().is_some() {
            return Err("store: http://HOST:PORT, and nothing after it".into());
        }
        Ok(Keeper {
            config,
            store,
            registry,
            room: Semaphore::new(AT_ONCE),
            coming: Mutex::default(),
        })
    }

    fn coming(&self) -> MutexGuard<'_, Vec<OnItsWay>> {
        self.coming.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn about(&self) -> About {
        let how = Field {
            is: Is::Choice,
            optional: false,
            least: None,
            most: None,
            of: vec!["disk".into(), "image".into()],
        };
        About {
            sink: VERSION,
            says: "Images in a registry".into(),
            fields: BTreeMap::from([("as".into(), how)]),
            gives: false,
        }
    }

    pub async fn put(&self, p: &Put) -> PutAnswer {
        let said = match self.kept(p).await {
            Ok(at) => PutAnswer::Done(at),
            Err(Not::Refused(why)) => PutAnswer::Refused(plain(&why)),
            Err(Not::Trouble(why)) => PutAnswer::Trouble(plain(&why)),
        };
        let how = match &said {
            PutAnswer::Done(at) => &at.at,
            PutAnswer::Refused(why) | PutAnswer::Trouble(why) => why,
        };
        eprintln!("{} of {}'s job {}: {how}", p.sha256, p.by.owner, p.by.job);
        said
    }

    async fn kept(&self, p: &Put) -> Result<At, Not> {
        if !is_sum(&p.sha256) || !is_owner(&p.by.owner) {
            return refused("that is no file of a job's");
        }
        // Everyone with access to the registry can read all of its images.
        if p.by.hidden {
            return refused(
                "others can read what is here, and your jobs aren't to be seen by them",
            );
        }
        if let Err(e) = self.about().takes(&p.fields) {
            return refused(e);
        }
        if p.size > FILE {
            return refused("no file is as large as that");
        }
        let repo = format!("jobs/{}", p.by.owner);
        let whose = format!("{}-{}", p.by.job, &hex(Sha256::digest(&p.path))[..24]);
        let mib = p.size.div_ceil(1 << 20).max(1);
        let how = p.fields.get("as").and_then(|v| v.as_str());
        let how = how.unwrap_or_default();
        let at = |digest: &str| At {
            at: format!("{}/{repo}@{digest}", self.config.name),
            until: None,
        };
        let room = timeout(WAITS, self.room.acquire()).await;
        let _room = room.map_err(|_| Not::Trouble("others are on their way".into()))?;
        let _coming = self.comes(&repo, &whose, mib)?;
        if let Some(digest) = self.had(p, how, &repo, &whose).await? {
            return Ok(at(&digest));
        }
        self.share(&repo, &whose, mib).await?;
        let tag = format!("{whose}-{mib}m");
        let from = Source::open(&self.registry.client, &self.store, &p.from, p.size).await?;
        let digest = match how {
            "disk" => self.disk(p, &repo, &tag, from).await?,
            _ => self.image(p, &repo, &tag, from).await?,
        };
        self.record(p, how, &repo, &whose, &digest).await?;
        Ok(at(&digest))
    }

    fn comes<'a>(&'a self, repo: &'a str, whose: &'a str, mib: u64) -> Result<Coming<'a>, Not> {
        let mut coming = self.coming();
        // The client of an earlier request may have disconnected. Once that request has finished, its record is found.
        if coming.iter().any(|c| c.repo == repo && c.whose == whose) {
            return Err(Not::Trouble("it is on its way already".into()));
        }
        coming.push(OnItsWay {
            repo: repo.into(),
            whose: whose.into(),
            mib,
        });
        Ok(Coming(self, repo, whose))
    }

    /// Returns the digest of the image if this file has already been stored.
    async fn had(
        &self,
        p: &Put,
        how: &str,
        repo: &str,
        whose: &str,
    ) -> Result<Option<String>, Not> {
        #[derive(Deserialize)]
        struct Has {
            annotations: BTreeMap<String, String>,
        }
        let by = format!("manifests/{whose}-by");
        let Some(by) = self.registry.text(repo, &by, TEXT).await? else {
            return Ok(None);
        };
        let has = serde_json::from_slice::<Has>(&by).ok();
        let has = has.and_then(|mut has| has.annotations.remove(RECORD));
        let Some(r) = has.and_then(|r| serde_json::from_str::<Record>(&r).ok()) else {
            return Ok(None);
        };
        let same = r.sha256 == p.sha256 && r.r#as == how;
        let there = same
            && self
                .registry
                .has(repo, &format!("manifests/{}", r.image))
                .await?;
        Ok(there.then_some(r.image))
    }

    async fn record(
        &self,
        p: &Put,
        how: &str,
        repo: &str,
        whose: &str,
        image: &str,
    ) -> Result<(), Not> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH);
        let r = Record {
            owner: p.by.owner.clone(),
            job: p.by.job,
            path: p.path.clone(),
            size: p.size,
            sha256: p.sha256.clone(),
            r#as: how.into(),
            image: image.into(),
            sent: now.map_or(0, |now| now.as_secs()),
        };
        let text = serde_json::to_string(&r).map_err(|e| Not::Trouble(e.to_string()))?;
        let none = self.registry.small(repo, NONE.1.into()).await?;
        let none = json!({"mediaType": NONE.0, "digest": none, "size": NONE.1.len()});
        let by = json!({"schemaVersion": 2, "mediaType": MANIFEST, "artifactType": RECORD,
            "config": none, "layers": [none], "annotations": {RECORD: text}});
        let (tag, by) = (format!("{whose}-by"), by.to_string().into());
        self.registry
            .manifest(repo, &tag, MANIFEST, by)
            .await
            .map(drop)
    }

    /// Checks the client's limit. An earlier version of the same file doesn't count.
    async fn share(&self, repo: &str, whose: &str, mib: u64) -> Result<(), Not> {
        let Some(each) = self.config.each.map(|each| each >> 20) else {
            return Ok(());
        };
        let tags = self.registry.tags(repo).await?;
        let mut all: BTreeMap<_, _> = tags.iter().filter_map(|t| of(t)).collect();
        all.remove(whose);
        let sum =
            |all: &BTreeMap<&str, u64>| all.values().fold(0u64, |n, mib| n.saturating_add(*mib));
        let has = sum(&all);
        if has.saturating_add(mib) <= each {
            let coming = self.coming();
            let own = coming.iter().filter(|c| c.repo == repo);
            all.extend(
                own.take_while(|c| c.whose != whose)
                    .map(|c| (c.whose.as_str(), c.mib)),
            );
            return match sum(&all).saturating_add(mib) <= each {
                true => Ok(()),
                // The other file may still fail.
                false => Err(Not::Trouble(
                    "another of yours is on its way, and with it this is too much".into(),
                )),
            };
        }
        refused(format!(
            "you have {has} MiB here, this has {mib}, and each client may have {each}"
        ))
    }

    async fn disk(&self, p: &Put, repo: &str, tag: &str, mut from: Source) -> Result<String, Not> {
        let name = p.path.rsplit('/').next().unwrap_or_default();
        if matches!(name, "." | "..") || name.chars().any(char::is_control) {
            return refused("that is no name for a disk");
        }
        if name.is_empty() || name.len() > tar::NAME_MOST {
            return refused(format!(
                "a disk's name has {} bytes at most",
                tar::NAME_MOST
            ));
        }
        let (before, after) = tar::around(name, p.size);
        let long = (before.len() + after.len()) as u64 + p.size;
        let parts = Parts {
            before,
            from: &mut from,
            size: p.size,
            after,
        };
        let layer = self.registry.blob(repo, parts, None).await?;
        from.right(&p.sha256).await?;
        let config = json!({"architecture": self.config.architecture, "os": "linux", "config": {},
            "rootfs": {"type": "layers", "diff_ids": [layer]}});
        let config = config.to_string().into_bytes();
        let has = config.len();
        let config = self.registry.small(repo, config).await?;
        let manifest = json!({"schemaVersion": 2, "mediaType": MANIFEST,
            "config": {"mediaType": "application/vnd.oci.image.config.v1+json", "digest": config, "size": has},
            "layers": [{"mediaType": "application/vnd.oci.image.layer.v1.tar", "digest": layer, "size": long}]});
        let manifest = manifest.to_string().into();
        self.registry.manifest(repo, tag, MANIFEST, manifest).await
    }

    async fn image(&self, p: &Put, repo: &str, tag: &str, from: Source) -> Result<String, Not> {
        // If reading took longer, the URL would expire before the blobs are read, and a retry wouldn't help. Sending
        // the blobs may take longer, because those that have been sent are kept for the next try.
        let archive = timeout(READS, Archive::read(from, p.size, &p.sha256)).await;
        let archive = archive.map_err(|_| Not::Refused("it takes too long to read".into()))??;
        let (client, store) = (&self.registry.client, &self.store);
        let (kind, name, place) = archive.one()?;
        let mut from = Source::part(client, store, &p.from, place).await?;
        let manifest = from.some(place.size as usize).await?;
        if digest(&manifest) != name {
            return Err(Not::Trouble(
                "botq's store gave another file than before".into(),
            ));
        }
        for (sum, place) in archive.parts(kind, &manifest)? {
            // Skip blobs from an earlier try.
            let there = format!("blobs/sha256:{sum}");
            if self.registry.has(repo, &there).await? {
                continue;
            }
            let mut from = Source::part(client, store, &p.from, place).await?;
            let parts = Parts {
                before: Vec::new(),
                from: &mut from,
                size: place.size,
                after: Vec::new(),
            };
            let should = format!("sha256:{sum}");
            self.registry.blob(repo, parts, Some(&should)).await?;
        }
        self.registry.manifest(repo, tag, kind, manifest).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tags_and_owners() {
        assert_eq!(of("12-abc-3000m"), Some(("12-abc", 3000)));
        for other in ["keep", "12-abc-by", "12-abc", "12-abc-m", "12-abc-3g"] {
            assert_eq!(of(other), None, "{other}");
        }
        for (name, is) in [("alice", true), ("-a", false), ("a/b", false), ("", false)] {
            assert_eq!(is_owner(name), is, "{name}");
        }
    }
}
