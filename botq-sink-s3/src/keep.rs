//! Stores files by checksum. For each file, the bucket has the file once, and a record for each job that made it:
//!
//! - `sha256/SUM`: the file;
//! - `by/SUM/OWNER/JOB-PATH`: a `Maker`, one for each job that made the file. PATH is the start of the checksum of the
//!   file's path. The name ends in `-hidden` if the client's jobs are hidden from others.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex as Lock, PoisonError},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use botq_contract::{
    door::plain,
    sink::{is_sum, About, At, By, Get, LookAnswer, Put, PutAnswer, VERSION},
};
use bytes::{Bytes, BytesMut};
use reqwest::{Response, StatusCode, Url};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::{
    sync::{Mutex, Semaphore},
    time::Instant,
};

use crate::{
    s3::{why, No, S3},
    Config,
};

/// The size of a part, which is held in memory.
pub const PART: usize = 16 << 20;
/// The maximum size of a file. S3 allows 10,000 parts.
pub const MOST: u64 = 10_000 * PART as u64;
/// The number of files that are stored at the same time.
const AT_ONCE: usize = 2;
/// How long the list of the bucket's files is cached. The bucket's lifecycle rule deletes files, so the list gets out
/// of date.
const KNOWN: Duration = Duration::from_secs(3600);
const DAY: u64 = 24 * 3600;
/// The suffix of a record from a hidden client.
const HIDDEN: &str = "-hidden";

/// Who made a file, according to the API.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct Maker {
    pub by: By,
    pub path: String,
    pub size: u64,
    /// Unix seconds.
    pub sent: u64,
}

/// The files in the bucket: their sizes, and which client has which.
#[derive(Default)]
struct Stands {
    sizes: BTreeMap<String, u64>,
    of: BTreeMap<String, BTreeSet<String>>,
}

/// The cached list, and the files that are being stored. These count as if they were already there.
#[derive(Default)]
struct Shares {
    known: Option<(Instant, Stands)>,
    /// The owner, the checksum and the size.
    coming: Vec<(String, String, u64)>,
}

impl Shares {
    /// The total size of this client's files, without the given one.
    fn has(&self, owner: &str, but: &str) -> u64 {
        let mut all = BTreeMap::new();
        for (_, sum, size) in self.coming.iter().filter(|(o, ..)| o == owner) {
            all.insert(sum, *size);
        }
        if let Some((_, stands)) = &self.known {
            let sums = stands.of.get(owner).into_iter().flatten();
            all.extend(sums.filter_map(|s| Some((s, *stands.sizes.get(s)?))));
        }
        let others = all.iter().filter(|(sum, _)| **sum != but);
        others.map(|(_, size)| size).sum()
    }
}

impl Stands {
    fn add(&mut self, owner: &str, sum: &str, size: u64) {
        self.sizes.insert(sum.into(), size);
        self.of
            .entry(owner.into())
            .or_default()
            .insert(sum.to_string());
    }
}

pub struct Keeper {
    config: Config,
    /// botq's store, where the files are downloaded from.
    source: Url,
    store: S3,
    shares: Mutex<Shares>,
    /// Files whose retention period is being restarted because a job uses them.
    renewing: Lock<BTreeSet<String>>,
    room: Semaphore,
}

/// Why a file isn't stored: permanently or temporarily.
enum Not {
    Refused(String),
    Trouble(String),
}

impl From<No> for Not {
    fn from(no: No) -> Not {
        match no {
            No::Full => Not::Refused("there is no room for it here".into()),
            No::Trouble(e) => Not::Trouble(e),
        }
    }
}

fn hex(sum: impl AsRef<[u8]>) -> String {
    sum.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

fn file(sum: &str) -> String {
    format!("sha256/{sum}")
}

fn maker(p: &Put) -> String {
    let path = hex(Sha256::digest(&p.path));
    format!(
        "by/{}/{}/{}-{}{}",
        p.sha256,
        p.by.owner,
        p.by.job,
        &path[..12],
        if p.by.hidden { HIDDEN } else { "" }
    )
}

fn is_owner(s: &str) -> bool {
    let plain = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-';
    !s.is_empty() && s.len() <= 63 && s.bytes().all(plain)
}

impl Keeper {
    pub fn new(config: Config, store: S3) -> Result<Keeper, String> {
        let source = Url::parse(&config.store).map_err(|e| format!("store: {e}"))?;
        if source.scheme() != "http" || source.host().is_none() {
            return Err(format!("store: `{source}` isn't http://HOST:PORT"));
        }
        Ok(Keeper {
            config,
            source,
            store,
            shares: Mutex::default(),
            renewing: Lock::default(),
            room: Semaphore::new(AT_ONCE),
        })
    }

    /// Only URLs in botq's store are allowed, because this service may have access to addresses that its callers don't.
    fn address(&self, from: &str) -> Result<Url, Not> {
        let url = Url::parse(from).ok();
        let plain = |u: &Url| u.username().is_empty() && u.password().is_none();
        let url = url.filter(|u| u.origin() == self.source.origin() && plain(u));
        url.ok_or_else(|| Not::Refused("that is no address in botq's store".into()))
    }

    pub fn about(&self) -> About {
        About {
            sink: VERSION,
            says: format!("Files by their sum, for {} days", self.config.days),
            fields: BTreeMap::new(),
            gives: true,
        }
    }

    /// The names of the file's records, if this client may use the file: either the client made it, or a client did
    /// whose jobs aren't hidden.
    async fn makers(&self, g: &Get) -> Result<Option<Vec<String>>, No> {
        if !is_sum(&g.sha256) {
            return Ok(None);
        }
        let at = format!("by/{}/", g.sha256);
        let all = self
            .store
            .list(&at)
            .await?
            .into_iter()
            .map(|(name, _)| name);
        let all: Vec<_> = all.collect();
        let own = format!("{at}{}/", g.owner);
        let may = |n: &String| n.starts_with(&own) || !n.ends_with(HIDDEN);
        Ok(all.iter().any(may).then_some(all))
    }

    /// Whether the file exists for this client. If so, this restarts the retention period of the file and its records.
    /// The answer doesn't wait for that, because it can take long for a large file.
    pub async fn look(self: &Arc<Self>, g: &Get) -> LookAnswer {
        let looked = async {
            let Some(makers) = self.makers(g).await? else {
                return Ok(None);
            };
            let Some(size) = self.store.size(&file(&g.sha256)).await? else {
                return Ok(None);
            };
            let (keeper, sum) = (self.clone(), g.sha256.clone());
            tokio::spawn(async move { keeper.used(&sum, &makers).await });
            Ok(Some(size))
        };
        match looked.await {
            Ok(Some(size)) => LookAnswer::There(size),
            Ok(None) => LookAnswer::None,
            Err(No::Full) => LookAnswer::Trouble("the store is full".into()),
            Err(No::Trouble(e)) => LookAnswer::Trouble(plain(&e)),
        }
    }

    /// Restarts the retention period. If this fails, the file can still be used until it expires.
    async fn used(&self, sum: &str, makers: &[String]) {
        let renewing = || self.renewing.lock().unwrap_or_else(PoisonError::into_inner);
        if !renewing().insert(sum.into()) {
            return;
        }
        let all = async {
            // One record for each client is enough. There can be as many records as there were jobs.
            let mut last = "";
            for name in makers {
                let owner = name.rsplit_once('/').map_or("", |(o, _)| o);
                if owner != last {
                    self.store.renew(name).await?;
                }
                last = owner;
            }
            self.store.renew(&file(sum)).await
        };
        if let Err(e) = all.await {
            eprintln!("{sum}: not renewed by a use: {e:?}");
        }
        renewing().remove(sum);
    }

    /// Returns the store's response, with the file's contents.
    pub async fn get(&self, g: &Get) -> Result<Option<Response>, No> {
        match self.makers(g).await? {
            Some(_) => self.store.get(&file(&g.sha256)).await,
            None => Ok(None),
        }
    }

    pub async fn put(&self, p: &Put) -> PutAnswer {
        let said = match self.kept(p).await {
            Ok(until) => PutAnswer::Done(At {
                at: format!("sha256:{}", p.sha256),
                until: Some(until),
            }),
            Err(Not::Refused(why)) => PutAnswer::Refused(plain(&why)),
            Err(Not::Trouble(why)) => PutAnswer::Trouble(plain(&why)),
        };
        let by = &p.by;
        let how = match &said {
            PutAnswer::Done(_) => "kept",
            PutAnswer::Refused(why) | PutAnswer::Trouble(why) => why,
        };
        eprintln!("{} of {}'s job {}: {how}", p.sha256, by.owner, by.job);
        said
    }

    /// Returns when the file expires.
    async fn kept(&self, p: &Put) -> Result<u64, Not> {
        if !is_sum(&p.sha256) || !is_owner(&p.by.owner) {
            return Err(Not::Refused("that is no file of a job's".into()));
        }
        if !p.fields.is_empty() {
            return Err(Not::Refused("a job can tell nothing here".into()));
        }
        if p.size > MOST {
            let why = format!(
                "it is larger than the {} GiB that a file here may have",
                MOST >> 30
            );
            return Err(Not::Refused(why));
        }
        let _one = self
            .room
            .acquire()
            .await
            .map_err(|e| Not::Trouble(e.to_string()))?;
        self.share(p).await?;
        let said = self.one(p).await;
        let mut shares = self.shares.lock().await;
        let its =
            |(owner, sum, _): &(String, String, u64)| *owner == p.by.owner && *sum == p.sha256;
        if let Some(at) = shares.coming.iter().position(its) {
            shares.coming.swap_remove(at);
        }
        if let (Ok(_), Some((_, stands))) = (&said, &mut shares.known) {
            stands.add(&p.by.owner, &p.sha256, p.size);
        }
        said
    }

    async fn one(&self, p: &Put) -> Result<u64, Not> {
        let name = file(&p.sha256);
        let there = match self.store.size(&name).await? {
            // The store may not support copying a file over 5 GB onto itself. In that case, the file is stored again.
            Some(size) if size == p.size => match self.store.renew(&name).await {
                Ok(()) => true,
                Err(e) => {
                    eprintln!("{}: not renewed, so it is fetched again: {e:?}", p.sha256);
                    false
                }
            },
            _ => false,
        };
        if !there {
            self.fetch(p, &name).await?;
        }
        let now = SystemTime::now().duration_since(UNIX_EPOCH);
        let now = now.map_or(0, |d| d.as_secs());
        let maker_is = Maker {
            by: p.by.clone(),
            path: p.path.clone(),
            size: p.size,
            sent: now,
        };
        let text = serde_json::to_vec(&maker_is).map_err(|e| Not::Refused(e.to_string()))?;
        self.store.put(&maker(p), text.into()).await?;
        Ok(now + self.config.days * DAY)
    }

    /// Checks the client's limit, and counts the file from now on. A file made by several clients counts for each of
    /// them.
    async fn share(&self, p: &Put) -> Result<(), Not> {
        let Some(each) = self.config.each else {
            return Ok(());
        };
        let mut shares = self.shares.lock().await;
        let old = |(at, _): &(Instant, _)| at.elapsed() > KNOWN;
        if shares.known.as_ref().is_none_or(old) {
            shares.known = Some((Instant::now(), self.all().await?));
        }
        let has = shares.has(&p.by.owner, &p.sha256);
        if has.saturating_add(p.size) <= each {
            let its = (p.by.owner.clone(), p.sha256.clone(), p.size);
            shares.coming.push(its);
            return Ok(());
        }
        Err(Not::Refused(format!(
            "{} has {} MiB here, this has {}, and each client may have {}",
            p.by.owner,
            has >> 20,
            p.size >> 20,
            each >> 20
        )))
    }

    async fn all(&self) -> Result<Stands, No> {
        let mut stands = Stands::default();
        for (name, size) in self.store.list("sha256/").await? {
            if let Some(sum) = name.strip_prefix("sha256/") {
                stands.sizes.insert(sum.into(), size);
            }
        }
        for (name, _) in self.store.list("by/").await? {
            if let [_, sum, owner, _] = name.split('/').collect::<Vec<_>>()[..] {
                stands
                    .of
                    .entry(owner.into())
                    .or_default()
                    .insert(sum.into());
            }
        }
        Ok(stands)
    }

    /// Copies a file from botq's store. It becomes visible only once its checksum has been verified.
    async fn fetch(&self, p: &Put, name: &str) -> Result<(), Not> {
        let from = self.store.client.get(self.address(&p.from)?).send().await;
        let mut from = from.map_err(|e| Not::Trouble(format!("botq's store: {}", why(e))))?;
        match from.status() {
            StatusCode::OK => {}
            StatusCode::NOT_FOUND => {
                return Err(Not::Refused("it is gone from botq's store".into()))
            }
            code => {
                let code = code.as_u16();
                return Err(Not::Trouble(format!("botq's store answers {code}")));
            }
        }
        let (mut sum, mut had) = (Sha256::new(), 0);
        let mut held = BytesMut::new();
        let mut upload = None;
        let all = async {
            while let Some(b) = from
                .chunk()
                .await
                .map_err(|e| Not::Trouble(format!("botq's store: {}", why(e))))?
            {
                had += b.len() as u64;
                if had > p.size {
                    return Err(Not::Refused("it is longer than was said".into()));
                }
                sum.update(&b);
                held.extend_from_slice(&b);
                while held.len() > PART {
                    let part: Bytes = held.split_to(PART).freeze();
                    let of = match &mut upload {
                        Some(of) => of,
                        None => upload.insert(self.store.begin(name).await?),
                    };
                    self.store.part(of, part).await?;
                }
            }
            if had < p.size {
                return Err(Not::Trouble("botq's store broke off".into()));
            }
            if hex(sum.finalize()) != p.sha256 {
                return Err(Not::Refused("its sum isn't what was said".into()));
            }
            let last = std::mem::take(&mut held).freeze();
            match &mut upload {
                None => self.store.put(name, last).await?,
                Some(of) => {
                    self.store.part(of, last).await?;
                    self.store.finish(of).await?;
                }
            }
            Ok(())
        }
        .await;
        if let (Err(_), Some(of)) = (&all, &upload) {
            // If this fails too, the bucket's lifecycle rule deletes the parts.
            if let Err(e) = self.store.abort(of).await {
                eprintln!("{name}: its parts are left: {e:?}");
            }
        }
        all
    }
}
