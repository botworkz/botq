//! Room in the store for what a job made: none that has run well is lost at once because the store is
//! full. Its owner's older ones like it go, or it waits a while.

use std::{
    collections::BTreeMap,
    sync::atomic::{AtomicBool, Ordering::Relaxed},
    time::Duration,
};

use botq_contract::{
    protocol::{JobInfo, Ran, State},
    JobId, Record,
};
use tokio::time::{sleep, Instant};

use crate::{
    calls::trouble,
    cluster::{Cluster, Pod},
    life::{Api, Entry, Kept, Progress},
    now,
    results::Results,
};

/// What a job leaves, if none like it is known and it may leave as much.
const LEAVES: u64 = 4 << 30;

/// How often a job that waits looks for room: 60 times, half a minute apart. Its pod has an hour more
/// than its job (`pod::SPARE_SECS`).
const LOOKS: u32 = 60;

fn gb(b: u64) -> String {
    format!("{}.{} GB", b / 1_000_000_000, b / 100_000_000 % 10)
}

fn repo(j: &JobInfo) -> &str {
    j.source.as_ref().map_or("", |s| &s.repo)
}

/// Whether two jobs make the same, each in its version.
fn alike(a: &Record, b: &Record) -> bool {
    let (i, j) = (&a.job, &b.job);
    let same = match (&i.ran, &j.ran) {
        _ if i.named.is_some() || j.named.is_some() => i.named == j.named,
        // By its image's name too, whatever the digest.
        (Some(a), Some(b)) => {
            let of = |r: &Ran| r.image.split('@').next().map(str::to_owned);
            of(a) == of(b) && (&a.job.run, &a.job.ask) == (&b.job.run, &b.job.ask)
        }
        _ => false,
    };
    same && i.on == j.on && repo(i) == repo(j)
}

/// What its owner's last one that passed left.
fn leaves<'a>(
    owner: &str,
    like: impl Fn(&Record) -> bool,
    jobs: impl DoubleEndedIterator<Item = &'a Entry>,
) -> Option<u64> {
    let mut last = jobs
        .rev()
        .map(|e| &e.record)
        .filter(|r| r.owner == owner && r.job.state == State::Succeeded && like(r));
    last.next().map(|r| r.made.iter().map(|m| m.size).sum())
}

/// The oldest of `old`, as many as it takes for `lacks` bytes; none if all of them aren't enough.
fn enough(old: &[(JobId, u64)], lacks: u64) -> Vec<JobId> {
    let mut freed = 0;
    let mut go = Vec::new();
    for (id, size) in old {
        if freed >= lacks {
            break;
        }
        freed += size;
        go.push(*id);
    }
    if freed < lacks {
        go.clear();
    }
    go
}

/// What all but this one have.
fn others(stands: &BTreeMap<JobId, u64>, id: JobId) -> u64 {
    let others = stands.iter().filter(|(i, _)| **i != id);
    others.map(|(_, size)| size).sum()
}

impl<R: Results + 'static, C: Cluster> Api<R, C> {
    /// What each job has in the store, in bytes.
    async fn stands(&self) -> std::io::Result<BTreeMap<JobId, u64>> {
        let mut all = BTreeMap::new();
        for (name, size) in self.results.list("jobs/").await? {
            let id = name.split('/').nth(1).and_then(|id| id.parse().ok());
            // What is no job's counts too.
            *all.entry(id.unwrap_or(0)).or_default() += size;
        }
        Ok(all)
    }

    /// What this one's jobs may have in the store together, if there is a limit.
    fn share(&self) -> Option<u64> {
        self.config.each.bytes
    }

    /// What of it all is of this owner's jobs.
    fn of_owner(&self, stands: &BTreeMap<JobId, u64>, owner: &str) -> BTreeMap<JobId, u64> {
        let jobs = self.jobs();
        let of = |id: &JobId| jobs.get(id).is_some_and(|e| e.record.owner == owner);
        let own = stands.iter().filter(|(id, _)| of(id));
        own.map(|(id, size)| (*id, *size)).collect()
    }

    /// What is free for this job, whose own files are written anew: in the store, and of its owner's
    /// share. None if neither has a limit.
    pub async fn free(&self, owner: &str, id: JobId) -> std::io::Result<Option<u64>> {
        let (most, share) = (self.config.store.results, self.share());
        if most.or(share).is_none() {
            return Ok(None);
        }
        let stands = self.stands().await?;
        let most = most.map(|m| m.saturating_sub(others(&stands, id)));
        let share = share.map(|s| s.saturating_sub(others(&self.of_owner(&stands, owner), id)));
        Ok(most.into_iter().chain(share).min())
    }

    /// Whether this owner's jobs may have one more, whose commit has `tree` bytes. All that they have in the
    /// store counts, and for those that haven't ended what the last one like it left.
    pub async fn has_share(&self, owner: &str, tree: u64) -> Result<(), String> {
        let Some(share) = self.share() else {
            return Ok(());
        };
        let stands = self.stands().await.map_err(trouble)?;
        let has: u64 = self.of_owner(&stands, owner).values().sum();
        let jobs = self.jobs();
        let to_come: u64 = jobs
            .values()
            .map(|e| &e.record)
            .filter(|r| r.owner == owner && !r.job.state.is_done())
            .filter_map(|r| leaves(owner, |l| alike(l, r), jobs.values()))
            .sum();
        if has + to_come + tree < share {
            return Ok(());
        }
        Err(format!(
            "your jobs' files have {} MiB, those that haven't ended leave some {}, this commit has {}, and all may \
             have {}: `drop` some",
            has >> 20,
            to_come >> 20,
            tree >> 20,
            share >> 20
        ))
    }

    /// If the store may have too little room at this one's end, it is said, and that is all.
    pub async fn short(&self, record: &Record) -> Option<String> {
        let owner = &record.owner;
        // What it may leave, if anything.
        let most = |r: &Record| r.job.ran.as_ref().map(|r| r.out).filter(|o| *o > 0);
        let out = most(record)?;
        let free = self.free(owner, JobId::MAX).await.ok()??;
        let jobs = self.jobs();
        // Those before it take theirs first.
        let before: u64 = jobs
            .values()
            .map(|e| &e.record)
            .filter(|r| !r.job.state.is_done() && most(r).is_some())
            .filter_map(|r| leaves(&r.owner, |l| alike(l, r), jobs.values()))
            .sum();
        let last = leaves(owner, |r| alike(r, record), jobs.values());
        if free.saturating_sub(before) >= last.unwrap_or(LEAVES.min(out)) {
            return None;
        }
        let before = match before {
            0 => String::new(),
            b => format!(", the jobs before this one leave some {}", gb(b)),
        };
        let left = match last {
            Some(b) => format!("the last one of these left {}", gb(b)),
            None => "what this one leaves isn't known".into(),
        };
        Some(format!(
            "the store for jobs' files has {} free{before}, and {left}. It runs all the same. If there is no \
             room at its end, your older ones like it go, or it waits for half an hour, and then \
             what it made is lost: `drop` jobs whose files nobody needs",
            gb(free)
        ))
    }

    /// What a job made, once the store has it. One that has failed waits for no room.
    pub async fn kept(&self, record: &Record, passed: bool) -> Result<Kept, String> {
        let id = record.job.id;
        let began = Instant::now();
        let until = began + self.pause() * LOOKS;
        let mut said = false;
        let again = AtomicBool::new(false);
        loop {
            let what = "what it made isn't kept";
            let need = match self
                .often(id, what, Some(began), || {
                    self.take(record, again.swap(true, Relaxed))
                })
                .await?
            {
                Ok(made) => {
                    self.change(id, |e| e.record.job.waits = None);
                    return Ok(made);
                }
                Err(need) => need,
            };
            loop {
                let full =
                    "the store is full, or your share of it: drop jobs' files that you don't need";
                let limit = self.config.store.results.or(self.share());
                if !passed || limit.is_none() {
                    return Err(full.into());
                }
                match self.make_room(record, need).await {
                    Ok(true) if Instant::now() < until => break,
                    Ok(_) => {}
                    Err(e) => eprintln!("job {id}: {}", trouble(e)),
                }
                if !said {
                    said = true;
                    self.report(&format!("job {id} waits for room")).await;
                }
                if Instant::now() >= until {
                    return Err(format!("{full} (it waited for {} of room)", gb(need)));
                }
                let waits = format!("waits for {} of room in the store: `drop` jobs", gb(need));
                self.change(id, |e| e.record.job.waits = Some(waits));
                sleep(self.pause()).await;
                if let Ok(Pod::Over(why)) = self.cluster.pod(id).await {
                    return Err(format!("its pod ended: {why}"));
                }
            }
        }
    }

    fn pause(&self) -> Duration {
        self.every * 15
    }

    /// Whether there is so much room for this job, by dropping older ones like it if it takes that, and if
    /// that is enough. None that another job still needs goes.
    async fn make_room(&self, record: &Record, need: u64) -> std::io::Result<bool> {
        let id = record.job.id;
        // A job that is queued meanwhile may use one of these.
        let _alone = self.queueing.lock().await;
        let stands = self.stands().await?;
        let over = |stands: &BTreeMap<JobId, u64>, most: Option<u64>| {
            most.map_or(0, |m| (others(stands, id) + need).saturating_sub(m))
        };
        // The store may have more than it should by now.
        let own = self.of_owner(&stands, &record.owner);
        let lacks = over(&stands, self.config.store.results).max(over(&own, self.share()));
        if lacks == 0 {
            return Ok(true);
        }
        let old: Vec<_> = {
            let jobs = self.jobs();
            let old = jobs.values().map(|e| &e.record).filter(|r| {
                r.owner == record.owner
                    && r.job.id < id
                    && r.job.state.is_done()
                    && alike(r, record)
                    && self.user(&jobs, r.job.id).is_none()
            });
            let mut old: Vec<_> = old.collect();
            // Evict jobs whose files still have to be sent last.
            old.sort_by_key(|r| (!Progress::of(&r.job).is_over(true), r.job.id));
            old.iter()
                .filter_map(|r| Some((r.job.id, *stands.get(&r.job.id)?)))
                .collect()
        };
        let go = enough(&old, lacks);
        for old in &go {
            self.remove(*old).await?;
        }
        if go.is_empty() {
            return Ok(false);
        }
        let went: Vec<_> = go.iter().map(JobId::to_string).collect();
        let note = format!(
            "the store was full, or your share of it: your older jobs like this one went, {}",
            went.join(", ")
        );
        eprintln!("job {id}: {note}");
        self.change(id, |e| e.record.job.note = Some(note));
        Ok(true)
    }

    /// The job that uses what this one made, and hasn't ended.
    pub fn user(&self, jobs: &BTreeMap<JobId, Entry>, id: JobId) -> Option<JobId> {
        let by = |r: &Record| {
            let uses = |ran: &Ran| ran.uses.values().any(|used| *used == id);
            !r.job.state.is_done() && r.job.ran.as_deref().is_some_and(uses)
        };
        let user = jobs.values().find(|e| by(&e.record));
        user.map(|e| e.record.job.id)
    }

    /// Into the log, which no client reads: whose jobs' files stand in the store, of which repository, how
    /// many bytes, and for how long. No command and no name.
    pub async fn report(&self, why: &str) {
        let stands = match self.stands().await {
            Ok(s) => s,
            Err(e) => return eprintln!("{why}; what the store has isn't known: {e}"),
        };
        let mut of: BTreeMap<(String, String), (u64, u64, u64)> = BTreeMap::new();
        let (mut running, now) = (0, now());
        {
            let jobs = self.jobs();
            running += jobs
                .values()
                .filter(|e| !e.record.job.state.is_done())
                .count();
            for (id, size) in &stands {
                let r = jobs.get(id).map(|e| &e.record);
                let whose = r.map_or(("nobody known".into(), String::new()), |r| {
                    (r.owner.clone(), repo(&r.job).to_string())
                });
                let since = r.map_or(now, |r| r.job.finished_at.unwrap_or(now));
                let (count, bytes, oldest) = of.entry(whose).or_insert((0, 0, now));
                *count += 1;
                *bytes += size;
                *oldest = since.min(*oldest);
            }
        }
        let all = gb(stands.values().sum());
        let most = self
            .config
            .store
            .results
            .map_or(String::new(), |m| format!(" of {}", gb(m)));
        eprintln!(
            "{why}: {running} jobs haven't ended, and the store has {all}{most} of jobs' files"
        );
        for ((owner, repo), (count, bytes, oldest)) in of {
            let hours = now.saturating_sub(oldest) / 3600;
            eprintln!(
                "  {owner} {repo}: {} of {count} jobs, the oldest {hours} h",
                gb(bytes)
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_oldest_go_and_no_more_than_it_takes() {
        let old = [(1, 5), (2, 5), (3, 5)];
        for (lacks, go) in [
            (1, vec![1]),
            (5, vec![1]),
            (6, vec![1, 2]),
            (15, vec![1, 2, 3]),
            (16, vec![]),
        ] {
            assert_eq!(enough(&old, lacks), go, "{lacks}");
        }
    }
}
