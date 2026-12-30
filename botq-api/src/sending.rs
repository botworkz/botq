//! Sends a job's output files to its sink. This happens after the job has finished and doesn't affect its result.

use std::{collections::BTreeMap, io};

use botq_contract::{
    door::{Made, TROUBLE},
    environment::Environment,
    job::Job,
    protocol::{Kept, Place},
    sink::{By, LookAnswer, Put, PutAnswer, Sending, Sent, To, NONE},
    store, JobId, Record,
};
use tokio::{io::AsyncWrite, time::sleep};

use crate::{
    cluster::Cluster,
    config::Sink,
    life::{refused, Api, Progress},
    results::Results,
    summed::Summed,
};

/// The delay between retries, as a multiple of `every`: 30 seconds at first, doubling up to 30 minutes.
const FIRST: u32 = 15;
const LAST: u32 = 900;

impl<R: Results + 'static, C: Cluster> Api<R, C> {
    /// Returns the sink for this job's output files, if any.
    pub async fn place(
        &self,
        owner: &str,
        on: &Environment,
        job: &Job,
    ) -> Result<Option<Place>, String> {
        let sinks = &self.config.sinks;
        let may = |name: &str| {
            let here = on.to.as_ref();
            here.is_none_or(|to| to.usual == name || to.may.iter().any(|n| n == name))
                && sinks.get(name).is_some_and(|s| s.is_for(owner))
        };
        let Some(to) = job.out.as_ref().and_then(|o| o.to.as_ref()) else {
            // Files in a sink may be visible to others, so a hidden client has to choose a sink explicitly.
            if self.config.hidden.iter().any(|n| n == owner) {
                return Ok(None);
            }
            let usual = on.to.as_ref().map(|to| &to.usual);
            let usual = usual.or(self.config.to.as_ref()).filter(|n| may(n));
            return Ok(usual.map(|name| Place {
                to: To {
                    sink: name.clone(),
                    fields: BTreeMap::new(),
                },
                usual: true,
            }));
        };
        if to.sink == NONE {
            return Ok(None);
        }
        let Some(sink) = sinks.get(&to.sink).filter(|_| may(&to.sink)) else {
            let there: Vec<_> = sinks
                .keys()
                .map(String::as_str)
                .filter(|n| may(n))
                .collect();
            let there = [&there[..], &[NONE]].concat().join(", ");
            return Err(format!(
                "out: to: no sink {} for this; there are: {there}",
                to.sink
            ));
        };
        let about = self.sinks.about(&to.sink, &sink.address).await?;
        let takes = about.takes(&to.fields);
        takes.map_err(|e| format!("out: to: {}: {e}", to.sink))?;
        Ok(Some(Place {
            to: to.clone(),
            usual: false,
        }))
    }

    /// Resolves the files that a job uses from sinks: sets the size and the sink's name of each.
    pub async fn wants(
        &self,
        owner: &str,
        mut all: BTreeMap<String, Kept>,
    ) -> Result<BTreeMap<String, Kept>, String> {
        for (name, k) in &mut all {
            let at = |e: String| format!("uses: {name}: {e}");
            let from = k.from.clone().or(self.config.to.clone());
            let from = from.ok_or_else(|| at("from: say which sink".into()))?;
            let sink = self.config.sinks.get(&from).filter(|s| s.is_for(owner));
            let sink = sink.ok_or_else(|| at(format!("from: no sink {from} for you")))?;
            let about = self.sinks.about(&from, &sink.address).await?;
            if !about.gives {
                return Err(at(format!("from: {from} gives no files back")));
            }
            match self.sinks.look(&sink.address, &k.sha256, owner).await {
                LookAnswer::There(size) => k.size = size,
                LookAnswer::None => return Err(at(format!("{from} has no file {}", k.sha256))),
                LookAnswer::Trouble(e) => {
                    return Err(format!("{TROUBLE}: the sink {from}: {e}"));
                }
            }
            k.from = Some(from);
        }
        Ok(all)
    }

    /// Copies one of these files into the archive for a job. If the checksum doesn't match, the archive is cut off and
    /// the job doesn't get the file.
    pub async fn hand(
        &self,
        owner: &str,
        dir: &str,
        k: &Kept,
        to: &mut (impl AsyncWrite + Unpin),
    ) -> io::Result<()> {
        let from = k.from.as_deref().unwrap_or_default();
        let gone = || refused(format!("the sink {from} has no file {} any more", k.sha256));
        let sink = self.config.sinks.get(from).ok_or_else(gone)?;
        let bytes = self.sinks.get(&sink.address, &k.sha256, owner).await;
        let bytes = bytes.map_err(|e| io::Error::other(format!("the sink {from}: {e}")))?;
        let mut bytes = Summed::new(bytes.ok_or_else(gone)?);
        self.one(to, &format!("uses/{dir}/{}", k.path), k.size, &mut bytes)
            .await?;
        match bytes.sum().1 == k.sha256 {
            true => Ok(()),
            false => Err(refused(format!(
                "the sink {from} gave another file for {}",
                k.sha256
            ))),
        }
    }

    /// Sends the files until each one is stored or refused. Stops if the job is deleted.
    pub async fn send(&self, id: JobId) {
        let mut refused = BTreeMap::new();
        let mut pause = FIRST;
        loop {
            // Read the record again: the owner may have deleted the job.
            let record = self.jobs().get(&id).map(|e| e.record.clone());
            let Some(record) = record.filter(|r| !Progress::of(&r.job).is_over(true)) else {
                return;
            };
            let trouble = self.round(&record, &mut refused).await;
            let sorry = refused.iter().next().map(|(path, why)| {
                let more = match refused.len() {
                    1 => String::new(),
                    n => format!(", and {} more", n - 1),
                };
                format!("{path}: {why}{more}")
            });
            let Some(trouble) = trouble else {
                self.told(id, |s| {
                    s.state = match sorry {
                        None => Sending::Done,
                        Some(_) => Sending::Failed,
                    };
                    s.note = sorry;
                });
                return self.sealed(id).await;
            };
            eprintln!("job {id}: what it made isn't sent: {trouble}");
            self.told(id, |s| {
                s.note = Some(format!("it is tried again: {trouble}"))
            });
            sleep(self.every * pause).await;
            pause = LAST.min(pause * 2);
        }
    }

    fn told(&self, id: JobId, f: impl FnOnce(&mut Sent)) {
        self.change(id, |e| {
            if let Some(s) = &mut e.record.job.sent {
                f(s);
            }
        });
    }

    /// Tries once to send each file that hasn't been stored. Returns the first temporary error, if any. After such an
    /// error, it continues with the other files unless the sink is unreachable.
    async fn round(
        &self,
        record: &Record,
        refused: &mut BTreeMap<String, String>,
    ) -> Option<String> {
        let id = record.job.id;
        let place = record.job.ran.as_ref().and_then(|r| r.to.as_ref())?;
        let sink = self.config.sinks.get(&place.to.sink);
        let mut trouble = None;
        for m in record.made.iter().filter(|m| m.at.is_none()) {
            if refused.contains_key(&m.path) {
                continue;
            }
            let said = match sink {
                None => PutAnswer::Refused("this sink isn't here any more".into()),
                Some(sink) => self.one_file(record, place, sink, m).await,
            };
            match said {
                PutAnswer::Trouble(why) => {
                    trouble.get_or_insert(why);
                    if let Some(sink) = sink {
                        if !self.sinks.answers(&sink.address).await {
                            return trouble;
                        }
                    }
                }
                PutAnswer::Refused(why) => {
                    refused.insert(m.path.clone(), why);
                }
                PutAnswer::Done(at) => self.change(id, |e| {
                    let made = e.record.made.iter_mut().find(|n| n.path == m.path);
                    if let (Some(made), Some(sent)) = (made, &mut e.record.job.sent) {
                        made.at = Some(at);
                        sent.files += 1;
                    }
                }),
            }
            // The job was deleted, so its other files are gone too.
            if !self.jobs().contains_key(&id) {
                break;
            }
        }
        trouble
    }

    async fn one_file(&self, record: &Record, place: &Place, sink: &Sink, m: &Made) -> PutAnswer {
        let most = sink.usual_most.filter(|_| place.usual);
        if let Some(most) = most.filter(|most| m.size > *most) {
            return PutAnswer::Refused(format!(
                "it has {} MiB, and unasked no more than {} go to {}: name it by `to`",
                m.size >> 20,
                most >> 20,
                place.to.sink
            ));
        }
        let job = &record.job;
        let (Some(sha256), Some(name)) = (&m.sha256, store::made(job.id, &m.path)) else {
            return PutAnswer::Refused("its sum isn't known".into());
        };
        let from = match self.results.address(&name) {
            Ok(from) => from,
            Err(e) => return PutAnswer::Trouble(e.to_string()),
        };
        let put = Put {
            sha256: sha256.clone(),
            size: m.size,
            path: m.path.clone(),
            from,
            by: By {
                owner: record.owner.clone(),
                job: job.id,
                source: job.source.clone(),
                named: job.named.clone(),
                hidden: record.hidden,
            },
            fields: place.to.fields.clone(),
        };
        self.sinks.put(&sink.address, &put).await
    }

    /// Writes the record again, now with the files' locations in the sink.
    async fn sealed(&self, id: JobId) {
        loop {
            {
                // Prevent the job from being deleted at the same time. Writing the record after that would restore the
                // job at the next start.
                let _alone = self.queueing.lock().await;
                let Some(record) = self.jobs().get(&id).map(|e| e.record.clone()) else {
                    return;
                };
                match self.results.end(&record).await {
                    Ok(()) => return,
                    Err(e) => eprintln!("job {id}: its record isn't written: {e}"),
                }
            }
            sleep(self.every * FIRST).await;
        }
    }
}
