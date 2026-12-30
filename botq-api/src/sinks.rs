//! The API's client for sinks. The interface is defined in `botq_contract::sink`.

use std::{
    collections::BTreeMap,
    io,
    sync::{Mutex, PoisonError},
    time::Duration,
};

use botq_contract::{
    door::{plain, TROUBLE},
    sink::{
        About, Get, LookAnswer, Put, PutAnswer, ABOUT, ANSWER_MOST, AT_MOST, EVERY_SECS, GET, LOOK,
        PUT,
    },
};
use futures_util::TryStreamExt;
use reqwest::{RequestBuilder, StatusCode};
use tokio::{io::AsyncRead, time::timeout};
use tokio_util::io::StreamReader;

/// The timeout for `ABOUT`. Queueing a job can wait for it.
const SOON: Duration = Duration::from_secs(5);
/// The maximum time without any data from a sink that is processing a file.
const STILL: Duration = Duration::from_secs(3 * EVERY_SECS);

pub struct Sinks {
    client: reqwest::Client,
    /// The last description from each sink, for when it is unavailable.
    said: Mutex<BTreeMap<String, About>>,
}

fn why(e: reqwest::Error) -> String {
    let e = e.without_url();
    let mut text = e.to_string();
    let mut why = std::error::Error::source(&e);
    while let Some(w) = why {
        text = format!("{text}: {w}");
        why = w.source();
    }
    text
}

async fn answer(ask: RequestBuilder) -> Result<Vec<u8>, String> {
    let mut r = ask.send().await.map_err(why)?;
    if r.status() != StatusCode::OK {
        return Err(format!("it answers {}", r.status().as_u16()));
    }
    let mut all = Vec::new();
    while let Some(b) = r.chunk().await.map_err(why)? {
        // Empty lines are keep-alives.
        let empty = all.is_empty() && b.iter().all(u8::is_ascii_whitespace);
        if !empty {
            all.extend_from_slice(&b);
        }
        if all.len() > ANSWER_MOST {
            return Err("its answer is too long".into());
        }
    }
    Ok(all)
}

impl Sinks {
    pub fn new() -> Result<Self, String> {
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .read_timeout(STILL);
        Ok(Sinks {
            client: client.build().map_err(|e| format!("a client: {e}"))?,
            said: Mutex::default(),
        })
    }

    /// Returns the sink's current description, or the last known one if it is unavailable.
    pub async fn about(&self, name: &str, address: &str) -> Result<About, String> {
        let ask = answer(self.client.get(format!("{address}{ABOUT}")));
        let said = timeout(SOON, ask).await;
        let said = said.unwrap_or_else(|_| Err("it doesn't answer".into()));
        let about = said.and_then(|text| {
            let about: About = serde_json::from_slice(&text).map_err(|e| e.to_string())?;
            about.check().map(|()| about)
        });
        let mut last = self.said.lock().unwrap_or_else(PoisonError::into_inner);
        match about {
            Ok(about) => {
                last.insert(name.into(), about.clone());
                Ok(about)
            }
            Err(e) => last.get(name).cloned().ok_or_else(|| {
                eprintln!("the sink {name}: {e}");
                format!("{TROUBLE}: the sink {name} doesn't say what it takes")
            }),
        }
    }

    /// Whether the sink is reachable.
    pub async fn answers(&self, address: &str) -> bool {
        let ask = answer(self.client.get(format!("{address}{ABOUT}")));
        matches!(timeout(SOON, ask).await, Ok(Ok(_)))
    }

    fn asks(&self, address: &str, what: &str, sum: &str, owner: &str) -> RequestBuilder {
        let get = Get {
            sha256: sum.into(),
            owner: owner.into(),
        };
        let body = serde_json::to_vec(&get).unwrap_or_default();
        self.client.post(format!("{address}{what}")).body(body)
    }

    /// Returns the size of a file that a job of this client needs.
    pub async fn look(&self, address: &str, sum: &str, owner: &str) -> LookAnswer {
        let ask = answer(self.asks(address, LOOK, sum, owner));
        let said = timeout(STILL, ask).await;
        let said = said.unwrap_or_else(|_| Err("it doesn't answer".into()));
        let read = |text: Vec<u8>| serde_json::from_slice(&text).map_err(|e| e.to_string());
        match said.and_then(read) {
            Ok(LookAnswer::Trouble(e)) | Err(e) => LookAnswer::Trouble(plain(&e)),
            Ok(said) => said,
        }
    }

    /// Returns the file's contents, or `None` if it no longer exists. The caller has to verify the checksum.
    pub async fn get(
        &self,
        address: &str,
        sum: &str,
        owner: &str,
    ) -> io::Result<Option<impl AsyncRead + Send + Unpin>> {
        let ask = self.asks(address, GET, sum, owner).send().await;
        let r = ask.map_err(|e| io::Error::other(why(e)))?;
        match r.status() {
            StatusCode::OK => {
                let bytes = r.bytes_stream().map_err(|e| io::Error::other(why(e)));
                Ok(Some(StreamReader::new(Box::pin(bytes))))
            }
            StatusCode::NOT_FOUND => Ok(None),
            code => Err(io::Error::other(format!("it answers {}", code.as_u16()))),
        }
    }

    /// Returns once the sink has stored the file or reported that it can't.
    pub async fn put(&self, address: &str, put: &Put) -> PutAnswer {
        // Replace the file's URL, which gives read access to it: this text is shown to users.
        let shown = |s: &str| plain(&s.replace(&put.from, "the file's address"));
        let body = match serde_json::to_vec(put) {
            Ok(b) => b,
            Err(e) => return PutAnswer::Refused(e.to_string()),
        };
        let ask = self.client.post(format!("{address}{PUT}")).body(body);
        let said = answer(ask).await;
        let said = said
            .and_then(|text| serde_json::from_slice(&text).map_err(|_| "it broke off".to_string()));
        match said {
            Ok(PutAnswer::Done(at)) => {
                let right = !at.at.is_empty() && at.at.len() <= AT_MOST;
                match right && !at.at.contains(char::is_control) {
                    true => PutAnswer::Done(at),
                    false => PutAnswer::Trouble("it doesn't say where the file is".into()),
                }
            }
            Ok(PutAnswer::Refused(e)) => PutAnswer::Refused(shown(&e)),
            Ok(PutAnswer::Trouble(e)) | Err(e) => PutAnswer::Trouble(shown(&e)),
        }
    }
}
