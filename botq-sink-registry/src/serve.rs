//! Serves the interface of `botq_contract::sink` over HTTP. There is no authentication: the cluster's network policy
//! has to control access.

use std::{convert::Infallible, io, sync::Arc, time::Duration};

use botq_contract::sink::{Put, ABOUT, EVERY_SECS, GET, LOOK, PUT};
use bytes::Bytes;
use http_body_util::{combinators::BoxBody, BodyExt, Full, Limited, StreamBody};
use hyper::{
    body::{Frame, Incoming},
    server::conn::http1,
    service::service_fn,
    Method, Request, Response, StatusCode,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use serde::de::DeserializeOwned;
use tokio::{
    net::TcpListener,
    sync::{mpsc, Semaphore},
    time::{interval, sleep},
};

use crate::keep::Keeper;

const CONNECTIONS: usize = 128;
/// The maximum size of a request. A `Put` contains only a job's path and fields.
const ASKED: usize = 256 << 10;

type Page = Response<BoxBody<Bytes, io::Error>>;

fn says(status: StatusCode, bytes: impl Into<Bytes>) -> Page {
    let mut page = Response::new(Full::new(bytes.into()).map_err(|e| match e {}).boxed());
    *page.status_mut() = status;
    page
}

fn line(of: &impl serde::Serialize) -> Bytes {
    let mut text = serde_json::to_vec(of).unwrap_or_default();
    text.push(b'\n');
    text.into()
}

async fn asked<T: DeserializeOwned>(r: Request<Incoming>) -> Result<T, Box<Page>> {
    let bad = |e: &dyn std::fmt::Display| Box::new(says(StatusCode::BAD_REQUEST, format!("{e}\n")));
    let body = Limited::new(r.into_body(), ASKED).collect().await;
    let body = body.map_err(|e| bad(&e))?;
    serde_json::from_slice(&body.to_bytes()).map_err(|e| bad(&e))
}

async fn put(keeper: Arc<Keeper>, r: Request<Incoming>) -> Page {
    let put = match asked::<Put>(r).await {
        Ok(put) => put,
        Err(e) => return *e,
    };
    let (to, from) = mpsc::channel::<Bytes>(4);
    // This runs in its own task, so that it completes even if the API disconnects. The API then asks again, and finds
    // the file.
    tokio::spawn(async move {
        let mut keeps = std::pin::pin!(keeper.put(&put));
        let mut every = interval(Duration::from_secs(EVERY_SECS / 2));
        let said = loop {
            tokio::select! {
                said = &mut keeps => break said,
                _ = every.tick() => drop(to.try_send(Bytes::from_static(b"\n"))),
            }
        };
        let _ = to.send(line(&said)).await;
    });
    let lines = futures_util::stream::unfold(from, |mut from| async {
        let line = from.recv().await?;
        Some((Ok::<_, io::Error>(Frame::data(line)), from))
    });
    Response::new(BodyExt::boxed(StreamBody::new(lines)))
}

async fn answer(keeper: Arc<Keeper>, r: Request<Incoming>) -> Page {
    match (r.method(), r.uri().path()) {
        (&Method::GET, ABOUT) => says(StatusCode::OK, line(&keeper.about())),
        (&Method::POST, PUT) => put(keeper, r).await,
        // `gives` is false: nodes pull the images from the registry, and this service returns no files.
        (&Method::POST, LOOK | GET) => says(StatusCode::NOT_FOUND, "\n"),
        (_, ABOUT | PUT | LOOK | GET) => says(StatusCode::METHOD_NOT_ALLOWED, "\n"),
        _ => says(StatusCode::NOT_FOUND, "\n"),
    }
}

pub async fn serve(keeper: Arc<Keeper>, listener: TcpListener) -> Infallible {
    let most = Arc::new(Semaphore::new(CONNECTIONS));
    loop {
        let one = most.clone().acquire_owned().await;
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(e) => {
                eprintln!("no connection: {e}");
                sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        let keeper = keeper.clone();
        tokio::spawn(async move {
            let _one = one;
            let service = service_fn(|r| {
                let keeper = keeper.clone();
                async move { Ok::<_, Infallible>(answer(keeper, r).await) }
            });
            let served = http1::Builder::new()
                .timer(TokioTimer::new())
                .header_read_timeout(Duration::from_secs(60))
                .serve_connection(TokioIo::new(stream), service);
            // Ignore clients that disconnect early.
            let _ = served.await;
        });
    }
}
