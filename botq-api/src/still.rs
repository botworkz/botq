//! A stream that may not stand still. The other side of an exec can be gone without a word, as when
//! its node's kubelet starts anew, and then neither a read nor a write ever ends.

use std::{
    future::Future,
    io,
    pin::Pin,
    task::{ready, Context, Poll},
    time::Duration,
};

use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    time::{sleep, Sleep},
};

/// Fails once a read or a write has waited for `limit`.
pub struct Still<S> {
    stream: S,
    limit: Duration,
    waits: Option<Pin<Box<Sleep>>>,
}

impl<S: Unpin> Still<S> {
    pub fn new(stream: S, limit: Duration) -> Still<S> {
        Still {
            stream,
            limit,
            waits: None,
        }
    }

    fn poll<T>(
        &mut self,
        cx: &mut Context<'_>,
        ask: impl FnOnce(Pin<&mut S>, &mut Context<'_>) -> Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        if let Poll::Ready(done) = ask(Pin::new(&mut self.stream), cx) {
            self.waits = None;
            return Poll::Ready(done);
        }
        let limit = self.limit;
        ready!(self
            .waits
            .get_or_insert_with(|| Box::pin(sleep(limit)))
            .as_mut()
            .poll(cx));
        let said = format!("the pod's stream stood still for {} s", limit.as_secs());
        Poll::Ready(Err(io::Error::new(io::ErrorKind::TimedOut, said)))
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Still<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        to: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.poll(cx, |s, cx| s.poll_read(cx, to))
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Still<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.poll(cx, |s, cx| s.poll_write(cx, bytes))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll(cx, |s, cx| s.poll_flush(cx))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll(cx, |s, cx| s.poll_shutdown(cx))
    }
}
