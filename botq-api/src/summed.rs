//! Computes a file's checksum while it is read.

use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
};

use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, ReadBuf};

pub struct Summed<R> {
    of: R,
    sum: Sha256,
}

impl<R> Summed<R> {
    pub fn new(of: R) -> Self {
        Summed {
            of,
            sum: Sha256::new(),
        }
    }

    /// Returns the checksum of everything read so far, in hex.
    pub fn sum(self) -> (R, String) {
        let sum = self.sum.finalize();
        (self.of, sum.iter().map(|b| format!("{b:02x}")).collect())
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for Summed<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        to: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let had = to.filled().len();
        let read = Pin::new(&mut self.of).poll_read(cx, to);
        self.sum.update(&to.filled()[had..]);
        read
    }
}
