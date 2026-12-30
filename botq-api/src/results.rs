//! What a job left, in the store. Whose job it is was looked at before any of these.

use std::{future::Future, io};

pub use botq_contract::JobId;
use botq_contract::Record;
use tokio::io::AsyncRead;

/// A file's bytes, with how many they are.
pub struct File<R> {
    pub size: u64,
    pub bytes: R,
}

/// The names are `botq_contract::store`'s. Nothing is held in memory as a whole: a file can have 5G.
pub trait Results: Send + Sync {
    type Bytes: AsyncRead + Send + Unpin;

    /// A file under a name of `botq_contract::store`, whole and of `size` bytes, or an error and no file. The
    /// error's kind is `StorageFull` if the bucket has no room: a job's owner is told that, and what
    /// was kept of the job is removed, which makes room for its record.
    fn put(
        &self,
        name: &str,
        size: u64,
        bytes: impl AsyncRead + Send + Unpin,
    ) -> impl Future<Output = io::Result<()>> + Send;

    /// The job's record, after all its files.
    fn end(&self, record: &Record) -> impl Future<Output = io::Result<()>> + Send;

    /// The records of all jobs that are there: the API reads them at its start.
    fn records(&self) -> impl Future<Output = io::Result<Vec<Record>>> + Send;

    /// A file by its name, or None if it isn't there, or not any more.
    fn get(&self, name: &str)
        -> impl Future<Output = io::Result<Option<File<Self::Bytes>>>> + Send;

    /// Returns a URL that gives read access to this one file for `sink::OPEN_SECS`. No other credentials are needed.
    fn address(&self, name: &str) -> io::Result<String>;

    /// The names under a prefix that ends in `/`, and their sizes.
    fn list(&self, prefix: &str) -> impl Future<Output = io::Result<Vec<(String, u64)>>> + Send;

    /// Removes one file of a job's, such as a tree that its job has. One that isn't there is no error.
    fn forget(&self, name: &str) -> impl Future<Output = io::Result<()>> + Send;

    /// Removes all of a job's, the record first, and says how many bytes that were.
    fn remove(&self, id: JobId) -> impl Future<Output = io::Result<u64>> + Send;
}
