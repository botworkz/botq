//! botq's API: see ../botq-contract/CONTRACT.md.
//!
//! `door` takes a connection, `calls` answers what it asks, and `life` brings each job from its queueing to
//! its record, by `cluster` (done by `kubernetes`) and `results` (done by `s3`). `repos` has the pushed
//! commits, `room` makes room in the store, and `still` ends a stream on which nothing moves.
#![forbid(unsafe_code)]

pub mod calls;
pub mod cluster;
pub mod config;
pub mod door;
pub mod environments;
pub mod kubernetes;
pub mod life;
pub mod repos;
pub mod results;
pub mod room;
pub mod s3;
pub mod still;
#[cfg(test)]
mod tests;
pub mod yaml;

/// Unix seconds.
fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}
