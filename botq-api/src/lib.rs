//! botq's API: see ../botq-contract/CONTRACT.md.
//!
//! `door` takes a connection, `calls` answers what it asks, and `life` brings each job from its queueing to
//! its record, by `cluster` (done by `kubernetes`) and `results` (done by `s3`). `repos` has the pushed
//! commits, `room` makes room in the store, `line` decides the order in which jobs start, `others` reads what other
//! pods request on the build nodes, `sending` sends output files to `sinks`, `summed` computes checksums, and `still`
//! ends a stream on which nothing moves.
#![forbid(unsafe_code)]

pub mod calls;
pub mod cluster;
pub mod config;
pub mod door;
pub mod environments;
pub mod kubernetes;
pub mod life;
pub mod line;
pub mod others;
pub mod repos;
pub mod results;
pub mod room;
pub mod s3;
pub mod sending;
#[cfg(test)]
mod sending_tests;
pub mod sinks;
pub mod still;
pub mod summed;
#[cfg(test)]
mod tests;
pub mod yaml;

/// Unix seconds.
pub fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}
