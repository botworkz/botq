//! botq's API: see ../botq-contract/CONTRACT.md.
//!
//! So far it is what the operator configures, `config` and `environments`, the pushed commits, `repos`, what is asked
//! of the cluster, `cluster`, done by `kubernetes`, and where a job's log, its record and its files are kept:
//! `results`, done by `s3`.
#![forbid(unsafe_code)]

pub mod cluster;
pub mod config;
pub mod environments;
pub mod kubernetes;
pub mod repos;
pub mod results;
pub mod s3;
#[cfg(test)]
mod tests;
pub mod yaml;

/// Unix seconds.
fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}
