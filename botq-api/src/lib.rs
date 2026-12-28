//! botq's API: see ../botq-contract/CONTRACT.md.
//!
//! So far it is only where a job's log, its record and its files are kept: `results`, done by `s3`.
#![forbid(unsafe_code)]

pub mod results;
pub mod s3;
