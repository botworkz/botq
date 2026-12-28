//! What botq's parts agree on. So far that is what an operator, a repository and a call can say: FORMS.md has it in
//! words.
#![forbid(unsafe_code)]

pub mod ask;
pub mod environment;
pub mod job;
pub mod pod;
pub mod protocol;

/// A job's number.
pub type JobId = u64;
