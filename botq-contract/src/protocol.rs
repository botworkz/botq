//! What a client and the API say to each other.

use serde::{Deserialize, Serialize};

use crate::JobId;

/// Something built before, for a job to use.
#[derive(Serialize, Deserialize, Debug, PartialEq, Eq, Clone)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Use {
    /// All that a job of the caller's own made, which succeeded.
    Job(JobId),
}
