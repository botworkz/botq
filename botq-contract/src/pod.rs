//! A job's pod.

/// What a job asks for.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Size {
    pub cpu_milli: u64,
    pub memory: u64,
    pub disk: u64,
    pub timeout_secs: u64,
}
