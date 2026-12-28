//! The names in the store. All of a job's files are in the bucket RESULTS. The bucket's own rule removes
//! each of them some days after it was written, whatever else is there or isn't.

use crate::{ask::NAME_MOST, JobId, Record};

const PATH_MOST: usize = 900;

pub const RESULTS: &str = "botq-results";

/// The directory with all of a job's files.
pub fn job(id: JobId) -> String {
    format!("jobs/{id}/")
}

/// Written last: as far as the store knows, a job without it hasn't ended.
pub fn record(id: JobId) -> String {
    format!("jobs/{id}/record.json")
}

pub fn log(id: JobId) -> String {
    format!("jobs/{id}/log")
}

/// The highest number that was given, kept before that job is made: so none is given twice, whatever an API that starts
/// again can see of the jobs. It goes by its age like the rest.
pub const LAST: &str = "jobs/last";

/// The commit's files, from the queueing until the job has them. The name says whose they are: a number may have been
/// given to a job that the API then lost sight of, and that one must not find another's files.
pub fn tree(r: &Record) -> String {
    let commit = r.job.source.as_ref().map_or("none", |s| &s.commit);
    format!(
        "jobs/{}/tree/{}/{}/{commit}.tar",
        r.job.id, r.owner, r.request
    )
}

/// A file that the job made, by its path under `out/`, or None if that isn't one.
pub fn made(id: JobId, path: &str) -> Option<String> {
    is_made(path).then(|| format!("jobs/{id}/made/{path}"))
}

/// Whether a job may leave a file by this path: one that uses it gets it under `uses/NAME/`, and that has to be a path
/// too.
pub fn is_made(path: &str) -> bool {
    path.len() <= PATH_MOST - "uses/".len() - NAME_MOST - "/".len() && is_path(path)
}

/// A relative path in one line, each of its names a name.
pub fn is_path(path: &str) -> bool {
    path.len() <= PATH_MOST
        && !path.chars().any(char::is_control)
        && path.split('/').all(|n| !matches!(n, "" | "." | ".."))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_stays_under_its_job() {
        assert_eq!(
            made(12, "disk/disk.qcow2").as_deref(),
            Some("jobs/12/made/disk/disk.qcow2")
        );
        for path in ["", "/etc", "a//b", "../13/log", "a/..", "a\nb", "a/"] {
            assert_eq!(made(12, path), None, "{path:?}");
        }
        // The longest that can be made can also be used.
        let uses = format!("uses/{}/", "n".repeat(NAME_MOST));
        let long = "a".repeat(PATH_MOST - uses.len());
        assert!(is_made(&long) && is_path(&format!("{uses}{long}")));
        assert!(!is_made(&format!("{long}a")));
    }
}
