//! What the tests of several parts need.

use std::path::PathBuf;

pub fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("botq-api-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).expect("a directory");
    d
}
