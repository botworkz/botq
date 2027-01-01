//! Builds, tests and publishes the images that a repository's main branch needs. It is a client of botq, and botq knows
//! nothing about it.
//!
//! `form` parses a repository's description of its images, `git` fetches the main branches, and `due` decides which
//! images to build. `rounds` builds them, `secrets` checks a container for credentials, and `shop` handles what is
//! published and what is deleted, in the bucket of `store`. `look` lets others download the images.
#![forbid(unsafe_code)]

pub mod disk;
pub mod due;
pub mod form;
pub mod git;
pub mod look;
pub mod place;
pub mod real;
pub mod rounds;
pub mod secrets;
pub mod shop;
pub mod store;

use std::fmt;

/// One image of a repository, at a commit of its main branch.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Image {
    pub repo: String,
    pub name: String,
    pub commit: String,
}

impl fmt::Display for Image {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {} {}", self.repo, self.name, self.commit)
    }
}
