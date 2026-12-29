//! A client library for botq: `api` sends requests, `commit` pushes commits, and `show` formats results as short text.
//! The `botq` command is built on it, and other programs can use it too.
#![forbid(unsafe_code)]

pub mod api;
pub mod commit;
pub mod show;
