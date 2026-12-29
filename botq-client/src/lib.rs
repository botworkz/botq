//! What a client of botq needs: `api` asks, `commit` pushes the files that a job has, and `show` says in few lines what
//! came of it. `botq` is one, and another program can be one by this library.
#![forbid(unsafe_code)]

pub mod api;
pub mod commit;
pub mod show;
