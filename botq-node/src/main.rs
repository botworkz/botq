//! A machine as a node that runs jobs.
#![forbid(unsafe_code)]

mod conf;
mod fence;
mod join;
mod machine;

use std::process::ExitCode;

use anyhow::Result;
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    #[command(subcommand)]
    command: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// On the machine: the fence, then the join if there was none yet, then the kubelet
    Up,
    /// On the machine: the fence alone
    Fence,
}

fn run(command: Cmd) -> Result<()> {
    match command {
        Cmd::Up => machine::up(),
        Cmd::Fence => machine::fence(),
    }
}

/// It ends by returning, so that a file with a token in it goes first.
fn main() -> ExitCode {
    match run(Cli::parse().command) {
        Ok(()) => ExitCode::SUCCESS,
        Err(why) => {
            eprintln!("botq-node: {why:#}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn the_commands() {
        Cli::command().debug_assert();
        let is = |args: &str| Cli::try_parse_from(args.split(' ')).is_ok();
        assert!(is("n up") && is("n fence") && !is("n") && !is("n up now"));
    }
}
