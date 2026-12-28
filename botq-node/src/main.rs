//! A machine as a node that runs jobs, and the cluster's side of it.
#![forbid(unsafe_code)]

mod apart;
mod cluster;
mod conf;
mod fence;
mod join;
mod machine;
mod walls;

use std::{fs, path::PathBuf, process::ExitCode};

use anyhow::{Context, Result};
use clap::{Args, Parser, Subcommand};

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
    /// The walls round the build nodes' logins, for `kubectl apply -f -`
    Walls {
        /// A line for each node: its name, its address and the range of its jobs, as in its node.conf, and the
        /// namespaces whose jobs it takes, if not botq-jobs alone
        list: PathBuf,
        #[command(flatten)]
        prefix: Prefix,
    },
    /// What runs on every node leaves the build nodes out: kube-proxy, Cilium, and the DaemonSets named
    Apart {
        /// Only say which don't
        #[arg(long, conflicts_with = "daemonsets")]
        check: bool,
        #[arg(value_name = "NAMESPACE/NAME")]
        daemonsets: Vec<String>,
    },
    /// The labels that bring jobs, once the node has joined and no join token is left
    Label {
        name: String,
        /// All that it has of what environments ask for in `needs`, such as kvm. Others that it had go
        #[arg(value_parser = apart::word)]
        words: Vec<String>,
        #[command(flatten)]
        prefix: Prefix,
    },
}

#[derive(Args)]
struct Prefix {
    /// The start of every build node's name, and of no other node's
    #[arg(long, default_value = "build-", value_parser = walls::prefix)]
    prefix: String,
}

fn run(command: Cmd) -> Result<()> {
    match command {
        Cmd::Up => machine::up(),
        Cmd::Fence => machine::fence(),
        Cmd::Walls { list, prefix } => {
            let at = || list.display().to_string();
            let text = fs::read_to_string(&list).with_context(at)?;
            let nodes = walls::list(&text, &prefix.prefix).with_context(at)?;
            print!("{}", walls::policies(&nodes, &prefix.prefix));
            Ok(())
        }
        Cmd::Apart { check, daemonsets } => ask(async {
            let client = cluster::client().await?;
            if check {
                cluster::check(&client).await
            } else {
                cluster::apart(&client, &daemonsets).await
            }
        }),
        Cmd::Label {
            name,
            words,
            prefix,
        } => ask(async {
            let client = cluster::client().await?;
            cluster::label(&client, &prefix.prefix, &name, &words).await
        }),
    }
}

fn ask(what: impl std::future::Future<Output = Result<()>>) -> Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(what)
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
        assert!(
            is("n up") && is("n fence") && is("n walls list") && is("n label build-000 kvm big")
        );
        assert!(is("n apart") && is("n apart --check") && is("n apart a/b c/d"));
        assert!(is("n walls list --prefix b-"));
        assert!(
            !is("n apart --check a/b")
                && !is("n label")
                && !is("n label build-000 role")
                && !is("n walls list --prefix b")
        );
    }
}
