#![forbid(unsafe_code)]
//! `botq-ended COMMAND [ARGUMENT…]`: runs a command for each finished job, with the job as one line of JSON on its
//! stdin.
//! README.md describes what the command can rely on.

mod told;

use std::{process::ExitCode, sync::Arc, time::Duration};

use botq_client::api::{Address, Api};
use botq_contract::door::{Answer, Ask};
use tokio::{
    signal::unix::{signal, SignalKind},
    task::spawn_blocking,
    time::{sleep, Instant},
};

use told::{give, Told};

/// The interval between two requests for the list of jobs.
const EVERY: Duration = Duration::from_secs(5);
/// The timeout for an answer from botq.
const PATIENCE: Duration = Duration::from_secs(15);

const HELP: &str = "botq-ended COMMAND [ARGUMENT…]: gives each job that ended to COMMAND, as a line of JSON on its stdin

  BOTQ: the socket that leads to botq, or a port of this machine's, as one of its lookers";

/// There is no default: where botq is depends on the installation.
fn address(botq: Option<String>) -> Result<Address, String> {
    let at = botq.ok_or("BOTQ must be set to the address of botq")?;
    at.parse().map_err(|e| format!("BOTQ: {e}"))
}

async fn run(command: Vec<String>) -> Result<std::convert::Infallible, String> {
    let api = Arc::new(Api {
        address: address(std::env::var("BOTQ").ok())?,
        patience: PATIENCE,
    });
    let mut told = Told::default();
    let mut lost = false;
    loop {
        let asks = api.clone();
        let answer = spawn_blocking(move || asks.ask(Ask::List)).await;
        match answer.map_err(|e| e.to_string())? {
            Ok(Answer::Jobs { jobs, .. }) => {
                if lost {
                    eprintln!("botq-ended: botq is there again");
                }
                lost = false;
                for job in told.due(jobs, Instant::now()) {
                    let id = job.id;
                    let went = give(&command, &job).await;
                    if let Err(why) = &went {
                        eprintln!("botq-ended: job {id}: {why}");
                    }
                    told.went(id, went.is_ok(), Instant::now());
                }
            }
            // Only log the first failure, not every one.
            other => {
                if !lost {
                    let why = other.map_or_else(|e| e.to_string(), |_| "no list of jobs".into());
                    eprintln!("botq-ended: {why}");
                }
                lost = true;
            }
        }
        sleep(EVERY).await;
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let command: Vec<String> = std::env::args().skip(1).collect();
    match command.first().map(String::as_str) {
        None => {
            eprintln!("{HELP}");
            return ExitCode::from(2);
        }
        Some("--help") => {
            println!("{HELP}");
            return ExitCode::SUCCESS;
        }
        _ => {}
    }
    // As process 1, it only receives signals that it handles.
    let mut told = match signal(SignalKind::terminate()) {
        Ok(told) => told,
        Err(e) => {
            eprintln!("botq-ended: {e}");
            return ExitCode::FAILURE;
        }
    };
    let why = tokio::select! {
        ended = run(command) => { let Err(why) = ended; why }
        _ = told.recv() => "told to end".into(),
    };
    eprintln!("botq-ended: {why}");
    ExitCode::FAILURE
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn address_is_required() {
        assert!(address(None).is_err_and(|e| e.contains("must be set")));
        let at = address(Some("/run/botq.sock".into()));
        assert!(matches!(at, Ok(Address::Socket(_))));
        let at = address(Some("127.0.0.1:7443".into()));
        assert!(!matches!(at, Ok(Address::Socket(_)) | Err(_)));
        assert!(address(Some(String::new())).is_err());
    }
}
