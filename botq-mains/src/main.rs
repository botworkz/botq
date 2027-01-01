//! `botq-mains CONFIG`: checks the repositories regularly and builds what is due.
//! `botq-mains CONFIG again REPOSITORY IMAGE COMMIT`: has the running program build a failed image again.
//!
//! Its only local state is the clones of the repositories, which can be fetched again. It can be stopped at any time:
//! after a restart it finds its jobs in botq and continues.
#![forbid(unsafe_code)]

use std::{
    collections::BTreeMap,
    env, fs,
    panic::{catch_unwind, AssertUnwindSafe},
    path::{Path, PathBuf},
    process::ExitCode,
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use botq_client::{
    api::{Address, Api},
    commit,
};
use botq_mains::{
    form, git::Git, look::Look, real::Real, rounds::Rounds, shop::Shop, store::Store, Image,
};
use serde::Deserialize;

/// The timeout for one answer from botq.
const PATIENCE: Duration = Duration::from_secs(60);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    /// The directory for the clones.
    home: PathBuf,
    /// The address of botq, in the same form as for the `botq` command: 127.0.0.1:PORT, or the path of a socket.
    botq: String,
    store: StoreAt,
    /// The git URL of each repository. Every repository that can refer to an image must be listed: images that none of
    /// them refers to are deleted after some time.
    repositories: BTreeMap<String, String>,
    /// Optional: the socket for downloading images (see `look`).
    door: Option<PathBuf>,
    #[serde(default = "minute")]
    every_seconds: u64,
}

fn minute() -> u64 {
    60
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StoreAt {
    address: String,
    region: String,
    bucket: String,
    /// A file that contains `ID SECRET`.
    key: PathBuf,
}

fn config(at: &Path) -> Result<Config, String> {
    let text = fs::read_to_string(at).map_err(|e| format!("{}: {e}", at.display()))?;
    let c: Config = serde_saphyr::from_str(&text).map_err(|e| format!("{}: {e}", at.display()))?;
    if c.repositories.is_empty() {
        return Err("no repositories".into());
    }
    if let Some(name) = c.repositories.keys().find(|r| !form::is_name(r)) {
        return Err(format!("invalid name of a repository: {name:?}"));
    }
    if c.every_seconds == 0 {
        return Err("every_seconds is 0".into());
    }
    Ok(c)
}

fn now() -> u64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.map_or(0, |s| s.as_secs())
}

/// Checks one repository in an endless loop. An error is only logged when it changes, not every minute.
fn look(rounds: &Rounds, repo: &str, config: &Config) {
    let (mut before, mut said, mut cleared) = (None, Vec::new(), None);
    loop {
        let turn = || rounds.turn(repo, &config.repositories, &mut cleared);
        let (did, wrong) = catch_unwind(AssertUnwindSafe(turn))
            .unwrap_or_else(|_| (Vec::new(), Some("it panicked".into())));
        // The message is the same each time while a job has to wait.
        let new = did.iter().filter(|l| !said.contains(*l));
        new.for_each(|l| println!("{l}"));
        said = did;
        if wrong != before {
            println!("{repo}: {}", wrong.as_deref().unwrap_or("recovered"));
            before = wrong;
        }
        thread::sleep(Duration::from_secs(config.every_seconds));
    }
}

fn store(s: &StoreAt) -> Result<Store, String> {
    let key = fs::read_to_string(&s.key).map_err(|e| format!("the store's key: {e}"))?;
    Store::new(&s.address, &s.region, &s.bucket, &key)
}

fn again(at: &Path, repo: &str, name: &str, commit: &str) -> Result<(), String> {
    let store = store(&config(at)?.store)?;
    let i = Image {
        repo: repo.into(),
        name: name.into(),
        commit: commit.into(),
    };
    Shop(&store).again(&i).map_err(|e| e.to_string())
}

fn run(at: &Path) -> Result<(), String> {
    let config = config(at)?;
    let store = store(&config.store)?;
    let git = Git::new(&config.home).map_err(|e| format!("{}: {e}", config.home.display()))?;
    let botq = Real {
        api: Api {
            address: config.botq.parse()?,
            patience: PATIENCE,
        },
        issue: None,
    };
    let rounds = Rounds {
        git: &git,
        shop: Shop(&store),
        botq: &botq,
        now,
    };
    let look_at = Look {
        git: &git,
        shop: &rounds.shop,
        repos: config.repositories.keys().map(String::as_str).collect(),
    };
    thread::scope(|s| {
        if let Some(at) = &config.door {
            let look_at = &look_at;
            s.spawn(move || {
                // Exit, as otherwise the program would look healthy although nobody could download anything.
                let why = match catch_unwind(AssertUnwindSafe(|| look_at.serve(at))) {
                    Ok(Ok(())) => "it ended unexpectedly".to_string(),
                    Ok(Err(e)) => e.to_string(),
                    Err(_) => "it panicked".to_string(),
                };
                eprintln!("botq-mains: {}: {why}", at.display());
                std::process::exit(1);
            });
        }
        for repo in config.repositories.keys() {
            let (rounds, config) = (&rounds, &config);
            s.spawn(move || look(rounds, repo, config));
        }
    });
    Ok(())
}

/// Git runs this in place of ssh when a commit is pushed to botq (see `commit` in botq-client).
fn door(host: &str, words: &str) -> Result<(), String> {
    let at = env::var("BOTQ").map_err(|_| "$BOTQ isn't set")?;
    let at: Address = at.parse()?;
    commit::door(&at, host, words).map_err(|e| e.to_string())
}

const USAGE: &str = "usage: botq-mains CONFIG [again REPOSITORY IMAGE COMMIT]";

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let ended = match args[..] {
        ["--help"] => {
            println!("{USAGE}");
            Ok(())
        }
        ["door", host, words] => door(host, words),
        [at] => run(Path::new(at)),
        [at, "again", repo, name, commit] => again(Path::new(at), repo, name, commit),
        _ => Err(USAGE.into()),
    };
    match ended {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("botq-mains: {e}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(text: &str) -> Result<Config, String> {
        let dir = tempfile::tempdir().unwrap();
        let at = dir.path().join("config.yaml");
        fs::write(&at, text).unwrap();
        config(&at)
    }

    const GOOD: &str = "
home: /var/lib/botq-mains
botq: /run/botq/door
store: {address: 'http://store:3900', region: garage, bucket: mains, key: /run/key}
repositories: {pears: 'http://forge/pears.git'}
";

    #[test]
    fn parses_settings() {
        let c = read(GOOD).unwrap();
        assert_eq!(c.every_seconds, 60);
        assert_eq!(c.repositories["pears"], "http://forge/pears.git");
        for (from, to) in [
            ("{pears: 'http://forge/pears.git'}", "{}"),
            ("{pears:", "{../pears:"),
            ("home:", "hom:"),
            ("bucket: mains, ", ""),
        ] {
            let bad = GOOD.replace(from, to);
            assert_ne!(bad, GOOD);
            assert!(read(&bad).is_err(), "{to}");
        }
        assert!(read(&format!("{GOOD}every_seconds: 0\n")).is_err());
    }
}
