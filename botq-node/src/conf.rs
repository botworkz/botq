//! `node.conf`: what the machine joins, a KEY=VALUE a line. Nothing here touches the machine.

use std::{fmt, net::Ipv4Addr, str::FromStr};

use anyhow::{bail, ensure, Context, Result};
use ipnet::Ipv4Net;

/// An address and a port of it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Server {
    pub address: Ipv4Addr,
    pub port: u16,
}

impl FromStr for Server {
    type Err = ();
    fn from_str(s: &str) -> Result<Self, ()> {
        let (address, port) = s.split_once(':').ok_or(())?;
        let address = address.parse().map_err(|_| ())?;
        // A number alone: Rust takes a + too.
        let digits = !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit());
        match port.parse() {
            Ok(port) if digits && port > 0 => Ok(Server { address, port }),
            _ => Err(()),
        }
    }
}

impl fmt::Display for Server {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}:{}", self.address, self.port)
    }
}

/// What the fence needs is checked as it is read. What only a join needs is asked for by the join, as a
/// machine that has joined does without it.
#[derive(Debug, PartialEq)]
pub struct Conf {
    pub api: Server,
    /// The jobs' own range.
    pub jobs: Ipv4Net,
    /// The ranges of the cluster's pods and services.
    pub cluster: Vec<Ipv4Net>,
    /// What else no job is to reach. These two may be written by any address in the range.
    pub shut: Vec<Ipv4Net>,
    /// Single ports at addresses that are shut otherwise.
    pub open: Vec<Server>,
    /// Its jobs can have /dev/kvm.
    pub kvm: bool,
    name: String,
    ca_cert_hash: String,
    /// The node's address, or nothing: then it is the one it reaches the API server from.
    pub address: String,
}

fn range(s: &str) -> Option<Ipv4Net> {
    s.parse().ok()
}

/// A range, or one address.
fn shut(s: &str) -> Option<Ipv4Net> {
    range(s).or_else(|| s.parse().ok().map(|a: Ipv4Addr| a.into()))
}

fn each<T>(key: &str, value: &str, of: impl Fn(&str) -> Option<T>) -> Result<Vec<T>> {
    let read = |w| of(w).with_context(|| format!("node.conf: '{w}' in {key} isn't of its form"));
    value.split_whitespace().map(read).collect()
}

fn one<T>(key: &str, value: Option<T>) -> Result<T> {
    value.with_context(|| format!("node.conf: {key} is missing, or isn't of its form"))
}

impl Conf {
    pub fn read(text: &str) -> Result<Conf> {
        let [mut name, mut api, mut hash, mut jobs, mut cluster, mut closed, mut open, mut address, mut has] =
            [""; 9];
        for line in text
            .lines()
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
        {
            let (key, value) = match line.split_once('=') {
                Some((key, value)) => (key, Some(value)),
                None => (line, None),
            };
            let to = match key {
                "name" => &mut name,
                "api" => &mut api,
                "ca-cert-hash" => &mut hash,
                "jobs" => &mut jobs,
                "cluster" => &mut cluster,
                "shut" => &mut closed,
                "open" => &mut open,
                "address" => &mut address,
                "has" => &mut has,
                _ => bail!("node.conf has a line that isn't one of its keys: {key}"),
            };
            *to = value.with_context(|| format!("node.conf: {key} has no value"))?;
        }
        let api: Server = one("api", api.parse().ok())?;
        // The walls hold a job's address against the list's range, which is written by its first one.
        let jobs = one("jobs", range(jobs).filter(|r| r.addr() == r.network()))?;
        let cluster = each("cluster", cluster, range)?;
        ensure!(
            !cluster.is_empty(),
            "node.conf: cluster is missing: the ranges of the cluster's pods and services"
        );
        // Only the operator knows it. That there is nothing has to be said.
        let shut = match closed.trim() {
            "" => bail!("node.conf: shut is missing: the cluster's other machines, and this one's own public address, or none"),
            "none" => vec![],
            all => each("shut", all, shut)?,
        };
        let open: Vec<Server> = each("open", open, |w| w.parse().ok())?;
        ensure!(
            open.iter().all(|o| o.address != api.address),
            "node.conf: open has the API server, which no job is to reach"
        );
        // What this tool can give a job here. A word that is only a label's isn't this file's.
        let has = each("has", has, |w| (w == "kvm").then_some(()))?;
        Ok(Conf {
            api,
            jobs,
            cluster,
            shut,
            open,
            kvm: !has.is_empty(),
            name: name.into(),
            ca_cert_hash: hash.into(),
            address: address.into(),
        })
    }

    pub fn name(&self) -> Result<&str> {
        one("name", Some(&*self.name).filter(|n| is_name(n)))
    }

    pub fn ca_cert_hash(&self) -> Result<&str> {
        let hex =
            |h: &str| h.len() == 64 && h.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
        let whole = Some(&*self.ca_cert_hash);
        let is = |h: &&str| h.strip_prefix("sha256:").is_some_and(hex);
        one("ca-cert-hash", whole.filter(is))
    }
}

/// A node's name, as Kubernetes has them, without a dot.
pub fn is_name(s: &str) -> bool {
    let inner = |b: u8| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'-');
    (1..=63).contains(&s.len()) && s.bytes().all(inner) && !s.starts_with('-') && !s.ends_with('-')
}

#[cfg(test)]
pub mod tests {
    use super::*;

    pub const RIGHT: &str = "# a comment\n\nname=build-000\napi=192.0.2.1:6443\n\
        ca-cert-hash=sha256:0000000000000000000000000000000000000000000000000000000000000000\n\
        jobs=198.51.100.0/24\ncluster=10.244.0.0/16 10.96.0.0/12\nshut=192.0.2.3\nopen=10.99.0.2:8080\n";

    /// The right one with a line for KEY in place of its own.
    fn with(key: &str, line: &str) -> String {
        let own = format!("{key}=");
        let others = RIGHT.lines().filter(|l| !l.starts_with(&own));
        others.chain([line]).map(|l| format!("{l}\n")).collect()
    }

    fn refused(key: &str, line: &str) -> String {
        Conf::read(&with(key, line)).unwrap_err().to_string()
    }

    #[test]
    fn a_right_one() {
        let c = Conf::read(RIGHT).unwrap();
        assert_eq!(c.api.to_string(), "192.0.2.1:6443");
        assert_eq!(c.jobs.to_string(), "198.51.100.0/24");
        assert_eq!(c.cluster.len(), 2);
        assert_eq!(c.shut, ["192.0.2.3/32".parse().unwrap()]);
        assert_eq!(c.open[0].to_string(), "10.99.0.2:8080");
        assert_eq!(c.name().unwrap(), "build-000");
        assert!(c.ca_cert_hash().is_ok());
        assert_eq!(c.address, "");
        assert!(!c.kvm && Conf::read(&with("has", "has=kvm")).unwrap().kvm);
        assert!(refused("has", "has=kvm big").contains("'big' in has"));
        // The last line needs no end, and the last of a key counts.
        let c = Conf::read(&format!("{RIGHT}address=192.0.2.8\naddress=192.0.2.9")).unwrap();
        assert_eq!(c.address, "192.0.2.9");
        assert!(Conf::read(&with("open", "")).unwrap().open.is_empty());
        assert!(Conf::read(&with("shut", "shut=none"))
            .unwrap()
            .shut
            .is_empty());
    }

    #[test]
    fn what_is_missing_is_named() {
        for key in ["api", "jobs", "cluster", "shut"] {
            let start = format!("node.conf: {key} is missing");
            for line in ["".into(), format!("{key}="), format!("{key}= ")] {
                assert!(refused(key, &line).starts_with(&start), "{key}: '{line}'");
            }
            assert_eq!(refused(key, key), format!("node.conf: {key} has no value"));
        }
        // These two only by a join.
        let c = Conf::read(&with("name", "")).unwrap();
        let why = c.name().unwrap_err().to_string();
        assert!(why.starts_with("node.conf: name is missing"));
        let c = Conf::read(&with("ca-cert-hash", "")).unwrap();
        let why = c.ca_cert_hash().unwrap_err().to_string();
        assert!(why.starts_with("node.conf: ca-cert-hash is missing"));
    }

    #[test]
    fn what_is_of_another_form() {
        for (key, line) in [
            ("api", "api=192.0.2.1"),
            ("api", "api=192.0.2.1:0"),
            ("api", "api=192.0.2.1:+80"),
            ("api", "api=192.0.2.1:65536"),
            ("api", "api=api.example:6443"),
            ("api", "api= 192.0.2.1:6443"),
            ("jobs", "jobs=198.51.100.0"),
            ("jobs", "jobs=198.51.100.0/33"),
            ("jobs", "jobs=198.51.100.7/24"),
            ("cluster", "cluster=10.244.0.0/16 10.96.0.0"),
            ("shut", "shut=10.0.0.0/8;x"),
            ("shut", "shut=999.0.0.1"),
            ("shut", "shut=none 192.0.2.3"),
            ("shut", "shut=2001:db8::1"),
            ("open", "open=10.99.0.2"),
            ("open", "open=10.99.0.0/24:80"),
        ] {
            assert!(refused(key, line).contains("isn't of its form"), "{line}");
        }
        assert!(
            refused("open", "open=10.99.0.2:80 192.0.2.1:80").contains("which no job is to reach")
        );
        for line in ["shutt=192.0.2.3", "shutt", " shut=192.0.2.3"] {
            assert!(
                refused("", line).contains("isn't one of its keys"),
                "{line}"
            );
        }
    }

    /// As iptables takes it, and as nobody would think that it isn't shut.
    #[test]
    fn a_shut_range_may_be_written_by_any_address_in_it() {
        let c = Conf::read(&with("shut", "shut=192.0.2.9/29")).unwrap();
        assert!(c.shut[0].contains(&Ipv4Addr::new(192, 0, 2, 14)));
        assert!(Conf::read(&with("cluster", "cluster=10.244.1.1/16")).is_ok());
    }

    #[test]
    fn names() {
        let long = "a".repeat(63);
        for n in ["a", "build-000", "0", &long] {
            assert!(is_name(n), "{n}");
        }
        for n in [
            "",
            "-a",
            "a-",
            "A",
            "a.b",
            "a_b",
            "a\"",
            "a\nb",
            &format!("{long}a"),
        ] {
            assert!(!is_name(n), "{n}");
        }
        for h in [
            "sha256:",
            "sha256:00",
            "md5:0",
            &format!("sha256:{}", "G".repeat(64)),
        ] {
            let c = Conf::read(&with("ca-cert-hash", &format!("ca-cert-hash={h}"))).unwrap();
            assert!(c.ca_cert_hash().is_err(), "{h}");
        }
    }
}
