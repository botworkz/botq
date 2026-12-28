//! The walls round the build nodes' logins: the policies of `walls.yaml.in` with a list's nodes in them.
//!
//! The list has a line for each node: its name, its address and the range of its jobs, as in its
//! node.conf, and then the namespaces whose jobs it takes, if those aren't `botq-jobs` alone.

use std::{collections::BTreeSet, fmt::Display, net::Ipv4Addr};

use anyhow::{bail, ensure, Context, Result};
use botq_contract::pod::NAMESPACE;
use ipnet::Ipv4Net;

use crate::conf::is_name;

const POLICIES: &str = include_str!("walls.yaml.in");

#[derive(Debug, PartialEq)]
pub struct Node {
    name: String,
    address: Ipv4Addr,
    jobs: Ipv4Net,
    namespaces: Vec<String>,
}

/// The start of every build node's name, and of no other's: it is all that the walls know a login by.
pub fn prefix(s: &str) -> Result<String, String> {
    if s.ends_with('-') && is_name(&format!("{s}0")) {
        Ok(s.into())
    } else {
        Err("it isn't the start of a node's name that ends with -".into())
    }
}

/// The policies compare these as text with what a node says, so there is one way to write each.
fn exact<T: std::str::FromStr + Display>(s: &str) -> Option<T> {
    s.parse().ok().filter(|v: &T| v.to_string() == s)
}

pub fn list(text: &str, prefix: &str) -> Result<Vec<Node>> {
    let mut nodes: Vec<Node> = vec![];
    for line in text.lines() {
        let words: Vec<&str> = line.split_whitespace().collect();
        let (name, address, jobs, takes) = match words[..] {
            [] => continue,
            [first, ..] if first.starts_with('#') => continue,
            [name, address, jobs, ref takes @ ..] => (name, address, jobs, takes),
            _ => bail!("not NAME ADDRESS JOBS [NAMESPACE...]: {line}"),
        };
        let rest = name.strip_prefix(prefix).filter(|r| !r.starts_with('-'));
        ensure!(
            rest.is_some_and(|r| !r.is_empty()) && is_name(name),
            "not a node's name that starts with {prefix}: {name}"
        );
        let address: Ipv4Addr =
            exact(address).with_context(|| format!("not an IPv4 address: {address}"))?;
        let jobs = exact(jobs)
            .filter(|r: &Ipv4Net| r.addr() == r.network())
            .with_context(|| format!("not a range, by its first address: {jobs}"))?;
        for n in &nodes {
            ensure!(n.name != name, "{name} is there twice");
            ensure!(n.address != address, "{address} is there twice");
            ensure!(n.jobs != jobs, "{jobs} is there twice");
            // Of two that overlap one is in the other.
            ensure!(
                !n.jobs.contains(&jobs) && !jobs.contains(&n.jobs),
                "{} and {jobs} overlap",
                n.jobs
            );
        }
        for (i, n) in takes.iter().enumerate() {
            // The API's own is `botq`, and no job's.
            ensure!(
                n.starts_with("botq-") && is_name(n),
                "not a namespace of botq's jobs: {n}"
            );
            ensure!(!takes[..i].contains(n), "{name} has {n} twice");
        }
        let takes = if takes.is_empty() {
            &[NAMESPACE]
        } else {
            takes
        };
        nodes.push(Node {
            name: name.into(),
            address,
            jobs,
            namespaces: takes.iter().map(|n| n.to_string()).collect(),
        });
    }
    for n in &nodes {
        if let Some(r) = nodes.iter().find(|r| r.jobs.contains(&n.address)) {
            bail!("{} is a node, and in the range {}", n.address, r.jobs);
        }
    }
    Ok(nodes)
}

/// The start of NAME's entry in the policies.
fn entry(name: &str) -> String {
    format!("'{name}': [")
}

/// The namespaces that EXPRESSION, the variable `takes` of a policy in the cluster, has for NAME.
pub fn taken(expression: &str, name: &str) -> Option<Vec<String>> {
    let (_, rest) = expression.split_once(&entry(name))?;
    let (all, _) = rest.split_once(']')?;
    let all = all.split(", ").map(|n| n.trim_matches('\'').to_string());
    Some(all.collect())
}

pub fn policies(nodes: &[Node], prefix: &str) -> String {
    // One of no name, so that the map in the policies has its types without a node as well.
    let mut map = "'': ['', '']".to_string();
    let mut takes = "'': ['']".to_string();
    let mut all = BTreeSet::from([NAMESPACE]);
    let mut users = vec![];
    for Node {
        name,
        address,
        jobs,
        namespaces,
    } in nodes
    {
        map += &format!(", {}'{address}', '{jobs}']", entry(name));
        takes += &format!(", {}'{}']", entry(name), namespaces.join("', '"));
        all.extend(namespaces.iter().map(String::as_str));
        users.push(format!(
            "{{kind: User, user: {{name: 'system:node:{name}'}}}}"
        ));
    }
    // Their share of the API server names each of them.
    let text = match POLICIES.split_once("\n---\n# The share") {
        Some((walls, _)) if nodes.is_empty() => format!("{walls}\n"),
        _ => POLICIES.into(),
    };
    text.replace("@PREFIX@", prefix)
        .replace("@NODES@", &map)
        .replace("@TAKES@", &takes)
        .replace("@NAMESPACES@", &Vec::from_iter(all).join(", "))
        .replace("@USERS@", &users.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;
    use botq_contract::pod::Names;

    const TWO: &str = "# the list\n\n  build-000 192.0.2.10 198.51.100.0/24\n\
        build-001\t192.0.2.11 198.51.101.0/24";

    fn refused(text: &str) -> String {
        list(text, "build-").unwrap_err().to_string()
    }

    #[test]
    fn a_list() {
        let nodes = list(TWO, "build-").unwrap();
        assert_eq!(nodes.len(), 2);
        assert_eq!(nodes[1].name, "build-001");
        assert_eq!(list("", "build-").unwrap(), []);
    }

    #[test]
    fn what_is_no_list() {
        for (line, why) in [
            (
                "worker-000 192.0.2.10 198.51.100.0/24",
                "not a node's name that starts with build-: worker-000",
            ),
            (
                "build- 192.0.2.10 198.51.100.0/24",
                "not a node's name that",
            ),
            (
                "build--a 192.0.2.10 198.51.100.0/24",
                "not a node's name that",
            ),
            (
                "build-a' 192.0.2.10 198.51.100.0/24",
                "not a node's name that",
            ),
            ("build-a", "not NAME ADDRESS JOBS [NAMESPACE...]: build-a"),
            (
                "build-a 192.0.2.10 198.51.100.0/24 kube-system",
                "not a namespace of botq's jobs: kube-system",
            ),
            ("build-a 192.0.2.10 198.51.100.0/24 botq", "not a namespace"),
            (
                "build-a 192.0.2.10 198.51.100.0/24 botq-a']",
                "not a namespace",
            ),
            (
                "build-a 192.0.2.10 198.51.100.0/24 botq-a botq-a",
                "build-a has botq-a twice",
            ),
            (
                "build-a 999.0.0.1 198.51.100.0/24",
                "not an IPv4 address: 999.0.0.1",
            ),
            ("build-a 192.0.2.010 198.51.100.0/24", "not an IPv4 address"),
            ("build-a ::1 198.51.100.0/24", "not an IPv4 address"),
            (
                "build-a 192.0.2.10 198.51.100.7/24",
                "not a range, by its first address: 198.51.100.7/24",
            ),
            ("build-a 192.0.2.10 198.51.100.0/024", "not a range"),
            ("build-a 192.0.2.10 198.51.100.0", "not a range"),
            (
                "build-a 198.51.100.9 198.51.100.0/24",
                "198.51.100.9 is a node, and in the range 198.51.100.0/24",
            ),
        ] {
            assert!(refused(line).starts_with(why), "{line}: {}", refused(line));
        }
    }

    #[test]
    fn two_that_dont_go_together() {
        let with = |line| refused(&format!("build-a 192.0.2.10 198.18.4.0/23\n{line}\n"));
        assert_eq!(
            with("build-a 192.0.2.11 198.51.100.0/24"),
            "build-a is there twice"
        );
        assert_eq!(
            with("build-b 192.0.2.10 198.51.100.0/24"),
            "192.0.2.10 is there twice"
        );
        assert_eq!(
            with("build-b 192.0.2.11 198.18.4.0/23"),
            "198.18.4.0/23 is there twice"
        );
        assert_eq!(
            with("build-b 192.0.2.11 198.18.5.0/24"),
            "198.18.4.0/23 and 198.18.5.0/24 overlap"
        );
        assert_eq!(
            with("build-b 192.0.2.11 198.18.0.0/16"),
            "198.18.4.0/23 and 198.18.0.0/16 overlap"
        );
        // A node in another's range, whichever is first.
        assert!(with("build-b 198.18.4.9 198.51.100.0/24").contains("in the range 198.18.4.0/23"));
        assert!(with("build-b 192.0.2.11 192.0.2.0/28").contains("in the range 192.0.2.0/28"));
    }

    #[test]
    fn prefixes() {
        for p in ["build-", "b-", "a-b-"] {
            assert!(prefix(p).is_ok(), "{p}");
        }
        for p in ["", "-", "build", "Build-", "b'-", "-b-"] {
            assert!(prefix(p).is_err(), "{p}");
        }
    }

    #[test]
    fn the_policies() {
        let text = policies(&list(TWO, "build-").unwrap(), "build-");
        let map = "{'': ['', ''], 'build-000': ['192.0.2.10', '198.51.100.0/24'], 'build-001': ['192.0.2.11', '198.51.101.0/24']}";
        assert_eq!(text.matches(map).count(), 2);
        assert_eq!(text.matches("startsWith('build-')").count(), 2);
        assert_eq!(text.matches("startsWith('system:node:build-')").count(), 1);
        assert!(text.contains("subjects: [{kind: User, user: {name: 'system:node:build-000'}}, {kind: User, user: {name: 'system:node:build-001'}}]"));
        assert!(!text.contains('@'));
        assert!(policies(&[], "x-").contains("startsWith('x-')"));
    }

    #[test]
    fn each_node_has_its_namespaces() {
        let of = |text: &str| policies(&list(text, "build-").unwrap(), "build-");
        let text = of(&format!("{TWO} botq-image botq-jobs"));
        let map =
            "{'': [''], 'build-000': ['botq-jobs'], 'build-001': ['botq-image', 'botq-jobs']}";
        assert_eq!(text.matches(map).count(), 2);
        assert!(text.contains("values: [botq-image, botq-jobs]}"));
        assert_eq!(
            taken(map, "build-001").unwrap(),
            ["botq-image", "botq-jobs"]
        );
        assert_eq!(taken(map, "build-002"), None);
        // The usual one is held to the build nodes also where none takes it.
        let text = of("build-a 192.0.2.10 198.51.100.0/24 botq-image");
        assert!(text.contains("'build-a': ['botq-image']}"));
        assert!(text.contains("values: [botq-image, botq-jobs]}"));
        assert!(policies(&[], "build-").contains("values: [botq-jobs]}"));
    }

    #[test]
    fn without_a_node_there_is_no_share() {
        let text = policies(&[], "build-");
        assert!(text.contains("name: botq-nodes-write-their-own"));
        assert!(
            !text.contains("FlowSchema") && !text.contains("PriorityLevel") && !text.contains('@')
        );
        assert!(text.ends_with("validationActions: [Deny]\n"));
    }

    /// They are written out in the policies, and the jobs' pods have them from the contract.
    #[test]
    fn the_names_are_the_contracts() {
        let taint = format!("t.key == '{}'", Names::default().taint);
        assert!(POLICIES.contains(&taint));
    }
}
