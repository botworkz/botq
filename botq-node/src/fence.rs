//! What stands between a job and everything else, as text. `machine` puts it up.

use std::{fmt::Write, net::Ipv4Addr};

use anyhow::{ensure, Context, Result};
use ipnet::Ipv4Net;
use serde_json::{json, Value};

use crate::conf::{Conf, Server};

/// The kubelet's unit on the machine asks for the rule of this bridge and FWD, in iptables' own words. If
/// one of them is called otherwise here, no kubelet starts there.
const BRIDGE: &str = "botq0";
const IN: &str = "BOTQ-IN";
const FWD: &str = "BOTQ-FWD";
const SIX: &str = "BOTQ";

const fn net(a: u8, b: u8, c: u8, d: u8, length: u8) -> Ipv4Net {
    Ipv4Net::new_assert(Ipv4Addr::new(a, b, c, d), length)
}

/// What no job reaches anywhere: this machine's surroundings. All private and link-local ranges, with
/// most hosters' metadata in them, and single addresses that a hoster uses outside of those.
const FIXED: [Ipv4Net; 11] = [
    net(0, 0, 0, 0, 8),
    net(10, 0, 0, 0, 8),
    net(100, 64, 0, 0, 10),
    net(127, 0, 0, 0, 8),
    net(169, 254, 0, 0, 16),
    net(172, 16, 0, 0, 12),
    net(192, 0, 0, 0, 24),
    net(192, 168, 0, 0, 16),
    net(198, 18, 0, 0, 15),
    net(224, 0, 0, 0, 3),
    net(168, 63, 129, 16, 32),
];

fn shut(c: &Conf) -> impl Iterator<Item = &Ipv4Net> {
    c.cluster.iter().chain(&c.shut).chain(&FIXED)
}

/// The jobs' bridge. Its ports are isolated: a job reaches the way out, and no other job.
pub fn bridge(c: &Conf) -> Value {
    json!({"cniVersion": "1.0.0", "name": "botq-jobs", "plugins": [{
        "type": "bridge", "bridge": BRIDGE, "isGateway": true, "ipMasq": true, "portIsolation": true,
        "ipam": {
            "type": "host-local",
            "ranges": [[{"subnet": c.jobs.to_string()}]],
            "routes": [{"dst": "0.0.0.0/0"}],
        },
    }]})
}

/// The machine's resolvers, by the text of its resolv.conf. One on the machine itself no job can reach.
pub fn resolvers(text: &str) -> Vec<Ipv4Addr> {
    let address = |line: &str| {
        let mut words = line
            .strip_prefix("nameserver")?
            .split(' ')
            .filter(|w| !w.is_empty());
        let address: Ipv4Addr = words.next()?.parse().ok()?;
        (line.as_bytes()[10] == b' ' && words.next().is_none()).then_some(address)
    };
    let all = text.lines().filter_map(address);
    all.filter(|a| !a.is_loopback()).collect()
}

/// For `iptables-restore --noflush`: a chain that is named here is emptied and filled in one step.
///
/// A job's packets leave with the machine's address, so whatever lets the machine through lets them through
/// too. First what is shut to all, then what is opened, by address and port, then the rest that is shut.
pub fn rules(c: &Conf, resolvers: &[Ipv4Addr]) -> String {
    let mut all = format!(
        "*filter\n:{IN} - [0:0]\n:{FWD} - [0:0]\n\
        -A {IN} -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT\n\
        -A {IN} -j REJECT\n\
        -A {FWD} -o {BRIDGE} -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT\n\
        -A {FWD} -o {BRIDGE} -j REJECT\n\
        -A {FWD} -d {} -j REJECT\n",
        c.api.address
    );
    // Writing to a string doesn't fail.
    for r in resolvers {
        for protocol in ["udp", "tcp"] {
            let _ = writeln!(all, "-A {FWD} -d {r} -p {protocol} --dport 53 -j ACCEPT");
        }
    }
    for Server { address, port } in &c.open {
        let _ = writeln!(all, "-A {FWD} -d {address} -p tcp --dport {port} -j ACCEPT");
    }
    for r in shut(c) {
        let _ = writeln!(all, "-A {FWD} -d {r} -j REJECT");
    }
    all + "COMMIT\n"
}

/// The same for `ip6tables-restore`: a job has no IPv6.
pub fn rules6() -> String {
    format!("*filter\n:{SIX} - [0:0]\n-A {SIX} -j REJECT\nCOMMIT\n")
}

/// What leads to those chains: the command, the chain, and the rule that is to be in it once.
pub fn jumps() -> [(&'static str, &'static str, [&'static str; 4]); 6] {
    [
        ("iptables", "INPUT", ["-i", BRIDGE, "-j", IN]),
        ("iptables", "FORWARD", ["-i", BRIDGE, "-j", FWD]),
        ("iptables", "FORWARD", ["-o", BRIDGE, "-j", FWD]),
        ("ip6tables", "INPUT", ["-i", BRIDGE, "-j", SIX]),
        ("ip6tables", "FORWARD", ["-i", BRIDGE, "-j", SIX]),
        ("ip6tables", "FORWARD", ["-o", BRIDGE, "-j", SIX]),
    ]
}

/// The API server's name or address, by its line of a kubelet.conf.
fn host(line: &str) -> Option<&str> {
    let url = line
        .trim_start_matches(' ')
        .strip_prefix("server: https://")?;
    let url = url.strip_suffix('/').unwrap_or(url);
    let host = match url.split_once(':') {
        Some((host, port)) if port.parse::<u16>().is_ok() => host,
        Some(_) => return None,
        None => url,
    };
    // It goes to a program as an argument.
    (!host.is_empty() && !host.starts_with('-') && !host.contains('/')).then_some(host)
}

/// All that a kubelet.conf names.
pub fn servers(kubelet_conf: &str) -> Result<Vec<&str>> {
    let lines = kubelet_conf.lines();
    let named: Vec<&str> = lines
        .filter(|l| l.trim_start().starts_with("server:"))
        .collect();
    let all: Vec<&str> = named.iter().filter_map(|l| host(l)).collect();
    // One that isn't understood isn't passed over.
    ensure!(
        !all.is_empty() && all.len() == named.len(),
        "kubelet.conf names no API server"
    );
    Ok(all)
}

/// The cluster may name its API server otherwise than node.conf does, with several machines behind the
/// name. No job is to reach any of them, and the fence can't go by a name. FOUND is what `getent ahostsv4`
/// says of HOST.
pub fn is_shut(c: &Conf, host: &str, found: &str) -> Result<()> {
    let mut any = false;
    for word in found.lines().filter_map(|l| l.split_whitespace().next()) {
        let a: Ipv4Addr = word.parse().with_context(|| {
            format!("the cluster's API server, {host}, has no IPv4 address: {word}")
        })?;
        ensure!(
            a == c.api.address || shut(c).any(|r| r.contains(&a)),
            "the cluster's API server, {host}, has the address {a}: it has to be in shut"
        );
        ensure!(
            c.open.iter().all(|o| o.address != a),
            "open has {a}, an address of the cluster's API server"
        );
        any = true;
    }
    ensure!(any, "the cluster's API server, {host}, has no address");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::conf::tests::RIGHT;

    fn conf(more: &str) -> Conf {
        Conf::read(&format!("{RIGHT}{more}")).unwrap()
    }

    /// The order is the wall: written out whole, so that a change of it is seen.
    #[test]
    fn the_rules() {
        let c = conf("shut=192.0.2.3 203.0.113.9/28\nopen=10.99.0.2:8080 10.99.0.3:443\n");
        let want = "\
*filter
:BOTQ-IN - [0:0]
:BOTQ-FWD - [0:0]
-A BOTQ-IN -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT
-A BOTQ-IN -j REJECT
-A BOTQ-FWD -o botq0 -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT
-A BOTQ-FWD -o botq0 -j REJECT
-A BOTQ-FWD -d 192.0.2.1 -j REJECT
-A BOTQ-FWD -d 10.0.2.3 -p udp --dport 53 -j ACCEPT
-A BOTQ-FWD -d 10.0.2.3 -p tcp --dport 53 -j ACCEPT
-A BOTQ-FWD -d 10.99.0.2 -p tcp --dport 8080 -j ACCEPT
-A BOTQ-FWD -d 10.99.0.3 -p tcp --dport 443 -j ACCEPT
-A BOTQ-FWD -d 10.244.0.0/16 -j REJECT
-A BOTQ-FWD -d 10.96.0.0/12 -j REJECT
-A BOTQ-FWD -d 192.0.2.3/32 -j REJECT
-A BOTQ-FWD -d 203.0.113.9/28 -j REJECT
-A BOTQ-FWD -d 0.0.0.0/8 -j REJECT
-A BOTQ-FWD -d 10.0.0.0/8 -j REJECT
-A BOTQ-FWD -d 100.64.0.0/10 -j REJECT
-A BOTQ-FWD -d 127.0.0.0/8 -j REJECT
-A BOTQ-FWD -d 169.254.0.0/16 -j REJECT
-A BOTQ-FWD -d 172.16.0.0/12 -j REJECT
-A BOTQ-FWD -d 192.0.0.0/24 -j REJECT
-A BOTQ-FWD -d 192.168.0.0/16 -j REJECT
-A BOTQ-FWD -d 198.18.0.0/15 -j REJECT
-A BOTQ-FWD -d 224.0.0.0/3 -j REJECT
-A BOTQ-FWD -d 168.63.129.16/32 -j REJECT
COMMIT
";
        assert_eq!(rules(&c, &[Ipv4Addr::new(10, 0, 2, 3)]), want);
        assert_eq!(
            rules6(),
            "*filter\n:BOTQ - [0:0]\n-A BOTQ -j REJECT\nCOMMIT\n"
        );
    }

    /// In the words that the kubelet's unit on the machine has for it.
    #[test]
    fn the_rule_that_the_kubelet_waits_for() {
        let is = |(command, chain, rule): &(&str, &str, [&str; 4])| {
            format!("{command} {chain} {}", rule.join(" "))
                == "iptables FORWARD -i botq0 -j BOTQ-FWD"
        };
        assert!(jumps().iter().any(is));
    }

    #[test]
    fn the_bridge() {
        let b = bridge(&conf(""));
        let p = &b["plugins"][0];
        assert_eq!(p["bridge"], "botq0");
        assert_eq!(p["portIsolation"], true);
        assert_eq!(p["ipam"]["ranges"][0][0]["subnet"], "198.51.100.0/24");
    }

    #[test]
    fn the_resolvers() {
        let text = "# nameserver 1.1.1.1\nnameserver 10.0.2.3\nnameserver  9.9.9.9 \nnameserver 127.0.0.53\n\
            nameserver ::1\nnameserver 8.8.8.8 # no\nnameserver8.8.4.4\nnameserver\nsearch example\n";
        let all = resolvers(text);
        assert_eq!(all, [Ipv4Addr::new(10, 0, 2, 3), Ipv4Addr::new(9, 9, 9, 9)]);
    }

    #[test]
    fn the_api_servers_of_a_kubelet_conf() {
        let one = |l: &str| {
            servers(l)
                .map(|s| s.join(" "))
                .unwrap_or_else(|e| e.to_string())
        };
        assert_eq!(
            one("clusters:\n- cluster:\n    server: https://api.example:6443\n"),
            "api.example"
        );
        assert_eq!(one("    server: https://192.0.2.1:6443/\n"), "192.0.2.1");
        assert_eq!(one("server: https://api.example"), "api.example");
        assert_eq!(one("server: https://a:1\nserver: https://b:2"), "a b");
        let none = "kubelet.conf names no API server";
        for l in [
            "",
            "server: http://a:1",
            "server: https://a/b",
            "server: https://a:x",
            "server: https://-a",
            "server: https://a:1\nserver: b",
        ] {
            assert_eq!(one(l), none, "{l}");
        }
    }

    #[test]
    fn an_api_server_that_a_job_would_reach() {
        let c = conf("shut=192.0.2.9/29\n");
        let ask = |found: &str| is_shut(&c, "api.example", found).map_err(|e| e.to_string());
        // As getent writes them.
        assert_eq!(
            ask("192.0.2.1       STREAM api.example\n192.0.2.1       DGRAM\n"),
            Ok(())
        );
        assert_eq!(ask("10.1.2.3 STREAM\n192.0.2.14 STREAM\n"), Ok(()));
        let why = ask("192.0.2.1 STREAM\n192.0.2.16 STREAM\n").unwrap_err();
        assert_eq!(why, "the cluster's API server, api.example, has the address 192.0.2.16: it has to be in shut");
        assert!(ask("").unwrap_err().ends_with("has no address"));
        assert!(ask("2001:db8::1 STREAM")
            .unwrap_err()
            .contains("no IPv4 address"));
        // Shut as a private one, and opened by its port.
        assert!(ask("10.99.0.2 STREAM")
            .unwrap_err()
            .starts_with("open has 10.99.0.2"));
    }
}
