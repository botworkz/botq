//! The files that kubeadm and containerd are given, as text.

use std::net::Ipv4Addr;

use anyhow::{bail, ensure, Context, Result};
use botq_contract::pod::Names;
use serde_json::{json, Value};

use crate::conf::Conf;

pub const SOCKET: &str = "unix:///run/containerd/containerd.sock";
pub const KVM_SPEC: &str = "/etc/containerd/kvm.json";

/// The join token. It has no Debug, and no error says it.
pub struct Token(String);

impl Token {
    pub fn read(text: &str) -> Result<Token> {
        let token: String = text.split_whitespace().collect();
        let of = |s: &str, length| {
            s.len() == length && s.bytes().all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9'))
        };
        ensure!(
            token
                .split_once('.')
                .is_some_and(|(id, secret)| of(id, 6) && of(secret, 16)),
            "no join token, or not one of kubeadm's"
        );
        Ok(Token(token))
    }
}

/// What kubeadm is to join by. Every value in it has been checked, and none has a character that YAML
/// would read otherwise.
pub fn configuration(c: &Conf, token: &Token, address: Ipv4Addr) -> Result<String> {
    let (api, name, hash) = (c.api, c.name()?, c.ca_cert_hash()?);
    let (token, taint) = (&token.0, Names::default().taint);
    Ok(format!(
        r#"apiVersion: kubeadm.k8s.io/v1beta4
kind: JoinConfiguration
discovery:
  bootstrapToken:
    apiServerEndpoint: "{api}"
    token: "{token}"
    caCertHashes: ["{hash}"]
nodeRegistration:
  name: "{name}"
  criSocket: {SOCKET}
  kubeletExtraArgs:
  - {{name: node-ip, value: "{address}"}}
  taints:
  - {{key: {taint}, value: "true", effect: NoSchedule}}
"#
    ))
}

/// The node's address: the one that is said, or else the one it reaches the API server from. ROUTE is
/// what `ip -4 -o route get` says of that.
pub fn address(said: &str, route: &str) -> Result<Ipv4Addr> {
    let mut words = route.split_whitespace().skip_while(|w| *w != "src").skip(1);
    let a = if said.is_empty() {
        words.next().unwrap_or("")
    } else {
        said
    };
    a.parse()
        .ok()
        .with_context(|| format!("no address for the node, or not an IPv4 one: '{a}'"))
}

const RUNTIMES: &str = "plugins.'io.containerd.cri.v1.runtime'.containerd.runtimes";

/// What containerd's configuration still needs for the runtime `kvm`: the usual one with /dev/kvm.
pub fn runtime(config: &str) -> Result<Option<String>> {
    if config.contains(&format!("[{RUNTIMES}.kvm]")) {
        return Ok(None);
    }
    // containerd takes a table that it doesn't know without a word: this one is where runc's is.
    let runc = format!("[{RUNTIMES}.runc]");
    if !config.lines().any(|l| l.trim_start().starts_with(&runc)) {
        bail!("containerd's configuration has no runtime runc where it was");
    }
    Ok(Some(format!(
        "
[{RUNTIMES}.kvm]
runtime_type = 'io.containerd.runc.v2'
base_runtime_spec = '{KVM_SPEC}'
[{RUNTIMES}.kvm.options]
SystemdCgroup = true
"
    )))
}

/// SPEC, as `ctr oci spec` prints it, with /dev/kvm.
pub fn with_kvm(spec: &str) -> Result<Value> {
    let mut spec: Value = serde_json::from_str(spec).context("what ctr oci spec printed")?;
    for (at, device) in [
        (
            "/linux/devices",
            json!({"path": "/dev/kvm", "type": "c", "major": 10, "minor": 232, "fileMode": 0o666, "uid": 0, "gid": 0}),
        ),
        (
            "/linux/resources/devices",
            json!({"allow": true, "type": "c", "major": 10, "minor": 232, "access": "rw"}),
        ),
    ] {
        let (parent, key) = at.rsplit_once('/').unwrap_or_default();
        let devices = spec
            .pointer_mut(parent)
            .and_then(Value::as_object_mut)
            .with_context(|| format!("ctr oci spec has no {parent}"))?
            .entry(key)
            .or_insert(Value::Null);
        if devices.is_null() {
            *devices = json!([]);
        }
        devices
            .as_array_mut()
            .with_context(|| format!("ctr oci spec has something else at {at}"))?
            .push(device);
    }
    Ok(spec)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::conf::tests::RIGHT;

    const TOKEN: &str = "abcdef.0123456789abcdef";

    #[test]
    fn a_token() {
        assert!(Token::read(&format!(" {TOKEN}\n")).is_ok());
        for t in [
            "",
            "abcdef",
            "abcdef.0123",
            "ABCDEF.0123456789abcdef",
            "abcdef.0123456789abcde\"",
        ] {
            let why = Token::read(t).err().unwrap().to_string();
            assert_eq!(why, "no join token, or not one of kubeadm's");
        }
    }

    /// Whole, as the lines are what a test on the machine looks for.
    #[test]
    fn what_kubeadm_is_given() {
        let c = Conf::read(RIGHT).unwrap();
        let token = Token::read(TOKEN).unwrap();
        let want = format!(
            r#"apiVersion: kubeadm.k8s.io/v1beta4
kind: JoinConfiguration
discovery:
  bootstrapToken:
    apiServerEndpoint: "192.0.2.1:6443"
    token: "abcdef.0123456789abcdef"
    caCertHashes: ["sha256:{}"]
nodeRegistration:
  name: "build-000"
  criSocket: unix:///run/containerd/containerd.sock
  kubeletExtraArgs:
  - {{name: node-ip, value: "192.0.2.10"}}
  taints:
  - {{key: botq/builds, value: "true", effect: NoSchedule}}
"#,
            "0".repeat(64)
        );
        assert_eq!(
            configuration(&c, &token, Ipv4Addr::new(192, 0, 2, 10)).unwrap(),
            want
        );
    }

    #[test]
    fn the_nodes_address() {
        let route = "192.0.2.1 via 10.0.2.2 dev eth0 src 10.0.2.15 uid 0 \\    cache ";
        assert_eq!(address("", route).unwrap().to_string(), "10.0.2.15");
        assert_eq!(
            address("192.0.2.9", route).unwrap().to_string(),
            "192.0.2.9"
        );
        for (said, route) in [
            ("", ""),
            ("", "192.0.2.1 src"),
            ("999.0.0.1", route),
            ("::1", route),
        ] {
            let why = address(said, route).unwrap_err().to_string();
            assert!(why.starts_with("no address for the node"), "{why}");
        }
    }

    #[test]
    fn containerds_runtime() {
        let at = "plugins.'io.containerd.cri.v1.runtime'.containerd.runtimes";
        let config = format!("version = 3\n        [{at}.runc]\n          x = 1\n");
        let more = runtime(&config).unwrap().unwrap();
        assert!(more.starts_with(&format!("\n[{at}.kvm]\n")));
        assert!(more.contains("base_runtime_spec = '/etc/containerd/kvm.json'"));
        assert_eq!(runtime(&(config + &more)).unwrap(), None);
        assert!(runtime("version = 3\n[plugins.'other'.containerd.runtimes.runc]\n").is_err());
    }

    #[test]
    fn dev_kvm_in_a_spec() {
        for spec in [
            r#"{"linux": {"resources": {"devices": [{"allow": false, "access": "rwm"}]}}}"#,
            r#"{"linux": {"devices": null, "resources": {"devices": [{"allow": false, "access": "rwm"}]}}}"#,
        ] {
            let s = with_kvm(spec).unwrap();
            assert_eq!(s["linux"]["devices"][0]["path"], "/dev/kvm");
            assert_eq!(s["linux"]["devices"][0]["fileMode"], 438);
            // After the one that shuts all.
            assert_eq!(s["linux"]["resources"]["devices"][0]["allow"], false);
            assert_eq!(s["linux"]["resources"]["devices"][1]["minor"], 232);
        }
        for spec in [
            "",
            "{}",
            r#"{"linux": {}}"#,
            r#"{"linux": {"devices": 1, "resources": {}}}"#,
        ] {
            assert!(with_kvm(spec).is_err(), "{spec}");
        }
    }
}
