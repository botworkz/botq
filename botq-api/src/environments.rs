//! The operator's environments, one file for each. One that is wrong is turned off, and the others aren't.

use std::{collections::BTreeMap, path::Path};

use botq_contract::{
    environment::{Environment, Loosened},
    pod,
    sink::NONE,
};

use crate::yaml;

/// An environment's file is the operator's, and has a limit only for the form's sake.
const FILE_MOST: usize = 256 << 10;

#[derive(Default, Debug, Clone)]
pub struct Environments {
    on: BTreeMap<String, Environment>,
    /// By the file's name, with what is wrong with it.
    off: BTreeMap<String, String>,
}

impl Environments {
    /// Each `NAME.yaml` in this directory, in which any other file is passed over.
    pub fn read(dir: &Path) -> Result<Environments, String> {
        let at = |e: std::io::Error| format!("{}: {e}", dir.display());
        let mut all = Environments::default();
        for entry in std::fs::read_dir(dir).map_err(at)? {
            let path = entry.map_err(at)?.path();
            let name = path.file_name().and_then(|n| n.to_str());
            if let Some(name) = name.and_then(|n| n.strip_suffix(".yaml")) {
                match std::fs::read(&path) {
                    Ok(text) => all.add(name, &text),
                    Err(e) => drop(all.off.insert(name.into(), e.to_string())),
                }
            }
        }
        Ok(all)
    }

    pub fn add(&mut self, name: &str, text: &[u8]) {
        let read = yaml::read::<Environment>(text, FILE_MOST).and_then(|e| {
            e.check()?;
            if e.name != name {
                return Err(format!("name: it is {:?}, and the file's another", e.name));
            }
            // Nothing makes a wider way out yet.
            if e.loosens.contains(&Loosened::Network) {
                return Err("loosens: network can't be had so far".into());
            }
            Ok(e)
        });
        match read {
            Ok(e) => drop(self.on.insert(name.into(), e)),
            Err(e) => drop(self.off.insert(name.into(), e)),
        }
    }

    /// The namespaces that they need beside `botq-jobs`. One that is off may have jobs in its own still.
    pub fn namespaces(&self) -> Vec<String> {
        let plain = |n: &&String| {
            n.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        };
        let off = self.off.keys().filter(plain).map(|n| pod::own(n));
        let all = self.on.values().map(pod::namespace).chain(off);
        all.filter(|n| n != pod::NAMESPACE).collect()
    }

    /// Turns off those whose jobs would run in this namespace.
    pub fn without(&mut self, namespace: &str, why: &str) {
        let gone = |e: &Environment| pod::namespace(e) == namespace;
        for name in self.on.extract_if(.., |_, e| gone(e)).map(|(n, _)| n) {
            self.off.insert(name, why.into());
        }
    }

    /// Disables environments that refer to a sink that isn't configured.
    pub fn send_only_to(&mut self, there: impl Fn(&str) -> bool) {
        let missing = |e: &Environment| {
            let to = e.to.as_ref()?;
            let mut all = to.may.iter().chain([&to.usual]);
            all.find(|n| *n != NONE && !there(n)).cloned()
        };
        let gone: Vec<_> = self
            .on
            .iter()
            .filter_map(|(name, e)| Some((name.clone(), missing(e)?)))
            .collect();
        for (name, sink) in gone {
            self.on.remove(&name);
            self.off
                .insert(name, format!("to: there is no sink {sink}"));
        }
    }

    pub fn find(&self, name: &str) -> Result<&Environment, String> {
        self.on.get(name).ok_or_else(|| {
            if self.off.contains_key(name) {
                return format!("the environment {name} is turned off: the API's log says why");
            }
            let there: Vec<&str> = self.on.keys().map(String::as_str).collect();
            format!("no environment {name:?}; there are: {}", there.join(", "))
        })
    }

    /// For the log: which there are, and what is wrong with the others.
    pub fn told(&self) -> String {
        let on: Vec<&str> = self.on.keys().map(String::as_str).collect();
        let mut told = format!("environments: {}", on.join(", "));
        for (name, why) in &self.off {
            told.push_str(&format!("\n  {name} is turned off: {why}"));
        }
        told
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PLAIN: &str = "
botq: 1
name: plain
says: Any program
image: a.example/plain@sha256:0000000000000000000000000000000000000000000000000000000000000000
size:
  usual: {cpu: 1, memory: 1Gi, disk: 1Gi, minutes: 1}
  most: {cpu: 1, memory: 1Gi, disk: 1Gi, minutes: 1}
out: {files: 1, most: 1Gi}
";

    #[test]
    fn image_environment_is_valid() {
        let mut all = Environments::default();
        let text = include_bytes!("../../environments/image/environment.yaml");
        all.add("image", text);
        assert!(all.find("image").is_ok(), "{:?}", all.find("image"));
    }

    #[test]
    fn one_that_is_wrong_turns_off_itself_alone() {
        let dir = crate::tests::dir("environments");
        let closed = "closed: {run: [a], file: a, ask: {b: {}}}\n";
        for (file, text) in [
            ("plain.yaml", PLAIN.to_string()),
            ("other.yaml", PLAIN.to_string()),
            ("twice.yaml", format!("{PLAIN}name: twice\n")),
            (
                "root.yaml",
                PLAIN.replace("name: plain", "name: root\nloosens: [root]") + closed,
            ),
            (
                "network.yaml",
                PLAIN.replace("name: plain", "name: network\nloosens: [network]") + closed,
            ),
            ("README.md", "none".into()),
        ] {
            std::fs::write(dir.join(file), text).expect("a file");
        }
        let mut all = Environments::read(&dir).expect("them");
        assert_eq!(all.find("plain").map(|e| &*e.name), Ok("plain"));
        // One that is off may have had jobs there.
        let named = ["root", "network", "other", "twice"].map(|n| format!("botq-{n}"));
        assert_eq!(all.namespaces(), named);
        all.without("botq-root", "no rights");
        for off in ["other", "twice", "root", "network"] {
            assert!(
                all.find(off).is_err_and(|e| e.contains("turned off")),
                "{off}"
            );
        }
        assert!(all
            .find("none")
            .is_err_and(|e| e.ends_with("there are: plain")));
        let told = all.told();
        assert!(told.starts_with("environments: plain\n"), "{told}");
        assert!(told.contains("root is turned off: no rights"), "{told}");
        assert!(Environments::read(&dir.join("none")).is_err());
        std::fs::remove_dir_all(dir).expect("removed");
    }
}
