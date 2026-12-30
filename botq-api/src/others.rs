//! Resources that pods other than botq's jobs request on the build nodes. A separate, optional service adds them up and
//! publishes the totals in a ConfigMap. The API can read only that ConfigMap.

use std::collections::BTreeMap;

use botq_contract::protocol::Amount;
use serde::{Deserialize, Serialize};

/// The name of the ConfigMap, in the service's own namespace.
pub const NAME: &str = "room";
/// The ConfigMap's only key.
pub const KEY: &str = "room.json";

/// Totals older than this many seconds are ignored.
const OLD: u64 = 60;
/// The maximum clock difference between two nodes, in seconds.
const AHEAD: u64 = 5;

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct Sums {
    /// When the totals were computed, in Unix seconds.
    pub at: u64,
    /// By node name. A node is missing if any of its values is unknown.
    pub nodes: BTreeMap<String, Room>,
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone, Copy)]
pub struct Room {
    /// The node's total allocatable resources.
    pub whole: Amount,
    pub others: Amount,
}

impl Sums {
    /// Parses the totals. Returns an error if they are outdated.
    pub fn read(text: &str, now: u64) -> Result<Sums, String> {
        let sums: Sums = serde_json::from_str(text).map_err(|e| format!("can't be read: {e}"))?;
        if sums.at > now + AHEAD {
            return Err("are from the future".into());
        }
        if sums.at + OLD < now {
            return Err("are too old".into());
        }
        Ok(sums)
    }

    /// Returns `None` if the node is unknown, or if the values are impossible: others request more than the node has.
    pub fn on(&self, node: &str) -> Option<Room> {
        let fits = |r: &&Room| {
            let (a, whole) = (r.others, r.whole);
            a.cpu_milli <= whole.cpu_milli && a.memory <= whole.memory && a.disk <= whole.disk
        };
        self.nodes.get(node).filter(fits).copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(at: &str, cpu: &str) -> String {
        let whole = r#"{"cpu_milli": 4000, "memory": 5, "disk": 6}"#;
        let others = format!(r#"{{"cpu_milli": {cpu}, "memory": 5, "disk": 6}}"#);
        format!(
            r#"{{"at": {at}, "nodes": {{"node-1": {{"whole": {whole}, "others": {others}}}}}}}"#
        )
    }

    #[test]
    fn rejects_invalid_totals() {
        let read = |at: &str, cpu: &str| Sums::read(&text(at, cpu), 1000);
        for (at, cpu) in [
            ("939", "1"),
            ("1006", "1"),
            ("-1", "1"),
            ("1000", "-1"),
            ("1000", "1.5"),
        ] {
            assert!(read(at, cpu).is_err(), "{at} {cpu}");
        }
        assert!(Sums::read("", 1000).is_err());
        for at in ["940", "1000", "1005"] {
            let sums = read(at, "4000").expect("sums");
            assert!(sums.on("node-1").is_some_and(|r| r.others == r.whole));
            assert_eq!(sums.on("node-2"), None);
        }
        assert_eq!(read("1000", "4001").expect("sums").on("node-1"), None);
    }
}
