//! Which DaemonSets would go to a build node, and what keeps them off. Nothing here asks the cluster.

use std::collections::BTreeMap;

use botq_contract::pod::{need, takes, Names};
use k8s_openapi::api::{
    apps::v1::DaemonSet,
    core::v1::{Node, NodeSelectorRequirement, NodeSelectorTerm, Pod, PodSpec, Toleration},
};
use serde_json::{json, Value};

/// The label's value.
pub const ROLE: &str = "builds";

fn terms(spec: &PodSpec) -> &[NodeSelectorTerm] {
    let affinity = spec
        .affinity
        .as_ref()
        .and_then(|a| a.node_affinity.as_ref());
    let required = affinity.and_then(|n| {
        n.required_during_scheduling_ignored_during_execution
            .as_ref()
    });
    required.map_or(&[], |r| &r.node_selector_terms)
}

/// The term leaves the build nodes out.
fn says(term: &NodeSelectorTerm) -> bool {
    let role = Names::default().role;
    term.match_expressions.iter().flatten().any(|e| {
        let values = e.values.iter().flatten();
        e.key == role && e.operator == "NotIn" && values.into_iter().any(|v| v == ROLE)
    })
}

/// It stands the taint of a build node, KEY=true:NoSchedule.
fn stands(t: &Toleration) -> bool {
    let key = t.key.as_deref().unwrap_or("");
    let effect = t.effect.as_deref().unwrap_or("");
    (key.is_empty() || key == Names::default().taint)
        && (t.operator.as_deref() == Some("Exists") || t.value.as_deref() == Some("true"))
        && matches!(effect, "" | "NoSchedule")
}

fn every_node_has(label: &str) -> bool {
    let label = label.strip_prefix("beta.").unwrap_or(label);
    matches!(label, "kubernetes.io/os" | "kubernetes.io/arch")
}

/// One that doesn't stand the taint, or asks for a label that no build node has, doesn't get there anyway.
/// Every term of a DaemonSet's affinity has to leave them out: one that holds is enough for Kubernetes.
pub fn goes_to_build_nodes(d: &DaemonSet) -> bool {
    let Some(spec) = d.spec.as_ref().and_then(|s| s.template.spec.as_ref()) else {
        return false;
    };
    let comes = spec.tolerations.iter().flatten().any(stands)
        && spec
            .node_selector
            .iter()
            .flatten()
            .all(|(k, _)| every_node_has(k));
    let terms = terms(spec);
    comes && (terms.is_empty() || !terms.iter().all(says))
}

/// The strategic patch that keeps it off. What its terms ask already stays.
pub fn patch(d: &DaemonSet) -> Value {
    let spec = d.spec.as_ref().and_then(|s| s.template.spec.as_ref());
    let mut terms = spec.map_or(vec![], |s| terms(s).to_vec());
    if terms.is_empty() {
        terms.push(NodeSelectorTerm::default());
    }
    for term in terms.iter_mut().filter(|t| !says(t)) {
        let not = NodeSelectorRequirement {
            key: Names::default().role,
            operator: "NotIn".into(),
            values: Some(vec![ROLE.into()]),
        };
        term.match_expressions.get_or_insert_default().push(not);
    }
    json!({"spec": {"template": {"spec": {"affinity": {"nodeAffinity": {
        "requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": terms},
    }}}}}})
}

/// Only those that are known to do without a build node are changed without being named.
pub fn is_known(name: &str) -> bool {
    matches!(
        name,
        "kube-system/kube-proxy" | "kube-system/cilium" | "kube-system/cilium-envoy"
    )
}

#[derive(Debug, PartialEq)]
pub enum Rollout {
    Done,
    Waits,
    /// Its pods are only made anew when somebody deletes them.
    ByHand,
}

/// Whether the pods of a changed DaemonSet are up again, by the same numbers as `kubectl rollout status`.
pub fn rollout(d: &DaemonSet) -> Rollout {
    let strategy = d.spec.as_ref().and_then(|s| s.update_strategy.as_ref());
    if strategy.and_then(|s| s.type_.as_deref()) == Some("OnDelete") {
        return Rollout::ByHand;
    }
    let Some(status) = &d.status else {
        return Rollout::Waits;
    };
    let wanted = status.desired_number_scheduled;
    if status.observed_generation >= d.metadata.generation
        && status.updated_number_scheduled.unwrap_or(0) >= wanted
        && status.number_available.unwrap_or(0) >= wanted
    {
        Rollout::Done
    } else {
        Rollout::Waits
    }
}

/// One of an environment's `needs`. `role` would be the label that every build node has.
pub fn word(s: &str) -> Result<String, String> {
    let of = |b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'-');
    if s.len() <= 32
        && s.starts_with(|c: char| c.is_ascii_lowercase())
        && !s.ends_with('-')
        && s.bytes().all(of)
        && need(s) != Names::default().role
    {
        Ok(s.into())
    } else {
        Err("it isn't a word that an environment can need".into())
    }
}

/// What a merge patch gives the node: its role, WORDS and the NAMESPACES whose jobs it takes, and none that it had
/// besides.
pub fn labels(had: &BTreeMap<String, String>, words: &[String], namespaces: &[String]) -> Value {
    let ours = |k: &&String| k.starts_with(&need("")) || k.starts_with(&takes(""));
    let old = had.keys().filter(ours);
    let mut all: BTreeMap<String, Value> = old.map(|k| (k.clone(), Value::Null)).collect();
    let now = words.iter().map(|w| need(w));
    let now = now.chain(namespaces.iter().map(|n| takes(n)));
    all.extend(now.map(|k| (k, "true".into())));
    all.insert(Names::default().role, ROLE.into());
    json!(all)
}

pub fn has_taint(node: &Node) -> bool {
    let key = Names::default().taint;
    let taints = node.spec.iter().flat_map(|s| s.taints.iter().flatten());
    taints
        .into_iter()
        .any(|t| t.key == key && t.effect == "NoSchedule")
}

/// A DaemonSet's pod that was made for NODE before it left the build nodes out. It waits for ever, and
/// doesn't go by itself.
pub fn waits_for_ever(pod: &Pod, node: &str) -> bool {
    let Some(spec) = &pod.spec else { return false };
    let owners = pod.metadata.owner_references.iter().flatten();
    let mut fields = terms(spec)
        .iter()
        .flat_map(|t| t.match_fields.iter().flatten());
    spec.node_name.as_deref().unwrap_or("").is_empty()
        && owners.into_iter().any(|o| o.kind == "DaemonSet")
        && fields.any(|f| f.key == "metadata.name" && f.values.as_deref() == Some(&[node.into()]))
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROLE_KEY: &str = "node-restriction.kubernetes.io/botq-role";

    fn daemons(spec: Value) -> DaemonSet {
        serde_json::from_value(json!({"apiVersion": "apps/v1", "kind": "DaemonSet",
            "metadata": {"name": "d", "namespace": "n"},
            "spec": {"selector": {}, "template": {"spec": spec}}}))
        .unwrap()
    }

    fn goes(spec: Value) -> bool {
        goes_to_build_nodes(&daemons(spec))
    }

    fn with_terms(terms: Value) -> Value {
        json!({"containers": [], "tolerations": [{"operator": "Exists"}], "affinity": {"nodeAffinity": {
            "requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": terms}}}})
    }

    #[test]
    fn by_what_it_stands() {
        for (toleration, does) in [
            (json!({"operator": "Exists"}), true),
            (json!({"operator": "Exists", "effect": "NoSchedule"}), true),
            (json!({"operator": "Exists", "effect": "NoExecute"}), false),
            (json!({"key": "botq/builds", "operator": "Exists"}), true),
            (json!({"key": "botq/builds", "value": "true"}), true),
            (
                json!({"key": "botq/builds", "operator": "Equal", "value": "no"}),
                false,
            ),
            (json!({"key": "botq/builds"}), false),
            (json!({"key": "other", "operator": "Exists"}), false),
        ] {
            assert_eq!(
                goes(json!({"containers": [], "tolerations": [toleration]})),
                does,
                "{toleration}"
            );
        }
        assert!(!goes(json!({"containers": []})));
    }

    #[test]
    fn by_the_labels_it_asks_for() {
        for (label, does) in [
            ("kubernetes.io/os", true),
            ("beta.kubernetes.io/arch", true),
            ("gpu", false),
            ("kubernetes.io/hostname", false),
        ] {
            let spec = json!({"containers": [], "tolerations": [{"operator": "Exists"}],
                "nodeSelector": {"kubernetes.io/os": "linux", label: "x"}});
            assert_eq!(goes(spec), does, "{label}");
        }
    }

    #[test]
    fn by_its_affinity() {
        let not = json!({"matchExpressions": [{"key": ROLE_KEY, "operator": "NotIn", "values": ["x", "builds"]}]});
        let other =
            json!({"matchExpressions": [{"key": "zone", "operator": "In", "values": ["a"]}]});
        let wrong = json!({"matchExpressions": [{"key": ROLE_KEY, "operator": "In", "values": ["builds"]}]});
        assert!(!goes(with_terms(json!([not]))));
        assert!(goes(with_terms(json!([not, other]))));
        assert!(goes(with_terms(json!([wrong]))));
        assert!(goes(with_terms(json!([]))));
    }

    #[test]
    fn the_patch_keeps_it_off_and_what_it_asked_for() {
        let out = json!({"key": ROLE_KEY, "operator": "NotIn", "values": ["builds"]});
        let at = "/spec/template/spec/affinity/nodeAffinity/requiredDuringSchedulingIgnoredDuringExecution/nodeSelectorTerms";
        let p = patch(&daemons(
            json!({"containers": [], "tolerations": [{"operator": "Exists"}]}),
        ));
        assert_eq!(
            p.pointer(at).unwrap(),
            &json!([{"matchExpressions": [out]}])
        );

        let zone = json!({"key": "zone", "operator": "In", "values": ["a"]});
        let field = json!({"key": "metadata.name", "operator": "In", "values": ["m"]});
        let d = daemons(with_terms(json!([
            {"matchExpressions": [zone]}, {"matchFields": [field]}, {"matchExpressions": [out]},
        ])));
        let p = patch(&d);
        let want = json!([
            {"matchExpressions": [zone, out]},
            {"matchExpressions": [out], "matchFields": [field]},
            {"matchExpressions": [out]},
        ]);
        assert_eq!(p.pointer(at).unwrap(), &want);
        assert!(!goes(with_terms(want)));
    }

    #[test]
    fn a_rollout() {
        let state = |kind: &str, seen: i64, updated: i32, up: i32| {
            let d = json!({"apiVersion": "apps/v1", "kind": "DaemonSet", "metadata": {"generation": 2},
                "spec": {"selector": {}, "template": {}, "updateStrategy": {"type": kind}},
                "status": {"observedGeneration": seen, "desiredNumberScheduled": 3, "currentNumberScheduled": 3,
                    "numberMisscheduled": 0, "numberReady": up, "updatedNumberScheduled": updated, "numberAvailable": up}});
            rollout(&serde_json::from_value(d).unwrap())
        };
        assert_eq!(state("RollingUpdate", 2, 3, 3), Rollout::Done);
        assert_eq!(state("RollingUpdate", 1, 3, 3), Rollout::Waits);
        assert_eq!(state("RollingUpdate", 2, 2, 3), Rollout::Waits);
        assert_eq!(state("RollingUpdate", 2, 3, 2), Rollout::Waits);
        assert_eq!(state("OnDelete", 2, 3, 3), Rollout::ByHand);
    }

    #[test]
    fn a_pod_that_waits_for_ever() {
        let pod = |kind: &str, on: &str, bound: &str| {
            let mut spec = with_terms(
                json!([{"matchFields": [{"key": "metadata.name", "operator": "In", "values": [on]}]}]),
            );
            spec["nodeName"] = bound.into();
            let owner = json!({"apiVersion": "apps/v1", "kind": kind, "name": "d", "uid": "u"});
            let p = json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"ownerReferences": [owner]}, "spec": spec});
            waits_for_ever(&serde_json::from_value(p).unwrap(), "build-000")
        };
        assert!(pod("DaemonSet", "build-000", ""));
        assert!(!pod("DaemonSet", "build-001", ""));
        assert!(!pod("DaemonSet", "build-000", "build-000"));
        assert!(!pod("ReplicaSet", "build-000", ""));
    }

    #[test]
    fn a_taint() {
        let node = |taints: Value| {
            let n = json!({"apiVersion": "v1", "kind": "Node", "metadata": {}, "spec": {"taints": taints}});
            has_taint(&serde_json::from_value(n).unwrap())
        };
        assert!(node(
            json!([{"key": "botq/builds", "value": "true", "effect": "NoSchedule"}])
        ));
        assert!(!node(
            json!([{"key": "botq/builds", "effect": "PreferNoSchedule"}])
        ));
        assert!(!node(json!([])));
    }

    #[test]
    fn a_node_has_the_words_that_are_said_and_no_others() {
        let of = |w: &str| format!("node-restriction.kubernetes.io/botq-{w}");
        let had = [
            (ROLE_KEY.into(), "builds".into()),
            (of("kvm"), "true".into()),
            (of("old"), "true".into()),
            (takes("botq-old"), "true".into()),
            ("kubernetes.io/os".into(), "linux".into()),
        ];
        let words = ["kvm".into(), "big".into()];
        let now = labels(&had.into(), &words, &["botq-jobs".into()]);
        assert_eq!(
            now,
            json!({ROLE_KEY: "builds", of("kvm"): "true", of("big"): "true", of("old"): null,
                takes("botq-jobs"): "true", takes("botq-old"): null})
        );
        for w in ["role", "", "-a", "a-", "A", "a.b", "a/b", "1a"] {
            assert!(word(w).is_err(), "{w}");
        }
        assert!(word("arm64-big").is_ok());
    }
}
