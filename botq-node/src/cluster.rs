//! The commands of the cluster's admin that ask or change the cluster.

use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};
use botq_contract::pod::Names;
use k8s_openapi::api::{
    admissionregistration::v1::{ValidatingAdmissionPolicy, ValidatingAdmissionPolicyBinding},
    apps::v1::DaemonSet,
    core::v1::{Node, Pod, Secret},
};
use kube::{
    api::{DeleteParams, ListParams, Patch, PatchParams},
    config::{KubeConfigOptions, Kubeconfig},
    Api, Client, Config, ResourceExt,
};
use serde_json::json;
use tokio::time::{sleep, timeout};

use crate::{apart, walls};

/// By the kubeconfig that kubectl would take, and by nothing else: without one it isn't known which
/// cluster is meant.
pub async fn client() -> Result<Client> {
    let kubeconfig = Kubeconfig::read().context("no kubeconfig")?;
    let options = KubeConfigOptions::default();
    let config = Config::from_custom_kubeconfig(kubeconfig, &options).await?;
    Ok(Client::try_from(config)?)
}

fn full_name(d: &DaemonSet) -> String {
    format!("{}/{}", d.namespace().unwrap_or_default(), d.name_any())
}

/// The DaemonSets that would go to a build node.
async fn left(client: &Client) -> Result<Vec<DaemonSet>> {
    let all = Api::<DaemonSet>::all(client.clone());
    let mut all = all.list(&ListParams::default()).await?.items;
    all.retain(apart::goes_to_build_nodes);
    Ok(all)
}

/// Each that is changed starts its pods again, one after the other.
pub async fn apart(client: &Client, named: &[String]) -> Result<()> {
    let all = left(client).await?;
    for n in named {
        ensure!(
            all.iter().any(|d| full_name(d) == *n),
            "{n} is no DaemonSet, NAMESPACE/NAME, that goes to a build node"
        );
    }
    for d in &all {
        let name = full_name(d);
        if !apart::is_known(&name) && !named.contains(&name) {
            eprintln!("botq-node: {name} is left as it is. If it can leave a node out: botq-node apart {name}");
            continue;
        }
        let api = Api::<DaemonSet>::namespaced(client.clone(), &d.namespace().unwrap_or_default());
        let patch = Patch::Strategic(apart::patch(d));
        api.patch(&d.name_any(), &PatchParams::default(), &patch)
            .await
            .with_context(|| name.clone())?;
        timeout(Duration::from_secs(300), up_again(&api, &d.name_any()))
            .await
            .unwrap_or_else(|_| bail!("it isn't up again in 5 minutes"))
            .with_context(|| format!("{name} is changed, and what comes after it is as it was"))?;
        println!("{name} leaves the build nodes out");
    }
    Ok(())
}

async fn up_again(api: &Api<DaemonSet>, name: &str) -> Result<()> {
    loop {
        match apart::rollout(&api.get(name).await?) {
            apart::Rollout::Done => return Ok(()),
            apart::Rollout::ByHand => {
                bail!("its pods stay as they are until each is deleted (OnDelete)")
            }
            apart::Rollout::Waits => sleep(Duration::from_secs(2)).await,
        }
    }
}

pub async fn check(client: &Client) -> Result<()> {
    let all: Vec<String> = left(client).await?.iter().map(full_name).collect();
    ensure!(
        all.is_empty(),
        "these would go to a build node, and wait there for ever: {}",
        all.join(" ")
    );
    println!("every DaemonSet leaves the build nodes out");
    Ok(())
}

pub async fn label(client: &Client, prefix: &str, name: &str, words: &[String]) -> Result<()> {
    ensure!(
        name.starts_with(prefix),
        "{name} doesn't start with {prefix}, so the walls don't hold it"
    );
    let bindings = Api::<ValidatingAdmissionPolicyBinding>::all(client.clone());
    let policies = Api::<ValidatingAdmissionPolicy>::all(client.clone());
    let mut namespaces = vec![];
    for policy in ["botq-nodes-take-jobs", "botq-nodes-write-their-own"] {
        let there = bindings.get_opt(policy).await?.is_some();
        let walls = policies.get_opt(policy).await?.filter(|_| there);
        let walls = walls.with_context(|| format!("the walls aren't there: {policy}"))?;
        let mut variables = walls.spec.iter().flat_map(|s| s.variables.iter().flatten());
        namespaces = variables
            .find(|v| v.name == "takes")
            .and_then(|v| walls::taken(&v.expression, name))
            .with_context(|| format!("{name} isn't on the walls' list"))?;
    }
    check(client).await?;

    // Who has one can ask for a login under any node's name, and root on the node can read its own. Only
    // their names are asked for.
    let secrets = Api::<Secret>::namespaced(client.clone(), "kube-system");
    let tokens = ListParams::default().fields("type=bootstrap.kubernetes.io/token");
    let tokens = secrets.list_metadata(&tokens).await;
    let tokens = tokens.context("whether a join token is left isn't known")?;
    let ids = tokens
        .iter()
        .map(|t| t.name_any().replace("bootstrap-token-", ""));
    let ids: Vec<String> = ids.collect();
    ensure!(
        ids.is_empty(),
        "a join token is still good: kubeadm token delete {}",
        ids.join(" ")
    );

    let nodes = Api::<Node>::all(client.clone());
    let names = Names::default();
    let node = nodes.get_opt(name).await?.filter(apart::has_taint);
    let node =
        node.with_context(|| format!("{name} isn't there, or has no taint {}", names.taint))?;
    let labels = json!({"metadata": {"labels": apart::labels(node.labels(), words, &namespaces)}});
    nodes
        .patch(name, &PatchParams::default(), &Patch::Merge(labels))
        .await?;

    let pending = ListParams::default().fields("status.phase=Pending");
    let pods = Api::<Pod>::all(client.clone()).list(&pending).await?;
    for pod in pods.iter().filter(|p| apart::waits_for_ever(p, name)) {
        let api = Api::<Pod>::namespaced(client.clone(), &pod.namespace().unwrap_or_default());
        api.delete(&pod.name_any(), &DeleteParams::default())
            .await?;
    }
    println!(
        "{name} has its label: {}",
        [&["builds".into()], words, &namespaces[..]]
            .concat()
            .join(" ")
    );
    Ok(())
}
