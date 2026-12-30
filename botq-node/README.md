# botq-node

Makes a machine a node of a Kubernetes cluster that runs [botq](..)'s jobs, with `/dev/kvm` for
those that start VMs if the machine has it, and holds that node down in the cluster. The cluster is one that is there already.

| Command | Where | What |
|---------|-------|------|
| `up` | the machine, at each start | the [fence](#the-fence), then the [join](#joining) if there was none yet, then the kubelet |
| `fence` | the machine | the fence alone |
| `walls LIST` | where an admin's kubeconfig is | prints the [walls](#the-walls) round the build nodes' logins |
| `apart [--check \| NAMESPACE/NAME...]` | the same | what runs on every node leaves the build nodes out |
| `label NAME [WORD...]` | the same | the labels that bring jobs |

It is one binary. What the machine has to have beside it is [below](#what-it-needs).

Here are the [fence](#the-fence) round the jobs, and the [walls](#the-walls) round the machine's own login. What a job's
pod may be, no host paths, privileges or tokens, is held by [`botq-api/k8s/base`](../botq-api/k8s/base). **Without
that in the cluster too, let only your own code run here.**

## What it needs

- A cluster made by `kubeadm`. `kubeadm join` works within one minor version of Kubernetes.
- For jobs that start VMs, `/dev/kvm`: a bare server, or a VM with nested virtualisation.
- IPv4. Jobs get no IPv6.
- Nothing that puts its own pods on every node and tolerates any taint, unless it can leave this one out:
  this machine has no network plugin of the cluster's and no `kube-proxy`. `botq-node apart`, below, says
  which do, and changes them.
- On the machine, beside containerd, kubeadm and the kubelet:
  - `botq-node.service`, a unit that runs `botq-node up` at each start. The kubelet's own unit is to
    stay disabled, as `up` starts it.
  - **A drop-in by which the kubelet doesn't start without the fence,** whoever starts it. Nothing else keeps it from
    that:

    ```ini
    # /etc/systemd/system/kubelet.service.d/50-botq-node.conf
    [Service]
    ExecStartPre=/usr/sbin/iptables -C FORWARD -i botq0 -j BOTQ-FWD
    ```

  - `podPidsLimit: 4096` in the kubelet's configuration, so that no job takes all of the machine's processes.
  - The sysctls `net.ipv4.ip_forward`, `net.bridge.bridge-nf-call-iptables` and `net.bridge.bridge-nf-call-ip6tables`,
    each 1. The last two are there once the module `br_netfilter` is loaded.

## The walls

The machine runs code that nobody may have read, so it is taken for lost: root there has the kubelet's
login. These hold it down:

- **It writes about itself and its jobs alone,** with the address and the range that a list gives it, no
  labels but a kubelet's own, and nothing in other namespaces than those whose jobs the list gives it.
- **Only pods of those namespaces get to it,** and they to no other node. Nobody puts them there but the
  cluster's scheduler: not a pod that names its node, nor an account that may bind pods.
- **It has a small share of the API server,** and can't keep others from it. The build nodes have that
  share together, each with its own queues.

**What it can still read** is Kubernetes' to say, and more than its own jobs: the cluster's nodes and
services, for one.

They go in before the first machine joins, and again when the list changes:

```bash
echo "build-000 203.0.113.20 198.18.4.0/24" > nodes.list   # name, address, range of its jobs
botq-node walls nodes.list | kubectl apply -f -
botq-node apart          # kube-proxy and Cilium leave the build nodes out
botq-node apart --check  # and says which other DaemonSets don't
botq-node apart kube-flannel/kube-flannel-ds   # one of those, once you know that it may
```

- **An upgrade by `kubeadm`** writes `kube-proxy` anew, so `apart` is run again after it.
- **A Deployment that tolerates every taint,** as an operator's may, can be tried on a build node again and
  again, and is refused there each time. `apart` doesn't look for those: they need a `nodeAffinity` of
  their own, `node-restriction.kubernetes.io/botq-role` `NotIn` `builds`.

**A node takes the jobs of `botq-jobs`,** or, if namespaces come after its range in the list, of exactly those. An
environment with `apart` or one that loosens `root` has one of its own, `botq-NAME`:

```
build-000 203.0.113.20 198.18.4.0/24
build-001 203.0.113.21 198.18.5.0/24 botq-jobs botq-image
```

An environment that has a namespace of its own needs no word for that: its jobs only go where a node takes them.

**All names start with `build-`,** or with what `--prefix` says, and no other node's does. It is all that a
login is known by: the walls don't see a machine whose name starts otherwise.
Where another tool's policies hold `build-` already, choose another: both would hold the same nodes, and each
refuses what the other lets in.

**The taint and the label are fixed here,** as in
[`botq-contract`](../botq-contract). An API that is configured with others makes jobs that no build node
takes: they wait, and nothing says why.

**root on the machine can take the fence down.** So what is outside the machine has to have a firewall
too, for code that isn't yours:

| From | To | Port |
|------|----|------|
| the machine | the API server | its port, mostly 6443 |
| the machine | its resolver | 53 |
| the machine | the internet, but no address that the fence shuts | any |
| the control plane | the machine | 10250 |
| the admin | the machine | 22 |

And give the machine no role or login of the hoster's: its metadata address hands those to root.

## Joining

On the control plane, a token that is good for half an hour, and the hash of the cluster's CA:

```bash
kubeadm token create --ttl 30m --print-join-command
```

In the machine's cloud-init:

```yaml
#cloud-config
write_files:
- path: /etc/botq-node/node.conf
  content: |
    name=build-000
    api=203.0.113.10:6443
    ca-cert-hash=sha256:...
    jobs=198.18.4.0/24
    cluster=10.244.0.0/16 10.96.0.0/12
    shut=203.0.113.10 203.0.113.11 203.0.113.20
    has=kvm
- path: /etc/botq-node/token
  permissions: "0600"
  content: abcdef.0123456789abcdef
```

| Key | |
|-----|---|
| `name` | the node's name |
| `api` | the API server, as `ADDRESS:PORT` |
| `ca-cert-hash` | the hash of the cluster's CA, as `kubeadm` prints it |
| `jobs` | a range for the jobs' addresses, used nowhere else |
| `cluster` | the ranges of the cluster's pods and services |
| `shut` | the cluster's other machines, this machine's own public address, and all else that no job is to reach. `none` if there is nothing: it has to be said |
| `open` | optional: single ports at addresses that are shut otherwise, as `ADDRESS:PORT`, such as a cache |
| `has` | optional: `kvm`, if jobs here can have `/dev/kvm`. Then there is a runtime with it, and without the device no kubelet starts. Taken away later, runtime and device stay open until the machine is made anew |
| `address` | optional: the node's address, if it isn't the one it reaches the API server from. The walls' list has the same |

A hoster's user data stays readable on the machine, and the token with it, so it is a short one.
Where the machine can be handed a systemd
credential, by the name `botq-node.token`, that takes the place of the file.

The node has the taint `botq/builds` from the start. Its label, which brings the jobs, is given on the control plane, as
a node can't give itself one of these. It is refused while any join token is good: whoever has one can
ask for a login under any node's name.

```bash
kubeadm token delete abcdef
botq-node label build-000 kvm
```

After the name comes all that the node has of what environments ask for in [`needs`](../botq-contract/FORMS.md): `kvm`
if its `node.conf` says so, and any word of your own, such as `big`. Asked again with others, those are the ones
that it has. The namespaces whose jobs the node takes become labels too, by which the scheduler finds it: they come
from the list in the cluster, so `label` is asked again when a node's namespaces there have changed. **An environment that loosens `kvm` needs `kvm` too,** or its jobs also go where that runtime isn't.

If it doesn't join, `journalctl -u botq-node` says what is missing. If it has joined and doesn't show up in
`kubectl get nodes`, `journalctl -u kubelet` says what the walls refused: mostly an address that isn't the
list's.

## Removing a node

First wait for its jobs to finish. Once the node is off the list, it can no longer report their results. Then remove its
line from the list, and delete its Node:

```bash
kubectl cordon build-000
kubectl -n botq-jobs get pods -o wide             # repeat for each of its namespaces, until none is left
botq-node walls nodes.list | kubectl apply -f -   # the list may be empty
kubectl delete node build-000
```

**Keep the policies from `botq-node walls`, even if no node is left.** A node's credentials can't be revoked: its
certificate is valid until it expires, usually after a year, even if the Node has been deleted. With the policies in
place, a node that isn't on the list can't write anything, gets no jobs, and can't renew its certificate. Without them,
it could join again. Delete the policies only when the last certificate has expired, or together with the cluster.

**Until then, the machine can still read** everything that Kubernetes lets every node read. If a machine may have been
compromised, also block its access to the API server with a firewall.

## The fence

The jobs are on a bridge of their own. The rules stand before the kubelet starts, and are put up again at
each start; without them the kubelet doesn't start, by the [drop-in](#what-it-needs).
A job reaches the internet and the machine's resolver, at port 53. It doesn't reach:

- the machine, or another job;
- the API server, the cluster's pods and services, and what is in `shut`;
- any private or link-local address, with the hosters' metadata services among them.

Nothing from outside reaches a job.

With `has=kvm` there is a runtime `kvm`, the usual one with `/dev/kvm`. The cluster's name for it is `botq-kvm`, which comes with the API's
[`k8s/base`](../botq-api/k8s/base), as does what a job's pod may be.

## Its tests

`make check` asks what the tool decides. What a machine and a cluster make of it is asked by two scripts in `test`, as
root on a machine that is thrown away after. It has this tool, all that is [above](#what-it-needs), and
`/etc/botq-node/versions.env`, with the version of Kubernetes' packages as `K8S_PKG_VERSION`.

```sh
bash test/node     # the join, what a job reaches with the fence up and down, and no kubelet without it
bash test/walls    # what the machine's login may do, on the cluster that the first leaves
```
