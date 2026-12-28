# botq-node

Makes a machine a node of a Kubernetes cluster that runs [botq](..)'s jobs, with `/dev/kvm` for
those that start VMs if the machine has it, and puts a fence round the jobs. The cluster is one that is there already.

**Not for use yet:** the walls round the machine's own login are missing. The machine runs code that nobody may have
read, and root there has the kubelet's login, with which it can do what any node of the cluster can. The walls come
next, with the command that brings a node its jobs.

| Command | Where | What |
|---------|-------|------|
| `up` | the machine, at each start | the [fence](#the-fence), then the [join](#joining) if there was none yet, then the kubelet |
| `fence` | the machine | the fence alone |

It is one binary. What the machine has to have beside it is [below](#what-it-needs).

What a job's pod may be, no host paths, privileges or tokens, is held by
[`botq-api/k8s/base`](../botq-api/k8s/base). **Without that in the cluster too, let only your own code run here.**

## What it needs

- A cluster made by `kubeadm`. `kubeadm join` works within one minor version of Kubernetes.
- For jobs that start VMs, `/dev/kvm`: a bare server, or a VM with nested virtualisation.
- IPv4. Jobs get no IPv6.
- Nothing that puts its own pods on every node and tolerates any taint, unless it can leave this one out:
  this machine has no network plugin of the cluster's and no `kube-proxy`.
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
| `address` | optional: the node's address, if it isn't the one it reaches the API server from |

A hoster's user data stays readable on the machine, and the token with it, so it is a short one.
Where the machine can be handed a systemd
credential, by the name `botq-node.token`, that takes the place of the file.

The node has the taint `botq/builds` from the start, and no label that brings it jobs.

If it doesn't join, `journalctl -u botq-node` says what is missing.

## The fence

The jobs are on a bridge of their own. The rules stand before the kubelet starts, and are put up again at
each start; without them the kubelet doesn't start, by the [drop-in](#what-it-needs).
A job reaches the internet and the machine's resolver, at port 53. It doesn't reach:

- the machine, or another job;
- the API server, the cluster's pods and services, and what is in `shut`;
- any private or link-local address, with the hosters' metadata services among them.

Nothing from outside reaches a job.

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

With `has=kvm` there is a runtime `kvm`, the usual one with `/dev/kvm`. The cluster's name for it is `botq-kvm`, which comes with the API's
[`k8s/base`](../botq-api/k8s/base), as does what a job's pod may be.

## Its tests

`make check` asks what the tool decides. What a machine makes of it is asked by a script in `test`, as
root on a machine that is thrown away after. It has this tool, all that is [above](#what-it-needs), and
`/etc/botq-node/versions.env`, with the version of Kubernetes' packages as `K8S_PKG_VERSION`.

```sh
bash test/node     # the join, what a job reaches with the fence up and down, and no kubelet without it
```
