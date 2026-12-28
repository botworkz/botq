# botq in a cluster

**For your own code only.** A job runs whatever its commit says, and may have `/dev/kvm`. What holds it is in part
yours to set up, below, and hasn't been tried against strangers.

**Nothing but jobs on the build nodes, and best a cluster of their own.** A job that gets out of its pod has its node,
and with it the kubelet's login. Nothing in `base` holds that login: it can do what Kubernetes lets any node do, such as
read the Secrets of the pods that are on it, and ask the API server for as much as it likes. So put no pod with a Secret
there, and nothing into the cluster that a lost node may not reach.

`base` is the same everywhere. `example` is what you say of your own: copy it, and change every name and every sum of
zeros. Two namespaces are made, `botq` for the API, with an Envoy that knows its clients by their certificates, and
`botq-jobs` for the jobs, where nothing else may be.

## What the cluster has to have

The API checks none of this.

- **Kubernetes 1.33 or later,** on nodes that can give pods users of their own: all pods here have `hostUsers: false`.
- **Build nodes,** with `/dev/kvm` where an environment loosens that, each with the label and the taint below.
- **A runtime handler `kvm`** on them: the usual one, which also gives the container `/dev/kvm`, for uid 1000 to read
  and write. The RuntimeClass is in `base`; without its handler no job starts.
- **A network plugin that enforces NetworkPolicy,** also for pods on the build nodes. Without one a job reaches all that
  a pod can.
- **A wall between the jobs and the build nodes' own ports,** such as the kubelet's: many plugins let a pod get to its
  own node whatever a NetworkPolicy says. The same goes for addresses of yours that aren't private ones: `base` keeps
  the jobs from the private ranges alone. Port 53 is open to any address, a private one included (a node's resolver is
  often private), so by the NetworkPolicy alone a job reaches whatever answers on 53 on its node or any other address;
  `botq-node`'s fence, not the policy, narrows that to the node's own resolvers.
- **`podPidsLimit` in the build nodes' kubelets,** as a pod can't say it: else one job can take all of a node's
  processes.
- **Local disk that the kubelet counts,** as a job's limit of `ephemeral-storage` is only held there.

And an S3 store:

- **A bucket `botq-results` for this installation alone.** The name is fixed, and two that share a store take each
  other's jobs for their own.
- **A rule on the bucket that removes files under `jobs/`** after at least as many days as `times.kept_days`. Without it
  they stay for good.
- **At an address that is only used inside the cluster:** the API speaks plain http to it and nothing else.

## Installing it

1. Build the images `botq-api` and `botq-job` by their Dockerfiles, and push them where the cluster gets them.
   `botq-job`'s has the job program alone, for the images that jobs run in: each takes it from there, as its Dockerfile
   says. Those images are yours.
2. Give the build nodes their label and taint:

   ```
   kubectl label node NODE node-restriction.kubernetes.io/botq-role=builds
   kubectl label node NODE node-restriction.kubernetes.io/takes-botq-jobs=true
   kubectl taint node NODE botq/builds=:NoSchedule
   ```

   A word in an environment's `needs` is one more label, `node-restriction.kubernetes.io/botq-WORD=true`.

3. In your copy of `example`:
   - `config.json`: the clients, the repositories that they may push, the largest job, what each client may have, and the
     store. All that it may have is in [`config.rs`](../src/config.rs).
   - `environments/`: where jobs can run, a file for each, by its name: [FORMS.md](../../botq-contract/FORMS.md). One that
     is wrong is turned off, and the API's log says why.
   - `envoy.yaml`: for each client its name and the sum of its certificate, which may be one that it signed itself:
     `openssl x509 -in alice.crt -outform der | sha256sum`
   - `store.yaml`: where the store is.
   - `kustomization.yaml`: the API's image.
4. Make the namespaces and the two Secrets. `tls` has the certificate that the clients see, for all their names. `store`
   has one file, `key`, with the store's key in one line, `ID SECRET`:

   ```
   kubectl apply -f base/namespaces.yaml
   kubectl -n botq create secret tls tls --cert=botq.crt --key=botq.key
   kubectl -n botq create secret generic store --from-file=key=FILE
   ```

5. `kubectl apply -k example`, and `kubectl -n botq rollout status deployment/api`.

The Service `api` has port 443, inside the cluster. A client gets to it by its own name, `alice.botq.example`, which
has to be in the TLS handshake.

**To see that the walls hold,** queue a job whose commit tries to get to the API server, to another pod, to a build node's
port 10250 and to a cloud's metadata at 169.254.169.254. None may get there.

## An environment whose jobs are root

One that says `loosens: [root]`, to build container images for instance, has jobs that are root of their pod's own users.
They run in a namespace of their own, `botq-NAME`. For each such environment:

1. Copy `example/image` under the environment's name, with that name in both files, and put the directory among the
   `resources` of your `kustomization.yaml`. **The label `botq/root` has to be there:** the cluster's rules for such pods
   go by it, and a namespace `botq-NAME` without it takes no pod at all.
2. On each node that is to take them, put the seccomp list at `seccomp/botq/NAME.json` in the kubelet's directory, and
   load an AppArmor profile named `botq-NAME`. A pod doesn't start where one is missing.
3. Give those nodes the label `node-restriction.kubernetes.io/takes-botq-NAME=true`.

**Any other namespace whose name begins with `botq-` takes no pod either.** Give your own another name.

**[`environments/image`](../../environments/image) is one that builds container images:** its form, the Dockerfile of
the image that its jobs run in, and the two lists for step 2, `seccomp.json` and `apparmor.conf`.

If the API finds no rights in that namespace when it starts, it turns off this environment alone, and its log says so.

## What it holds a client to

- **`each` in `config.json`:** `jobs`, how many a client may have, the ended ones with them, 500 if it isn't said; and
  `bytes`, how much all of its jobs may have in the store, logs and the commits of those that wait too. At either it can
  queue no more until it has dropped some. If what a job made has no room in the client's share, older jobs of that client
  that made the same go, or it waits for half an hour, and then what it made is lost. **Without `bytes` one client can fill
  the store for all.**
- **`store.results`:** how many bytes the bucket may have in all, as the store doesn't tell. With it a job that finds no
  room waits in the same way. Without it, and without `each.bytes`, such a job fails at once and loses what it made, though
  it ran well. Make it no more than the bucket's own quota.
- **Its pushed repositories:** 2 GiB on the API's disk, and 400 refs in each. One with 200 begins anew at the next push.
- **A push:** one at a time for each client and three in all, 10 minutes, and 512 MiB as sent. git has 96 MiB of memory
  for it, so a large file can fail once it is pushed as a change to the one before: one of some 47 MB did.
- **A commit's files:** 2 GiB, 500,000 files and directories, and 2 minutes to write them.
- **What a job leaves:** as much as it had disk, in 1999 files with 256 KiB of names. With more it fails, and none are
  kept.

**Not held:** a push of a few MB can unpack to hundreds on the API's disk, and is counted only at the next push. A job is
looked at every second or so, and can write between two looks. A file that it has deleted and still holds open counts as
far as `/proc` shows it. Room for that is one more reason to let in only those you trust.

## What a client sees of the nodes

For each build node that takes jobs now: its name, the CPUs and the memory that it has for pods, and what the running
jobs leave of them. The cluster's own pods there aren't taken off. For this the API may read the cluster's nodes, by the
ClusterRole `botq-api-nodes`, which holds nothing else. Without that right, give the list in `config.json`, and take
the role and its binding out of your copy of `base/account.yaml`:

```
"nodes": [{"name": "build-1", "cpu_milli": 8000, "memory": 34359738368}]
```

## The names that both sides have

Those that can be changed are in `config.json` under `names`. Change them there and in the other places together.

| What | Name | `names` | Also in |
|---|---|---|---|
| A build node's label | `node-restriction.kubernetes.io/botq-role`, its value always `builds` | `role` | the nodes, `base/jobs.yaml` |
| The label of a node that takes a namespace's jobs | `node-restriction.kubernetes.io/takes-NAMESPACE`, its value always `true` | it can't be changed | the nodes |
| The taint that keeps others off it | `botq/builds` | `taint` | the nodes, `base/jobs.yaml` |
| The prefix of the Jobs' labels | `botq.builds` | `labels` | nowhere |
| When a job's image is pulled | `IfNotPresent` | `pull` | nowhere |
| The jobs' namespace | `botq-jobs`, and `botq-NAME` for an environment that loosens `root` | fixed | `base`, your copy of `example/image` |
| The runtime with `/dev/kvm` | `botq-kvm`, by the handler `kvm` | fixed | `base`, the nodes |
| The bucket | `botq-results` | fixed | the store |
| The sockets | `/run/doors/CLIENT.sock` | fixed | `base/api.yaml`, `envoy.yaml` |
