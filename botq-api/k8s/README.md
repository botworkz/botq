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
  An environment with `mounts` also needs support for image volumes. This has been tested with Kubernetes 1.36 and
  containerd 2.4, in pods with `hostUsers: false` and the runtime `kvm`. The mounted files belong to root, so a job with
  uid 1000 can read only files that are world-readable (0644). Earlier versions of Kubernetes may need the feature gate
  `ImageVolume`.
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
     - `lookers`: read-only clients, such as a dashboard. Each needs a listener and a socket in `envoy.yaml`, like any
       other client. **A read-only client can see the commands and logs of all clients' jobs,** except hidden ones. Give
       this access only to those who may read all of that.
     - `hidden`: clients whose jobs are hidden from other clients and from read-only clients. This is decided when a job
       is queued, and later changes don't affect it. Others can still see that an unfinished job exists, with its size,
       times and node.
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

**When you update the API, apply the manifests in `base` first.** The API creates Jobs suspended and releases them with
`patch`. Without that permission, no job starts.

The Service `api` has port 443, inside the cluster. A client gets to it by its own name, `alice.botq.example`, which
has to be in the TLS handshake.

**To see that the walls hold,** queue a job whose commit tries to get to the API server, to another pod, to a build node's
port 10250 and to a cloud's metadata at 169.254.169.254. None may get there.

## The order in which jobs start

Each namespace has its own queue, and its jobs start in the order in which they were queued. The oldest job starts as
soon as the namespace's `ResourceQuota` has room for it. Later jobs wait until then, even if they would fit. A job that
needs more than the whole quota doesn't block others. **Without a quota, this order isn't enforced:** all jobs go to the
scheduler immediately, and if the nodes are full, a small job can start before an older, large one. `example/vm` has a
quota. It shouldn't exceed what the nodes have.

## An environment with its own nodes or quota

By default, jobs run in the namespace `botq-jobs`, on any build node that meets their requirements. An environment with
`apart: true` has its own namespace instead, `botq-NAME`, with the same rules for its pods. Use this to give large jobs,
such as those that start VMs, their own nodes and quota. For each such environment:

1. Copy `example/vm` to a directory with the environment's name. Change the name in the two files that contain it, set
   your limits in `quota.yaml`, and add the directory to the `resources` in your `kustomization.yaml`. **The namespace
   must have the label `botq/apart`** and must not have `botq/root`. Otherwise it accepts no pods.
2. Add the label `node-restriction.kubernetes.io/takes-botq-NAME=true` to the nodes for these jobs. If a node shouldn't
   run other jobs, remove its label `takes-botq-jobs`.

**Change `apart` only while the environment has no waiting or running jobs.** The API stops watching the previous
namespace.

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
  queue no more until it has dropped some, but files that botq can delete by itself (see below) don't count towards
  `bytes`. If a job's output has no room in the client's share, only that client's own files are deleted for it.
  **Without `bytes` one client can fill the store for all.**
- **`store.results`:** how many bytes the bucket may have in all, as the store doesn't tell. **When the store is full,
  the oldest output files of finished jobs are deleted, whichever client they belong to.** Without it, and without
  `each.bytes`, a job whose output has no room fails at once and loses it, though it ran well. Make it no more than the
  bucket's own quota.
- **Which files are deleted to make room:** first those of the same client's older jobs like the new one, at any age.
  Then the oldest, but not in the first hour after their job's end. Files that another job uses, that are still being
  sent to a sink, or that their client keeps with `botq keep` are never deleted for this. The job's record, its log and
  the checksums are kept. If all of that isn't enough, nothing is deleted, and the new job waits for up to half an hour.
  After that its output is lost.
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
jobs leave of them. The requests of other pods are only subtracted if `room` is set (see below). For this the API may
read the cluster's nodes, by the ClusterRole `botq-api-nodes`, which holds nothing else. Without that right, give the
list in `config.json`, and take the role and its binding out of your copy of `base/account.yaml`:

```
"nodes": [{"name": "build-1", "cpu_milli": 8000, "memory": 34359738368}]
```

### Requests of other pods

A job can wait although botq shows enough free resources, because other pods on the node have requested them. The
optional program `botq-room` in `room/` provides these numbers. Clients then see, for each node, its total size, the
share of botq's jobs, and the total requests of all other pods, for CPUs, memory and disk. Names of pods or namespaces
and the number of pods aren't shown. If there is only one other pod on a node, the total is the size of that pod.

**This needs a broad permission:** to `list` every pod in the cluster, including the commands and environment variables
of all pods. Without `room/`, no one needs this permission, and everything else works as before. `botq-room` is
therefore separate from botq's API:

- It has its own namespace, `node-room`. **Anyone who can start a pod in it, or `exec` into one, can list every pod.**
- It has only three permissions in the cluster: list pods, read the build nodes that you name, and update the ConfigMap
  `room` in its own namespace.
- It accepts no connections. **Its outgoing access is broader than necessary:** the network policy allows any address on
  the ports 443 and 6443, because a NetworkPolicy can't refer to the API server by name. If you know the server's
  address, or your network plugin can select it (Cilium: `toEntities: [kube-apiserver]`), allow only that in your copy.
- botq's API can only read that ConfigMap.

To set it up, build the image `botq-room` with its Dockerfile, and add this to your copy of
`example/kustomization.yaml`:

```
resources:
- ../room
configMapGenerator:
- name: config
  namespace: node-room
  files: [config.json=room.json]
# The same files as for the API. They determine the namespaces of botq's jobs.
- name: environments
  namespace: node-room
  files: [environments/plain.yaml]
images:
- name: ghcr.io/botworkz/botq/botq-room
  digest: sha256:...
```

`room.json` lists the build nodes: `{"nodes": ["build-1"]}`. No other nodes are read. List the same nodes in the role
`node-room-nodes` in `room/rights.yaml`. In the API's `config.json`, add `"room": "node-room"`. If the totals are
missing or older than a minute, clients are told that the usage of other pods isn't known.

## A sink for output files

botq keeps output files for some days. A sink is an optional service that keeps them for longer. It has its own
credentials for the storage, which neither botq's API nor a job ever has. A job selects a sink with
[`to`](../../botq-contract/FORMS.md#sending-output-files-to-a-sink). `sink/` has the manifests for
[`botq-sink-s3`](../../botq-sink-s3), which keeps files in a bucket of an S3 store. Each file is stored once, by its
checksum, with a record of who made it. For files in a container registry, there is
[`botq-sink-registry`](../../botq-sink-registry), without manifests.

To set up `botq-sink-s3`, build its image from its Dockerfile. Then:

1. Create a bucket that nothing else uses, with a key that can read and write only this bucket. **Set a quota, and
   lifecycle rules** that delete files some days after they were written, and incomplete uploads after one day.
2. Create the namespace, and a Secret with the bucket's key. The file has the key in one line, `ID SECRET`:

   ```
   kubectl create namespace sink-s3
   kubectl -n sink-s3 create secret generic store --from-file=key=FILE
   ```

3. In your copy of `example`, allow the sink to connect to botq's store and to the store with the bucket. `sink/` only
   allows DNS, so without this policy no file can be sent. Save it as `sink.yaml`, with your own namespaces and ports:

   ```
   apiVersion: networking.k8s.io/v1
   kind: NetworkPolicy
   metadata: {name: stores, namespace: sink-s3}
   spec:
     podSelector: {matchLabels: {app: sink}}
     policyTypes: [Egress]
     egress:
     - to:
       - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: store}}
       ports: [{port: 9000, protocol: TCP}]
     - to:
       - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: garage}}
       ports: [{port: 3900, protocol: TCP}]
   ```

   If the store of the bucket has network policies, it has to accept these connections as well.
4. Add this to `example/kustomization.yaml`:

   ```
   resources:
   - ../sink
   - sink.yaml
   configMapGenerator:
   - name: config
     namespace: sink-s3
     files: [config.json=sink.json]
   images:
   - name: ghcr.io/botworkz/botq/botq-sink-s3
     digest: sha256:...
   ```

   [The sink's README](../../botq-sink-s3) describes `sink.json`.
5. Add the sink to the API's `config.json`. Set `to` to make it the default for jobs that don't select a sink:

   ```
   "sinks": {"garage": {"address": "http://sink.sink-s3.svc.cluster.local:8080", "usual_most": 1073741824}},
   "to": "garage"
   ```

**Anyone who can connect to the sink's port can act as any client,** because the sink has no authentication: they can
send files, and get files by checksum, including those of hidden clients. The network policy only lets botq's API
connect.

**A client that may use a sink that gives files back can get every file in it whose checksum it knows,** except files
that only hidden clients made. Read-only clients can see the checksums of output files.

A sink of your own needs a network policy in the namespace `botq` too, which lets the API connect to it. The policies in
`base` only allow DNS and the ports 443 and 6443.

## The names that both sides have

Those that can be changed are in `config.json` under `names`. Change them there and in the other places together.

| What | Name | `names` | Also in |
|---|---|---|---|
| A build node's label | `node-restriction.kubernetes.io/botq-role`, its value always `builds` | `role` | the nodes, `base/jobs.yaml` |
| The label of a node that takes a namespace's jobs | `node-restriction.kubernetes.io/takes-NAMESPACE`, its value always `true` | it can't be changed | the nodes |
| The taint that keeps others off it | `botq/builds` | `taint` | the nodes, `base/jobs.yaml` |
| The prefix of the Jobs' labels | `botq.builds` | `labels` | nowhere |
| When a job's image is pulled. Mounted images always use `IfNotPresent` | `IfNotPresent` | `pull` | nowhere |
| The jobs' namespace | `botq-jobs`, and `botq-NAME` for an environment with `apart` or one that loosens `root` | fixed | `base`, your copies of `example/vm` and `example/image` |
| The runtime with `/dev/kvm` | `botq-kvm`, by the handler `kvm` | fixed | `base`, the nodes |
| The bucket | `botq-results` | fixed | the store |
| The sockets | `/run/doors/CLIENT.sock` | fixed | `base/api.yaml`, `envoy.yaml` |
