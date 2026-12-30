# Environments and jobs

botq runs one-shot jobs and knows nothing of what they do. Three parts say what one is:

- **The service** has environments: where a job can run, and every limit. The operator writes them, and only they are
  configured beforehand.
- **A repository** has a file `botq.yaml` at its top, with jobs under names.
- **A call** names one of those, or is a whole job itself, for which it needs no repository. The form is the same.

What a repository or a call says is never trusted: it chooses what the environment offers, or it is refused. The forms
are in [`environment.rs`](./src/environment.rs) and [`job.rs`](./src/job.rs).

## An environment

```yaml
botq: 1                     # the version of this form
name: rust
says: A commit's own programs, with Rust
needs: []                   # what a node must have
image: registry.example/rust@sha256:1111111111111111111111111111111111111111111111111111111111111111
images: [registry.example/tools/]
size:
  usual: {cpu: 2, memory: 4Gi, disk: 10Gi, minutes: 30}     # for what a job doesn't say
  most: {cpu: 4, memory: 8Gi, disk: 40Gi, minutes: 120}
out: {files: 100, most: 10Gi}                               # the most that a job may leave
exits: {101: a test failed}                                 # for people
```

- **`needs`** has words that botq only compares, with labels of the nodes. `kvm` has to be there if that is loosened, and
  `role` is botq's own.
- **`image`** is for a job that names none.
- **`images`** has the registries whose images a job may name, or parts of one. Each has its host and ends in `/`, and
  an image's name has to begin with the whole of it. **List only places whose content is yours:** the node pulls such an
  image with the login that it has, outside of the job's walls, and nothing counts how large it gets there.
- **`mounts`** lists places in the same way, for images that a job may mount with `uses`. The notes on `images` apply
  here too. This needs a Kubernetes version and a container runtime that support image volumes.
- **`loosens`** says what this one's walls let through: `kvm`, `root` or `network`. `kvm` alone may be had by any
  command.
- **`to`** controls where output files are sent: `{usual: SINK, may: [SINK]}`. `usual` is the default for its jobs, a
  sink or `none`. `may` lists other sinks that a job can choose. Without `to`, a job can choose any sink that its client
  may use, and the default is the one in the API's configuration.
- **`apart: true`** runs its jobs in a separate namespace, so that they can have their own quota and nodes. An
  environment that loosens `root` always has one.

**With `root` or `network` it has to be `closed`, and with `root` to have a `file`.** `network` is not possible yet. In
a closed one the operator says what runs, and a job only gives values for fields. The program finds them in a file,
`ask.json`, and nothing is put together from text:

```yaml
botq: 1
name: image
says: An image from a Dockerfile
loosens: [root]
image: registry.example/build@sha256:2222222222222222222222222222222222222222222222222222222222222222
size:
  usual: {cpu: 2, memory: 4Gi, disk: 20Gi, minutes: 30}
  most: {cpu: 4, memory: 8Gi, disk: 40Gi, minutes: 120}
out: {files: 1, most: 10Gi}
closed:
  run: [/usr/local/bin/build]
  file: image.tar                                           # a job that doesn't leave it has failed
  ask:
    commit:                                                 # a job names one of these ways
      source: pushed                                        # it needs a commit; without this it takes none
      fields:
        path: {is: path}
        target: {is: word, optional: true}
    text:
      fields:
        dockerfile: {is: text, most: 64Ki}
```

## A job

```yaml
botq: 1
jobs:
  test: {where: rust, run: [cargo, test, --locked]}
  book:
    where: rust
    image: {registry: "registry.example/tools/book@sha256:3333333333333333333333333333333333333333333333333333333333333333"}
    run: [make, book]
    size: {minutes: 60}
    out: {files: 20, most: 1Gi}
  image:
    where: image
    ask: {way: commit, fields: {path: Dockerfile}}
```

- **`run`** is a program and its arguments. No shell reads them, and an image's own entrypoint is never used.
- **`out`** is either `files`, how many it may leave, or `file`, the one that it has to. Without it only the log is
  kept.
- **`to`**, in `out`, selects where the output files are sent once the job has succeeded: a sink's name, a sink's name
  with values for its fields, or `none`. In a closed environment, `out` can contain only `to`.
- **`uses`** gives the job existing files. Each entry has a name, here `disk`:
  - `{disk: {job: 40}}`: all output files of an earlier job of the same client, in `uses/disk/`. This is only possible
    in a call, because job numbers have no meaning in a commit.
  - `{disk: {sha256: SUM, from: garage}}`: one file from a sink, made by any client, also in `uses/disk/`. This is
    possible in `botq.yaml` too, because a checksum is valid everywhere.
  - `{disk: {image: registry.example/disks/base@sha256:...}}`: an image, mounted read-only at `/images/disk/`. It must
    come from a place in the environment's `mounts`. It doesn't count towards the job's disk. The node pulls the image
    and caches it for later jobs, so use this for large files. This is possible in `botq.yaml` too.
- **In a closed environment** a job says `ask`, and optionally `size` and `out` with only `to`, and nothing else.

A call says `"job": "test"`, or `"job": {"where": ..., "run": [...]}`. **It never names one and changes it:** then the
name would say nothing of what ran.

**In both files** a word that isn't known is an error, as is one that is missing or stands twice. There are no anchors
and aliases, and `botq.yaml` has 64 KiB at the most.

## Sending output files to a sink

botq keeps output files for some days. To keep them for longer, they can be sent to a sink: a separate service that the
operator runs, one for each storage location ([the interface](./CONTRACT.md#a-sink-sinkrs)). Two are included:
[`botq-sink-s3`](../botq-sink-s3) and [`botq-sink-registry`](../botq-sink-registry). The sinks are listed in the API's
configuration:

```json
"to": "garage",
"sinks": {
  "garage": {"address": "http://sink.sink-s3.svc.cluster.local:8080", "usual_most": 1073741824},
  "registry": {"address": "http://sink.sink-registry.svc.cluster.local:8080", "clients": ["alice"]}
}
```

`to` is the default sink, for jobs where neither the job nor its environment sets one. `clients` limits a sink to
certain clients. Without it, all clients can use the sink. `usual_most` is the maximum size in bytes of a file that is
sent by default. A job can send larger files if it names the sink.

```yaml
botq: 1
jobs:
  disk: {where: rust, run: [make, disk], out: {file: disk.qcow2}}                             # the default sink
  tried: {where: rust, run: [make, disk], out: {file: disk.qcow2, to: none}}                  # not sent
  kept: {where: rust, run: [make, disk], out: {file: disk.qcow2, to: garage}}                 # a certain sink
  mounted: {where: rust, run: [make, disk], out: {file: disk.qcow2, to: {registry: {as: disk}}}}  # with a field
```

**Another job can use the file by its checksum.** This works for all clients that may use the sink, also in `botq.yaml`:

```yaml
botq: 1
jobs:
  try:
    where: rust
    run: [./try, /work/uses/disk/disk.qcow2]
    uses:
      disk:
        sha256: 0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
        from: garage          # default: the sink in `to` in the configuration
        path: disk.qcow2      # the file's name for the job; default: `file`
```

The file must be in the sink when the job is queued. Its size is added to the disk that the job requested. **A checksum
shows that the file is the same one, not that it can be trusted.** Not every sink can give files back.

**Output files of a hidden client are only sent if the job names a sink,** because other users of that sink may be able
to read them there. `botq wait ID --sent` also waits until the files have been sent, and `botq files ID` shows where
each file is.

## The fields of a closed environment

| `is` | What it takes | May have |
|---|---|---|
| `path` | inside the job's files, with no `..`; `.` is the top | |
| `commit` | 40 hex digits | |
| `https` | a URL with no login in it, which nobody opens but the job | |
| `word` | letters, digits, `.`, `_` and `-`, a letter or a digit first | `most`, 100 bytes at most |
| `number` | a whole one, not below zero | `least`, `most` |
| `choice` | one of the words in `of` | `of`, which it needs |
| `text` | anything but a zero byte | `most`, which it needs, 64Ki at most |
| `list` | up to `most` texts, 256 at most, each of 4096 bytes at most | `most` |
| `job` | the number of an earlier job of the same client, which has succeeded | |

Each may be `optional`. What these can't say, the program checks as it starts. A whole job has 128 KiB at most, as JSON.

**A field that is a `job`** gives the job what that earlier one made, as `uses` does where a job says its own command.
The files are in `uses/FIELD/`. A `path` beside it means one of them only if the program takes it so. A way has 8 such
fields at most, and only a call can use them, as a number means nothing in a commit.

For example, a job can run a command in an image that an earlier job built. The program for this is
[`environments/image/run-in`](../environments/image/run-in). There is no ready-made environment for it yet. An operator
can write a closed one that loosens `root`, uses the image of `environments/image`, and has this way:

```
closed:
  run: [/usr/local/bin/run-in]
  file: ended.json
  ask:
    job:
      fields:
        image: {is: job}                      # the job that built the image
        path: {is: path, optional: true}      # its archive in uses/image/; default: image.tar
        command: {is: list, most: 16}
```

The job succeeds if the command exits with 0. The command runs with the image's user, working directory and variables,
but without its entrypoint, so success doesn't show that the image itself starts. Any earlier job of the same client can
be named, so check the digest in `ended.json` to see which image was used.

## Not here yet

What was only just built, and that nobody has configured, is to run as well:

- **Files that a command makes in an image from an earlier job** will be kept, such as a test's report.
- **An image that comes with the call** will be another, for one that was built elsewhere.

A virtual machine that was just built is a file, so `uses` has it already. To start it a job needs an environment that
loosens `kvm`.
