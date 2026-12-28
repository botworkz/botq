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
- **`loosens`** says what this one's walls let through: `kvm`, `root` or `network`. `kvm` alone may be had by any
  command.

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
- **`uses`** has what earlier jobs made: `{disk: {job: 40}}`. Only a call can say it, as a number means nothing in a
  commit.
- **In a closed environment** a job says `ask`, and `size` if it likes, and nothing else.

A call says `"job": "test"`, or `"job": {"where": ..., "run": [...]}`. **It never names one and changes it:** then the
name would say nothing of what ran.

**In both files** a word that isn't known is an error, as is one that is missing or stands twice. There are no anchors
and aliases, and `botq.yaml` has 64 KiB at the most.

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

## Not here yet

What was only just built, and that nobody has configured, is to run as well:

- **An image that an earlier job made** will be one that a job can name, so that a container is tested before it goes
  anywhere.
- **Files that a command in such an image makes** will be kept, such as a test's report.
- **An image that comes with the call** will be another, for one that was built elsewhere.
- **Where a result may go** will be for the operator to list, and for a job to choose from.

A virtual machine that was just built is a file, so `uses` has it already. To start it a job needs an environment that
loosens `kvm`.
