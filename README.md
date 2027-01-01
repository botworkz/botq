# botq

A service for one-shot jobs in a Kubernetes cluster. Somebody asks for a job, with a commit that they push or without
one. It runs on a node that has room, in a pod of its own, and leaves a log, an exit code and perhaps files.

**What a job is, botq doesn't know.** An operator says where jobs can run and within which limits; a repository, or a
call, says what runs there: [the forms for both](./botq-contract/FORMS.md).

**Not ready for use: no image is published yet.** So far there are:

- **[`botq-api/`](./botq-api)**: the API. It takes the clients' calls and commits, makes each job's pod, and keeps the
  job's log and files in an S3 store. Jobs start in order, with a queue for each namespace. Clients can be read-only, or
  have their jobs hidden from others. [How it's installed](./botq-api/k8s/README.md).
- **[`botq-job/`](./botq-job)**: the program in a job's pod. It gets the job's files, runs its command within its
  limits, and gives back the log and what the job made.
- **[`botq-node/`](./botq-node)**: the program that makes a machine a node for jobs, with a fence round them, and
  holds that node down in the cluster.
- **[`botq-client/`](./botq-client)**: `botq`, the command that asks for a job, waits for it and shows how it went,
  and the library that it is made of, for other clients.
- **[`botq-contract/`](./botq-contract)**: a library with what botq's parts agree on: the forms, what a client and the
  API say to each other, and a job's pod. It also has the interface of a sink: an optional service that keeps output
  files for longer. [CONTRACT.md](./botq-contract/CONTRACT.md) says it in words.
- **[`botq-sink-s3/`](./botq-sink-s3)**: optional, a sink that keeps output files in an S3 bucket.
- **[`botq-sink-registry/`](./botq-sink-registry)**: optional, a sink that stores output files as images in a container
  registry, so that later jobs can mount them.
- **[`botq-room/`](./botq-room)**: optional, shows how much
  [other pods request](./botq-api/k8s/README.md#requests-of-other-pods) on the build nodes.
- **[`botq-ended/`](./botq-ended)**: optional, runs a command for each finished job, for example to set a commit status.
- **[`botq-mains/`](./botq-mains)**: optional, builds, tests and publishes the images that a repository's main branch
  needs.
- **[`environments/image`](./environments/image)**: an environment for an operator to copy, whose jobs build container
  images. [How it's set up](./botq-api/k8s/README.md#an-environment-whose-jobs-are-root).

Except for `botq-node`, `botq-ended` and the library, each of these has a Dockerfile, built from the top directory. The
environment's image takes the job program's:

```
docker build -f botq-api/Dockerfile -t botq-api .
docker build -f botq-job/Dockerfile -t botq-job .
docker build --build-arg JOB=botq-job -t botq-image environments/image
```

`make check` runs the formatter, clippy, the tests, and the checks of the scripts in `environments`. One test needs a
machine that gives a user namespaces of its own, and is ignored if it isn't asked for:
`cargo test -- --include-ignored`.
