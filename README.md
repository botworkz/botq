# botq

A service for one-shot jobs in a Kubernetes cluster. Somebody asks for a job, with a commit that they push or without
one. It runs on a node that has room, in a pod of its own, and leaves a log, an exit code and perhaps files.

**What a job is, botq doesn't know.** An operator says where jobs can run and within which limits; a repository, or a
call, says what runs there: [the forms for both](./botq-contract/FORMS.md).

**Not ready for use: the API that takes the calls and makes the pods comes next.** So far there are:

- **[`botq-job/`](./botq-job)**: the program in a job's pod. It gets the job's files, runs its command within its
  limits, and gives back the log and what the job made.
- **[`botq-contract/`](./botq-contract)**: a library with what botq's parts agree on: the forms, what a client and the
  API say to each other, and a job's pod. [CONTRACT.md](./botq-contract/CONTRACT.md) says it in words.

`make check` runs the formatter, clippy and the tests. One test needs a machine that gives a user namespaces of its own,
and is ignored if it isn't asked for: `cargo test -- --include-ignored`.
