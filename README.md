# botq

A service for one-shot jobs in a Kubernetes cluster. Somebody asks for a job, with a commit that they push or without
one. It runs on a node that has room, in a pod of its own, and leaves a log, an exit code and perhaps files.

**What a job is, botq doesn't know.** An operator says where jobs can run and within which limits; a repository, or a
call, says what runs there: [the forms for both](./botq-contract/FORMS.md).

**Not ready for use: so far there is only the library** [`botq-contract/`](./botq-contract), and nothing runs a job yet.
It has what botq's parts agree on: the forms, what a client and the API say to each other, and a job's pod.
[CONTRACT.md](./botq-contract/CONTRACT.md) says it in words. The program in a job's pod comes next, and then the API.

`make check` runs the formatter, clippy and the tests.
