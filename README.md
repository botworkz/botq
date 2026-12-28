# botq

A service for one-shot jobs in a Kubernetes cluster. Somebody asks for a job, with a commit that they push or without
one. It runs on a node that has room, in a pod of its own, and leaves a log, an exit code and perhaps files.

**What a job is, botq doesn't know.** An operator says where jobs can run and within which limits; a repository, or a
call, says what runs there: [the forms for both](./botq-contract/FORMS.md).

**Not ready for use: so far only those forms are here,** in the library [`botq-contract/`](./botq-contract), with their
checks. Nothing runs a job yet. What the texts call the API, which takes the calls and starts the jobs, comes next.

`make check` runs the formatter, clippy and the tests.
