# What the parts of botq agree on

`botq-contract` is a library that botq's API, its job program and its client share, not a program: the names,
the types and the pod's form that all three have to agree on. This page says them in words, and the code wins over it.

**botq runs one-shot jobs on a Kubernetes cluster.** A client asks for one, with a commit that it has pushed or without.
The job runs in a pod of its own, and leaves its log, how it ended and the files that it made. What a job is, a
repository or the call says, and an environment has its limits: [FORMS.md](./FORMS.md).

```
client -> API -> a job's pod, with the job program, `botq-job`, in it
           \-> an S3 store, which has what is left of each job
```

## What a client may ask: `door.rs`

A client pushes with git, or sends one request: a line of JSON, answered by a line of JSON.

- **Each request has its version,** and the API takes its own and the one before. So the API is updated first, and a
  client may be a release behind. What is new in a request has a default; what is new in an answer, a client passes
  over. A new kind, state or answer goes only to who asked in the version that has it.
- **Who calls isn't said in a request.** The API knows it by the way that the connection came.
- **A client sees its own jobs alone.** Of another's it is shown the name and the issue in `list`, and for the rest it
  is told that there is no such job.

## A job, from its commit to its files

1. **The client pushes** the commit into a repository that it has to itself, if the job needs one, and asks for the job
   with `queue`. The API reads a job that is only named from the commit's `botq.yaml`, and holds either to its
   environment. The record has the whole job as it runs, and `status` shows it to its owner.
2. **The API makes a Kubernetes Job** by `pod::job`. Until a node has room for it, it waits as a pending pod.
3. **The API gives the pod its files,** by `botq-job put`: what the job is (`Work`), the commit's files, and what
   earlier jobs made that this one uses. They go as one parcel (`parcel.rs`), and one that is cut off starts nothing.
4. **`botq-job` runs the command** that the API says, in the commit's files. What a job finds:

   | In `/work` | What |
   |---|---|
   | `ask.json` | in a closed environment: what was asked, the way and the fields' values. They are nowhere else |
   | `tree` | the commit's files, if there is a commit; the command starts there |
   | `uses/NAME` | the files of an earlier job, by its name in `uses`, or by the field of `ask` that names it |
   | `out` | empty; what is in there at the end is what the job made. The API keeps what it asked for by its own `out` |

   Its environment is the image's, with `BOTQ_CPUS`, `BOTQ_MEMORY_MIB` and `BOTQ_DISK_MIB` for what it has.
5. **`botq-job` ends it,** also when its time is over or it has written more than it asked for. Then it ends every
   other process in the pod, and writes how the job ended (`End`).
6. **The API waits** by `botq-job wait`, has the log and the files by `take`, writes them to the store, and removes
   the pod after `leave`. While a job runs, its log comes from `botq-job log`.

**A job's code is a stranger's, and so is all that comes out of its pod:**

- **How a job ended is the program's word, not the job's.** The program takes away whatever the job put in the place of
  that answer, and changes its own name to `job-ended`, which no other process can do for it. It is root's in the image,
  with mode 0711, so the job can't look into what the API starts there, and it doesn't start where the job could read
  it. **That holds where the job isn't root in its pod.** One that is can forge its own log and end, and nobody else's.
- The API checks each file's name by `store::is_path`, and counts the bytes as they come, up to the job's disk.

## The pod: `pod.rs`

- One container, which runs as uid 1000 in a user namespace of its own, with no capabilities, no service account's token
  and a root that is read-only. It has `/dev/kvm`, by the runtime class `botq-kvm`, where its environment loosens that.
- **Where the environment loosens `root`, the program is root,** of the pod's own user namespace alone, with
  `pod::CAPABILITIES` in it and `/run` to write in. That is what it takes to build container images. Two things hold
  it that an operator puts on the node: a seccomp list, `botq/NAME.json`, and an AppArmor profile, `botq-NAME`. Its jobs
  run in a namespace of their own, `botq-NAME`, and not in `botq-jobs`: so the cluster's rule for all other jobs has no
  exception in it.
- **It asks for a node that takes jobs of its namespace,** `pod::takes`, and that has a label for each word in the
  environment's `needs`, `pod::need`.
- **`/work` is the one place to write**, with `/tmp` in it. It has `BESIDE` more than the job asked for, so that one
  that is over its disk can be ended and its log kept. What the job has there is counted every second or so, so it can
  be over for a moment. The log keeps the first `LOG_MOST`.
- **One image,** named by its digest, with `/usr/local/bin/botq-job` and what the command needs. **The program takes
  nothing from it:** it is static, unpacks the commit itself, and reads nothing of its own from the environment, which
  an image can set.
- **Its environment has what the operator gives, and nothing else:** `APT_PROXY`.
- **What a job reaches on the network is the cluster's to say.** Nothing here holds it: without a wall of the
  cluster's own, a job gets to all that a pod can. [The cluster files](../botq-api/k8s) have a NetworkPolicy for it.
- What the cluster calls its labels, its taint and its `imagePullPolicy` is configuration: `Names`.

## The store: `store.rs`

| Name in the bucket `botq-results` | What |
|---|---|
| `jobs/ID/tree/OWNER/REQUEST/COMMIT.tar` | the commit's files, from the queueing until the job has them |
| `jobs/ID/log`, `jobs/ID/made/PATH` | the log, and each file that the job made |
| `jobs/ID/record.json` | `Record`, written last |

The bucket's own rule removes them some days after they were written, whether the API is there or not.
