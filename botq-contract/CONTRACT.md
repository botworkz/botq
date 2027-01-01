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

- **Each request has a version.** The API accepts its own version and at least the previous one, currently versions 1 to
  4. Update the API first: a client may be a release behind. New fields in a request have defaults, and clients ignore
  unknown fields in an answer. A new request type, state or answer is only sent to clients that use a version with it.
  Version 2 adds `to` in a job's `out`, `sent` in `wait`, and files by checksum and images in `uses`. Version 3 adds
  `files` in `drop`, and version 4 adds `keep`. Clients of version 1 can't parse a job with such a `to` or `uses`, so
  the API leaves out `ran` for these jobs when it answers them.
- **Who calls isn't said in a request.** The API knows it by the way that the connection came.
- **A client sees its own jobs alone.** Of another's it is shown the name and the issue in `list`, and for the rest it
  is told that there is no such job. For a hidden job, `list` doesn't show the name, the issue or the owner either.
- **A read-only client (`lookers` in the configuration) can see all clients' jobs, with their owners.** It can use
  `list`, `status`, `log`, `capacity` and `made`. Every other request is refused, and so is a push. For output files, it
  gets the paths, sizes and checksums, but never the contents. If sending a file failed, it doesn't see the reason.
  Hidden jobs are hidden from it as from other clients.

## A job, from its commit to its files

1. **The client pushes** the commit into a repository that it has to itself, if the job needs one, and asks for the job
   with `queue`. The API reads a job that is only named from the commit's `botq.yaml`, and holds either to its
   environment. The record has the whole job as it runs, and `status` shows it to its owner.
2. **The API makes a Kubernetes Job** by `pod::job`. The Job is created suspended. The API releases the oldest one when
   the namespace's quota has room for it. Later jobs aren't released before it, so a large job can't be overtaken.
   `waits` in the API's answers shows how many jobs are ahead. A job that needs more than the whole quota doesn't block
   others, and `waits` says so. After its release, a job waits as a pending pod until a node has room.
3. **The API gives the pod its files,** by `botq-job put`: what the job is (`Work`), the commit's files, and what
   earlier jobs made that this one uses. They go as one parcel (`parcel.rs`), and one that is cut off starts nothing.
4. **`botq-job` runs the command** that the API says, in the commit's files. What a job finds:

   | In `/work` | What |
   |---|---|
   | `ask.json` | in a closed environment: what was asked, the way and the fields' values. They are nowhere else |
   | `tree` | the commit's files, if there is a commit; the command starts there |
   | `uses/NAME` | the files of an earlier job, by its name in `uses`, or by the field of `ask` that names it; or a file from a sink |
   | `out` | empty; what is in there at the end is what the job made. The API keeps what it asked for by its own `out` |

   Images in `uses` are mounted read-only at `/images/NAME`.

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

7. **The output files of a job that succeeded are sent to its sink,** if it has one. This happens after the job has
   finished and doesn't change its result. `sent` in the job's answers shows the progress.

## A sink: `sink.rs`

A sink is an optional, separate service that keeps output files in one place, such as a bucket or a registry. Only the
sink has the credentials for that place. The API and the jobs never have them. **A sink has to implement the first two
of these calls,** over HTTP on the cluster's network. The other two are for sinks that can give files back:

| Call | Request | Answer, as JSON |
|---|---|---|
| `GET /about` | | `sink`, the version of this interface, 1; `says`, a description; `fields`, the fields that a job can set, in the form that [FORMS.md](./FORMS.md) describes; `gives`, whether files can be read back |
| `POST /put` | one file: `sha256`, `size`, `path`, `from`, `by` and `fields` | `{"done": {"at": …, "until": …}}`, `{"refused": WHY}` or `{"trouble": WHY}` |
| `POST /look` | `sha256`, and `owner`, the client whose job needs the file | `{"there": SIZE}`, `"none"` or `{"trouble": WHY}` |
| `POST /get` | the same | the file's contents, or 404 |

- **The answer to `/put` starts immediately,** with status 200. The sink sends an empty line at least every 20 seconds
  while it works, and the JSON as the last line. So a large file can take as long as it needs, and the API detects a
  sink that hangs after one minute.
- **`from` is a signed URL for the file in the store,** valid for one hour. Within that time, the sink can download it
  more than once, and in parts with `Range`. A download that has started by then may continue. **The URL gives read
  access to the file,** so a sink must not log it.
- **The sink computes the checksum of what it downloads,** and refuses the file if the checksum or the size doesn't
  match. It doesn't need to download a file again that it already has.
- **`by` says who made the file:** the client, the job, its commit and its name in `botq.yaml`. It is set by the API,
  not by the job. Several jobs can make the same file, so a sink adds each of them and never overwrites earlier ones.
  `hidden` is true if the client's jobs are hidden from others.
- **`at` is the sink's own reference for the file,** which a later job can use: a checksum, or an image by digest, which
  differs from the file's checksum. `until` is the expiry time in Unix seconds. If it is missing, the file has no expiry
  time.
- **A sink that can give files back sets `gives` in `/about`.** The API calls `/look` when a job is queued, and `/get`
  when the job starts, so `/look` has to restart the file's retention period. The API verifies the checksum of what it
  gets, and a job never receives a different file. **The sink must not give a file that only hidden clients made to
  anyone else:** for other clients, `/look` returns `none`, and `/get` returns 404.
- **`refused` is permanent,** for example for a file that the sink doesn't accept, or if there is no space left. After
  `trouble`, or without an answer, the API tries again after 30 seconds, then at increasing intervals of up to 30
  minutes, for as long as the job is kept.

## The pod: `pod.rs`

- One container, which runs as uid 1000 in a user namespace of its own, with no capabilities, no service account's token
  and a root that is read-only. It has `/dev/kvm`, by the runtime class `botq-kvm`, where its environment loosens that.
- **Where the environment loosens `root`, the program is root,** of the pod's own user namespace alone, with
  `pod::CAPABILITIES` in it and `/run` to write in. That is what it takes to build container images. Two things hold
  it that an operator puts on the node: a seccomp list, `botq/NAME.json`, and an AppArmor profile, `botq-NAME`. Its jobs
  run in a namespace of their own, `botq-NAME`, and not in `botq-jobs`: so the cluster's rule for all other jobs has no
  exception in it.
- **An environment with `apart` also has its own namespace `botq-NAME`,** with the same rules for its pods as
  `botq-jobs`. This gives it separate nodes and a separate quota.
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
