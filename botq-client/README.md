# botq, the command

It asks botq for a job, waits for it, and shows how it went, in few lines.

```bash
export BOTQ=127.0.0.1:7447
botq run test                    # the job `test` of the commit's botq.yaml
botq run --file job.json         # a whole job, with no commit
botq queue test                  # only its number
botq wait 12
botq log 12 --search error
botq status 12
botq list
botq files 12                    # what the job made
botq get 12 --to disk.qcow2      # that file, if it made only one
botq cancel 12
botq drop 12                     # for good, with its log
botq capacity
```

`botq run --help` has the rest, and so for each.

- **`BOTQ`** is where botq is heard: a port on the loopback, or the path of a socket. The command has no certificate and
  speaks plainly, so it takes no other machine's address. What is there is a relay that has the client's certificate and
  brings the connection to botq's port, such as Envoy, or the API's own socket.
- **The job runs with a commit's files,** not with what lies in the checkout: HEAD, or `--commit`. git pushes it to
  botq, under the name of the checkout's directory, or of `--repo`. If there are changes that aren't committed, the
  command says so. The commit goes with its whole history, so a shallow checkout can't push, such as `actions/checkout`
  makes without `fetch-depth: 0`. A clone made with `--filter` first fetches all that it lacks.
- **A whole job** is JSON in the [form that `botq.yaml` has for one](../botq-contract/FORMS.md), and has a commit only
  by `--commit`.

**How it ends:**

| Code | |
|---|---|
| 0 | the job succeeded. For the commands that wait for none: it was answered |
| 1 | the job ended in any other way |
| 2 | botq or the command refused |
| 3 | no answer came, so there may be a job. `queue` and `run` say by which `--request` to ask again for the same one |

**`wait` goes on over a botq that starts again,** for ten minutes without an answer. Who stops `run` or `wait` doesn't
stop the job.

**`get` writes only new files,** each under its name only once all of it is there. What is in one is a stranger's too,
and so is its name: one that begins with a dot is only taken if you say it, or say another by `--to`. `get` needs a file
system with hard links. If it is killed, a file `.….part` may be left, which can go.

**A log is what a stranger's code wrote.** No control characters of it are shown, lines are cut at 300 characters
without `--wide`, and only the last 20 come without `--lines`, or the last one where a job has succeeded. `--json`
gives botq's whole answer for a program to read.
