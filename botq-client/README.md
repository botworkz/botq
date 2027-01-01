# botq, the command-line client

Queues jobs on botq, waits for them, and shows their results.

```bash
export BOTQ=127.0.0.1:7447
botq run test                    # run the job `test` from the commit's botq.yaml
botq run --file job.json         # run a job defined in a file, without a commit
botq queue test                  # queue a job, and print its number
botq push                        # push HEAD, without queueing a job
botq wait 12
botq log 12 --search error
botq status 12
botq list
botq files 12                    # list the job's output files
botq get 12 --to disk.qcow2      # download the output file, if there is only one
botq cancel 12
botq drop 12                     # permanently delete a finished job
botq drop --files 12             # delete only its output files; the log and the checksums are kept
botq keep 12                     # keep its output files for a day, even if the store is full, but not beyond `times.kept_days`
botq capacity
```

Run `botq run --help` for all options of a command.

- **`BOTQ`** is the address of botq: a port on the loopback interface, or the path of a Unix socket. The client doesn't
  use TLS and has no credentials, so other addresses are rejected. Use a local relay that adds the client certificate,
  such as Envoy, or the API's own socket.
- **Jobs run on a commit,** not on the files in the checkout: HEAD, or the one given with `--commit`. The client pushes
  it with git. The repository's name in botq is the name of the checkout's directory, unless `--repo` is given. If there
  are uncommitted changes, a warning is shown. The full history is pushed, so shallow clones don't work: with
  `actions/checkout`, set `fetch-depth: 0`. Partial clones (`--filter`) download the missing objects first.
- **`--file`** takes a job definition as JSON, in the [same format as in `botq.yaml`](../botq-contract/FORMS.md). It runs
  without a commit, unless `--commit` is given.

**`botq push`** pushes a commit without queueing a job, for clients that queue by repository and commit, such as an MCP
server without access to the checkout. It prints `REPO COMMIT` on one line, with the full hash. Pushed commits are kept
for three days after they were last used, or less if botq needs the space.

**Exit codes:**

| Code | Meaning |
|---|---|
| 0 | The job succeeded. For commands that don't wait for a job: the request succeeded |
| 1 | The job failed, timed out or was cancelled |
| 2 | The request was invalid or refused |
| 3 | botq didn't respond, so a job may have been queued. `queue` and `run` print a `--request` ID to retry safely |

**`wait` survives a restart of botq:** it retries for ten minutes. Interrupting `run` or `wait` doesn't cancel the job.

**Output files can be sent to longer-term storage,** if botq is configured for it. `out: {to: …}` in the [job
definition](../botq-contract/FORMS.md) selects the destination. Files are sent once the job has succeeded. With
`--sent`, `run` and `wait` also wait for that, and exit with 1 if a file can't be sent. `files` shows where each file
is.

**`get` never overwrites files,** and a file only appears under its name once the download is complete. Output files are
untrusted, and so are their names: a hidden file is only downloaded if you give its path, or another name with `--to`.
The file system must support hard links. If `get` is killed, it may leave a `.….part` file, which can be deleted.

**Logs are untrusted.** Control characters are removed, and lines are cut at 300 characters unless `--wide` is given. By
default the last 20 lines are shown, or only the last one if `run` or `wait` ends with a job that succeeded. `--json`
prints the full response for use by other programs.
