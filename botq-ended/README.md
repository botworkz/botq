# botq-ended

`botq-ended COMMAND [ARGUMENT…]` runs a command for each finished job, for example to set a commit status or to send a
chat message. It connects to botq as a read-only client, so it sees all clients' jobs, except hidden ones, and can't
queue, cancel or delete any.

**What a command can rely on:**

- **Each run is for one job,** which it gets as one line of JSON on its stdin. The format is `JobInfo` in
  [protocol.rs](../botq-contract/src/protocol.rs), as in botq's list of jobs. The state is `succeeded`, `failed`,
  `timed_out` or `cancelled`.
- **Only one command runs at a time.** Jobs are processed in the order in which they finished, except for retries.
- **Exit code 0 means that the job has been processed.** After any other exit code, the command runs again for this job,
  first after 30 seconds and then at increasing intervals of up to 30 minutes, for as long as botq keeps the job.
- **A command can get the same job more than once.** No state is stored, so after a restart it runs again for all jobs
  that botq still has. The command has to check what it has already done.
- **The timeout is two minutes.** The command and all its child processes are then killed, and it is retried later.

**The whole line is untrusted input.** Clients choose much of what it contains, such as a job's name, command and issue.
Don't pass any of it to a shell.

`BOTQ` is the address of botq, as for the client: a Unix socket, or a port on this machine. It is required. The command
is a separate program, which needs its own credentials, if any.
