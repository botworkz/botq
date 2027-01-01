# botq-mains

Builds the images that a repository's main branch needs, tests them, and publishes those that passed. It is an ordinary
client of botq, and optional: botq knows nothing about it.

## What a repository needs

A file `mains.yaml`, next to the `botq.yaml` that defines its jobs:

```yaml
mains: 1
images:
  base: {is: container, build: base, file: out/base.tar, paths: [base]}
  top:
    is: container          # a tar as written by `docker save`, or an OCI archive; or `disk`, a qcow2
    build: top             # the job that builds it
    file: image.tar        # the output file of that job
    publish: top.tar       # the file name to publish it as, if it is different
    first: [base]          # images that are built first; the build job gets their files in `uses`
    asks: {base: base}     # if the build job is an `ask`, which has no `uses`: FIELD: IMAGE, with an image of `first`
    tests: [top-test]      # test jobs, which get this image's file in `uses`
    paths: [top]           # its sources
```

An image is built if something under its `paths` has changed since the last commit that has a result, or if its entry
here or one of its jobs in `botq.yaml` has changed. Changes to a `README.md` don't count. It is also built if this is
the case for an image that it depends on, and once a week if anything in the repository has changed.

- **A failed image isn't built again right away,** but only when its sources change, when the weekly build is due, or
  when somebody requests it with `botq-mains CONFIG again REPOSITORY IMAGE COMMIT`.
- **If botq rejects a job or can't run it,** this says nothing about the image. All of its jobs are requested again
  after an hour. After three attempts, the image counts as failed.
- **After several merges in a row, only the newest commit is built.** The commits in between have no image.

**Environments are configured in botq, so a change to an environment doesn't trigger a build** until the weekly one. A
new base image does, if its digest is in a file that is listed in `paths`.

## What is published

The directory `REPOSITORY/NAME/COMMIT/` in the bucket contains the file, its `SHA256SUMS`, the logs of the jobs,
`result` and `made.json`. `result` is `pass`, or `fail:` and the reason, and is written last. `made.json` lists the jobs
with their numbers, their results and the images of their environments.

**The config and history of a container are checked for credentials** before it is published. **Its layers aren't
checked.** Finding credentials in files is up to the tests, and to whoever reviews the repository.

**The contents of a disk aren't checked at all.** So at least one test is required for a disk, and whoever reviews the
repository has to make sure that it checks for credentials. A file is only accepted as a disk if it is a complete qcow2
that doesn't depend on another file.

## What is deleted

An image's file is kept as long as one of these applies:

- It is one of the three newest images that passed, or the one that was requested last.
- The main branch of any of the `repositories` refers to it in any file, by its commit, checksum or digest.
- A main branch referred to it in the last 30 days. This is recorded once a day, so it can be 31 days. **This allows a
  rollback:** the image that was in use before the current one is kept for 30 days after it was replaced.

Otherwise the file is deleted. The record and the logs are kept for the 500 newest commits.

Old files are deleted once an hour. If one of the repositories can't be fetched, nothing is deleted. **Every repository
that refers to an image must be listed in the configuration.** If an image is in use but no main branch refers to it, it
is deleted once three newer ones have passed.

## Configuration

Run `botq-mains CONFIG` with a file like this:

```yaml
home: /var/lib/botq-mains      # clones of the repositories, which can be fetched again
botq: /run/botq/door           # the socket of botq, or 127.0.0.1:PORT
door: /run/botq-mains/door     # optional: a read-only socket for downloading images
store:
  address: "http://store:3900"
  region: garage
  bucket: mains
  key: /run/secrets/store      # a file that contains ID SECRET
repositories: {pears: "http://forge/pears.git"}
```

It needs `git` and `timeout`. It can be stopped at any time: after a restart it finds the jobs that it queued and
continues.

**Only run one instance.** The program doesn't enforce this, so use a StatefulSet with one replica, for example. It
checks whether another instance has already published an image before it writes, but this doesn't protect against two
instances that write at the same moment.

**Configure the bucket to delete incomplete uploads,** for example after a day. The program deletes them itself, but not
if it is killed during an upload.
