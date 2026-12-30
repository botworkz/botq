# botq-sink-s3

A sink for botq that stores output files in a bucket of an S3 store, such as Garage. Only this service has the bucket's
credentials. botq's API and the jobs never have them. It implements the interface in
[CONTRACT.md](../botq-contract/CONTRACT.md#a-sink-sinkrs).

| In the bucket | Content |
|---|---|
| `sha256/SUM` | A file. It is stored once, no matter how many jobs made it |
| `by/SUM/OWNER/JOB-PATH` | A record for each job that made the file, with the job's commit, as reported by the API. The name ends in `-hidden` if the client's jobs are hidden from others |

- **`at` in the answer is `sha256:SUM`.** The file exists only once its checksum has been verified.
- **A file is kept for `days` after it was last sent or used,** together with at least one record for each client that
  made it. The files are deleted by the bucket's lifecycle rule, not by this service. The rule must use the same number
  of days, and another rule must delete incomplete uploads. Without these rules, nothing is ever deleted.
- **Some stores can't copy a file over 5 GB onto itself,** for example Amazon S3. If such a file is sent again, it is
  stored again, but using it doesn't restart its retention period. Garage doesn't have this limit.
- **Any client can get a file by its checksum.** The exception is a file that only hidden clients made: it is available
  only to the clients that made it.
- **If the bucket is full, new files are refused,** and no existing file is deleted to make room. `each` limits the
  total size of each client's files, so that one client can't fill the bucket. A file counts once for each client that
  made it, for as long as it is kept. If other clients use it, it is kept for longer and still counts for the clients
  that made it.
- **There is no authentication,** so the cluster must allow only botq's API to connect. Anyone else who can connect can
  send and get files in the name of any client. The service needs access to its
  own store and to the store with the jobs' files, both over HTTP.
- **Run only one replica:** the size of each client's files is kept in memory.

`/etc/botq-sink-s3/config.json`:

```json
{
  "store": "http://store.store:9000",
  "address": "http://garage.garage:3900", "region": "garage", "bucket": "botq-kept",
  "days": 30, "each": 5368709120
}
```

`store` is botq's own store, as it appears in the URLs from the API. Files are never downloaded from anywhere else.
`address` is the store where the sink keeps them. **Both have to start with `http://`:** the program doesn't support
TLS, so use a private network. A file can have up to 156 GiB, because S3 allows 10,000 parts.

`/run/secrets/store/key` contains the bucket's key as `ID SECRET`. The key needs read and write access. The service
listens on port 8080, needs 64 MiB of memory for two files at a time, and writes nothing to disk.
