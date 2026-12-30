# botq-sink-registry

A sink for botq that stores output files in a container registry. Nodes can then pull them for later jobs. It implements
the interface in [CONTRACT.md](../botq-contract/CONTRACT.md#a-sink-sinkrs).

**There are no Kubernetes manifests for it.** You need to write your own for this service, the registry, and the network
policies. The build nodes must be able to pull from the registry under the configured `name`.

A job sets the field `as`, which says how the file is stored:

```yaml
botq: 1
jobs:
  base: {where: rust, run: [make, base], out: {file: base.qcow2, to: {registry: {as: disk}}}}
```

| `as` | What is stored in the registry |
|---|---|
| `disk` | An image that contains only this file, uncompressed and readable for all users. A later job can mount it with `uses: {NAME: {image: ...}}`, and finds the file at `/images/NAME/base.qcow2` |
| `image` | The file is an image archive, as written by `docker save` and BuildKit's `type=oci`, and its image is stored. The archive itself must not be compressed |

- **`at` in the answer is `NAME/jobs/OWNER@DIGEST`.** A job can use this reference as it is. The image exists only once
  the file's checksum has been verified.
- **An image archive must be an OCI layout in a tar file,** with an `index.json` and exactly one image, for one
  platform. With BuildKit, use `--provenance=false`, because otherwise the index refers to a list of images. Archives
  from older versions of docker, which only have a `manifest.json`, are refused.
- **The whole archive is read and checked before anything is sent to the registry.** Then the blobs that the manifest
  refers to are downloaded and sent. So a refused archive leaves nothing in the registry, and files that the manifest
  doesn't refer to are never sent.
- **The manifest may only refer to blobs in the archive,** with the right checksum and size. Layers with `urls` or
  `data` and manifests with a `subject` are refused. Layers must be tar files: OCI's types, uncompressed or compressed
  with gzip or zstd, and docker's type with gzip. Docker's other types and non-distributable layers are refused. The
  manifest must contain its own `mediaType`.
- **An archive that takes more than 45 minutes to read is refused.**
- **Existing files aren't sent again.** If a file's image exists, this is known from its record, and the file isn't
  read. For an image archive, blobs that are already in the registry are skipped. If sending a disk is interrupted, it
  starts again from the beginning.
- **Each image has a record,** a manifest without an image under the tag `JOB-PATH-by`. It contains who made the file,
  its path, size and checksum, and when it was sent.
- **Files are only downloaded from botq's store,** at the address in the configuration, and redirects aren't followed.
  This also applies to the registry: if it keeps its files in S3, set `redirect: {disable: true}` in its `storage`.
- **Nothing is ever deleted.** The registry's size is only limited by its own quota. If it is full, requests fail. The
  file then stays in botq's store, and is sent again later.
- **`each` limits the total size of each client's files,** in bytes. The size is determined from the tags. So a file
  that two jobs made counts twice, and each file counts as at least 1 MiB. **Set this if you don't trust all clients:**
  without it, one client can fill the registry, and block both transfer slots for as long as files of up to 8 TiB take.
- **There is no authentication,** neither for the registry nor for callers. Run this service in one pod with a registry
  that only it can write to, and let only botq's API connect to it. It needs access to the store with the jobs' files.
- **Everyone with read access to the registry can read all images in it.** Files of hidden clients are therefore
  refused. Don't store anything that contains secrets.
- **An image's tag is `JOB-PATH-3000m`,** for information only. Jobs refer to images by digest.
- **Two files are transferred at a time.** Others wait for up to ten minutes, and then botq is told to send them later.
  Files aren't buffered in memory or on disk, so 64 MiB of memory are enough.
- **Files can't be read back** through this service. The images are meant for nodes.

`/etc/botq-sink-registry/config.json`:

```json
{"address": "http://127.0.0.1:5000", "store": "http://s3.example:3900", "name": "registry.example:5000", "each": 21474836480}
```

`address` is the registry's address for this service, over HTTP. `store` is the store with the jobs' files, with the
same address as in the API's configuration. Both have to start with `http://`: the program doesn't support TLS. `name`
is the registry's name as used by the nodes. `architecture` is the architecture of images that contain a disk, by
default `amd64`. The service listens on port 8080.
