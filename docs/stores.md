# Stores and their options

| Store | Address |
|---|---|
| Local or shared filesystem | `/path` or `file:///path` |
| Amazon S3, and stores that speak its API | `s3://bucket/prefix` |
| A public S3 bucket | `s3://anonymous@bucket/prefix` |
| Google Cloud Storage | `gs://bucket/prefix` |
| An S3 access point | `s3://arn:aws:s3:REGION:ACCOUNT:accesspoint/NAME/prefix`. [Use one name for a bucket in a run.](security.md#private-networks) |
| Azure Blob Storage | `az://container/prefix`, `https://ACCOUNT.blob.core.windows.net/container/prefix` or `abfss://container@ACCOUNT.dfs.core.windows.net/prefix` |
| Azure Government and Azure in China | The last two, with that cloud's host, such as `ACCOUNT.dfs.core.usgovcloudapi.net` |
| Anything else fsspec opens | for example `sftp://host/path` |

Set options with `--src-opt KEY=VALUE` and `--dst-opt KEY=VALUE`, or `src_options` and
`dst_options` in Python. An option the store doesn't have stops the run before anything is copied.

[Security and private networks](security.md) lists the permissions each store needs, and how to reach
one through a private address or with your own certificates.

## Credentials and secrets

Each store's own library finds the credentials: instance roles, workload identity,
`DefaultAzureCredential`, named profiles, environment variables.

When you have to supply a key yourself, give the name of an environment variable rather than the
key. Options for this end in `_env`. The variable is read on each worker, so the secret never
appears in Ray's task arguments or logs. Set it on every node. A node without it refuses the work
rather than going on without the key.

```bash
rayferry copy /mnt/data az://container/data \
  --dst-opt account=myaccount --dst-opt account_key_env=MY_AZURE_KEY
```

## S3

| Option | Meaning |
|---|---|
| `profile`, `region` | Named AWS profile, and region. Without a region, Rayferry asks S3 where the bucket is and tells every node. |
| `role_arn`, `external_id` | Act as this role, taken with the credentials the node has |
| `bucket_owner` | Account the bucket must belong to. Any other is refused. |
| `endpoint_url` | Address of an S3-compatible store |
| `anonymous` | `true` sends unsigned requests |
| `addressing_style` | `auto`, `path` or `virtual` |
| `ca_bundle` | Path to a certificate bundle |
| `fips`, `dualstack` | `true` uses those AWS endpoints |
| `requester_pays` | `true` accepts the charges on a requester-pays bucket |
| `storage_class`, `acl` | Set on each object written |
| `keep_mtime` | `true` keeps each file's modification time in the object's `mtime` metadata, and gives it back on the way down ([how](#keeping-files-times)) |
| `tags` | `true` at the source keeps object tags when files pass through the cluster, for one more request per file. Copies made inside S3 keep them anyway, except for files over 1 GiB. |
| `sse`, `kms_key_id` | Server-side encryption, and the KMS key for it |
| `bucket_key` | `true` uses an S3 Bucket Key, which saves KMS requests |
| `sse_c_key_env` | Variable holding a customer-provided encryption key |
| `conditional` | `false` for stores without conditional writes. `--overwrite never` then looks for the file just before each write. |
| `checksums` | `false` for stores that reject CRC32C checksums. `true` sends one with every write to a store other than AWS, which AWS gets anyway. |
| `max_object` | Largest object the store accepts, in bytes |
| `max_pool`, `read_timeout` | Connections per worker process (256), and seconds to wait for data (120) |

## Google Cloud Storage

| Option | Meaning |
|---|---|
| `project` | Project to act in |
| `user_project` | Project to bill on a requester-pays bucket |
| `endpoint` | Another API address, such as a private one. It must be `https`, unless `anonymous` is set. |
| `anonymous` | `true` sends no credentials, for public buckets and emulators. An object that isn't public then fails with "Anonymous credentials cannot be refreshed". |
| `impersonate` | Service account to act as |
| `ca_bundle` | Path to a certificate bundle |
| `checksums` | `false` sends no CRC32C with each write. With `--overwrite never`, a large file that was copied can then be reported as skipped, if Google's reply was lost. |
| `kms_key_name`, `storage_class` | Set on each object written |
| `keep_mtime` | `true` keeps each file's modification time in the object's `mtime` metadata, and gives it back on the way down ([how](#keeping-files-times)) |

## Azure Blob Storage

| Option | Meaning |
|---|---|
| `account` | Storage account for `az://` addresses. `AZURE_STORAGE_ACCOUNT` works too. |
| `account_url` | Full address of the account, such as a private one or an emulator |
| `ca_bundle` | Path to a certificate bundle |
| `tier` | Access tier for each blob written: `Hot`, `Cool`, `Cold` or `Archive` |
| `keep_mtime` | `true` keeps each file's modification time in the object's `mtime` metadata, and gives it back on the way down ([how](#keeping-files-times)) |
| `account_key_env`, `sas_token_env`, `connection_string_env` | Variables holding a key, a SAS token or a connection string |

Azure support is tested against the Azurite emulator, not yet against Azure itself.

## Local and network disks

| Option | Default | Meaning |
|---|---|---|
| `fsync` | `true` | Wait for the disk before a file counts as copied, and for each folder's entries after a unit. |

With `--dst-opt fsync=false`, Rayferry leaves both to the page cache, as `cp` and JuiceFS do, and a
copy to a fast disk ends sooner. A file still appears under its name only once every byte is
written. But after a power loss or a kernel crash, a file can be there at its full size without its
bytes, and a rerun would take it for copied: after one, run again with `--overwrite always`.

`--verify checksum` then reads each file back from the page cache, so it checks what was written,
not what is on the disk. A `move`, or `compact --replace`, refuses `fsync=false`: it deletes each
source once it's copied, and a crash would lose both.

## fsspec stores

Options are passed to the filesystem as they are. `NAME_env=VAR` passes the value of environment
variable `VAR` as `NAME`, which is the way to supply a password:

```bash
rayferry copy sftp://host/data /mnt/data --src-opt username=me --src-opt password_env=SFTP_PASSWORD
```

An SFTP server's key has to be in `known_hosts` on every node.
[Why, and what to do if it isn't](security.md#servers-that-are-who-they-say).

## Headers and metadata on write

On S3, Google Cloud Storage and Azure, these `--dst-opt` options set a header on every object a
run writes, over whatever the source had:

| Option | Header |
|---|---|
| `content_type` | `Content-Type` |
| `cache_control` | `Cache-Control` |
| `content_encoding` | `Content-Encoding` |
| `content_disposition` | `Content-Disposition` |
| `content_language` | `Content-Language` |
| `meta.KEY` | user metadata `KEY` |

```bash
rayferry sync ./site s3://www-example/ --dst-opt cache_control=max-age=300 --dst-opt meta.release=42
```

A copy inside one store keeps the source's headers, so with any of these set, `--server-side auto`
streams instead, and `--server-side always` is refused. Filesystems keep no headers and refuse the
options.

They're set on what a run writes. A rerun with other values leaves files that are already there
and unchanged as they are; `--overwrite always` writes them again, with the new headers.

## Keeping files' times

An object store keeps the time an object was written, not the time its file was last changed. So
by default a file uploaded and downloaded again has the time of its download. With
`--dst-opt keep_mtime=true`, as with rclone:

- Uploading to S3, Google Cloud Storage or Azure, each object keeps its file's modification time in
  the user metadata `mtime`, in the form rclone writes there: Unix seconds with nanoseconds on S3
  (`1600000000.123456789`), RFC 3339 with nanoseconds in UTC on Google Cloud Storage and Azure
  (`2020-09-13T12:26:40.123456789Z`). A copy between object stores keeps the time the source kept, in the destination's form. With the
  option, Rayferry owns the `mtime` key: a value there that isn't a time is replaced.
- Downloading to a disk, each file gets the time its object keeps, where it keeps one. Either form
  is read, and so is Google Cloud Storage's `goog-reserved-file-mtime`, so objects rclone wrote keep
  their times too. On S3, a time before 1970 isn't kept.

```bash
rayferry sync /data s3://backup/data --dst-opt keep_mtime=true
rayferry sync s3://backup/data /restore --dst-opt keep_mtime=true
```

The cost is on later syncs down to the disk. A listing gives an object's write time, which is newer
than the time its file was given, so for each file of the same size whose object looks newer,
Rayferry asks the object for the time it keeps: one request each, and then the file counts as the
same.

## Deleting

`move` deletes the version of a file that it copied, and `sync` the version that it listed. If the
file has been replaced since, it stays and is reported.

| Store | How |
|---|---|
| S3 | The delete names the object's ETag. The credentials need `s3:GetObject` as well as `s3:DeleteObject`. |
| Other stores with S3's API | The same, after a look at the object, because some ignore the ETag. With `conditional=false`, only the look. |
| Google Cloud Storage, Azure | The delete names the object's generation or ETag. |
| Filesystems, SFTP, HDFS, SMB | The file is renamed, checked, and then deleted. If it turns out to be a new one, it gets its name back. |
| Other fsspec stores | A look just before the delete. |

If a store gives no size for a file, the file stays and is reported.

HDFS and SMB haven't been tested against real servers. A rename there doesn't replace a file that
already exists, so a copy first gives the old file another name, then puts the new one in place, and
then deletes the old one. For a moment in between, no file has the name.

Three gaps are left:

- On a filesystem, a program that has the file open can still write to it after the check.
- fsspec stores tell versions apart by size and modification time, so a new file with both the same
  is taken for the old one.
- Where files are renamed first, a worker killed before the check leaves the file in the same folder
  as `.rayferry-old-*.tmp`. A retry in the same run settles it, but later runs don't list such names.
  If an error keeps a file from getting its name back, the report gives the hidden name.

## Copies inside one store

With `--server-side auto`, the default, the store does the copying when it can and the bytes never
reach your machines. That happens when:

- from S3 to S3 with the same endpoint, profile, role and customer encryption key, in the same
  region, unless the source is anonymous
- from one Google Cloud Storage bucket to another, as the same account
- within one Azure account
- between filesystems, where Linux copies inside the kernel

A `move` within one filesystem is a rename. Everything else streams through the cluster.

Headers or metadata set with `--dst-opt` [are written only by streaming](#headers-and-metadata-on-write), so they turn these copies off.

Between two AWS regions Rayferry streams, because S3's own copy was slower: one m6i.8xlarge
streamed 50 GB from us-west-2 to us-east-1 in 79 seconds, where S3 took 138. Where S3 doesn't say
which region a bucket is in, S3 makes the copy as before.

Streaming can cost more. A cluster in private subnets reaches a bucket in another region through
a NAT gateway, which charges for every GB it carries, while S3's own copy sends only the request.
A cluster in a third region pays for the data leaving one region and then the other. A small
machine may also stream more slowly than S3 copies. In those cases, `--server-side always` has S3
make the copy wherever it can.

## Checksums

On AWS and Google Cloud Storage, every write carries a CRC32C that the store compares with what
arrived. S3 Express buckets and other stores with S3's API get one if you ask.

Wherever a CRC32C is computed, what was read is also compared with the source's own, if the source
lists one. A file that doesn't match fails. Azure has none, so Rayferry keeps it in the metadata of
the blobs it writes. If another program changes such a blob and keeps that metadata, the blob no
longer matches. To copy it anyway, set `checksums=false` on the destination.

`--verify checksum` asks for the strictest check each destination has.

| Destination | Check |
|---|---|
| S3, Google Cloud Storage | The store compares the CRC32C with what it stored and rejects a mismatch. |
| Filesystem | The file is read back and compared. |
| Azure | Each request carries an MD5 that Azure checks. The CRC32C is kept in the blob's metadata. |
| fsspec | No checksum at the destination. Its size is compared, whatever you ask for. |

A copy made inside a store never passes through Rayferry, so there is nothing for it to checksum.
Add `--server-side never` if you want every byte read and checked.
