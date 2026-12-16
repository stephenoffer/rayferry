# Stores and their options

| Store | Address |
|---|---|
| Local or shared filesystem | `/path` or `file:///path` |
| Amazon S3, and stores that speak its API | `s3://bucket/prefix` |
| A public S3 bucket | `s3://anonymous@bucket/prefix` |
| Google Cloud Storage | `gs://bucket/prefix` |
| Azure Blob Storage | `az://container/prefix`, `https://ACCOUNT.blob.core.windows.net/container/prefix` or `abfss://container@ACCOUNT.dfs.core.windows.net/prefix` |
| Anything else fsspec opens | for example `sftp://host/path` |

Set options with `--src-opt KEY=VALUE` and `--dst-opt KEY=VALUE`, or `src_options` and
`dst_options` in Python. An option the store doesn't have stops the run before anything is copied.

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
| `profile`, `region` | Named AWS profile, and region |
| `endpoint_url` | Address of an S3-compatible store |
| `anonymous` | `true` sends unsigned requests |
| `addressing_style` | `auto`, `path` or `virtual` |
| `ca_bundle` | Path to a certificate bundle |
| `fips`, `dualstack` | `true` uses those AWS endpoints |
| `requester_pays` | `true` accepts the charges on a requester-pays bucket |
| `storage_class`, `acl` | Set on each object written |
| `sse`, `kms_key_id` | Server-side encryption, and the KMS key for it |
| `sse_c_key_env` | Variable holding a customer-provided encryption key |
| `conditional` | `false` for stores without conditional writes |
| `checksums` | `false` for stores that reject CRC32C checksums |
| `max_object` | Largest object the store accepts, in bytes |
| `max_pool`, `read_timeout` | Connections per worker process (128), and seconds to wait for data (120) |

## Google Cloud Storage

| Option | Meaning |
|---|---|
| `project` | Project to act in |
| `user_project` | Project to bill on a requester-pays bucket |
| `endpoint` | Another API address, such as an emulator |
| `kms_key_name`, `storage_class` | Set on each object written |

## Azure Blob Storage

| Option | Meaning |
|---|---|
| `account` | Storage account for `az://` addresses. `AZURE_STORAGE_ACCOUNT` works too. |
| `account_url` | Full address of the account, such as an emulator |
| `tier` | Access tier for each blob written |
| `account_key_env`, `sas_token_env`, `connection_string_env` | Variables holding a key, a SAS token or a connection string |

Azure support is tested against the Azurite emulator, not yet against Azure itself.

## fsspec stores

Options are passed to the filesystem as they are. `NAME_env=VAR` passes the value of environment
variable `VAR` as `NAME`, which is the way to supply a password:

```bash
rayferry copy sftp://host/data /mnt/data --src-opt username=me --src-opt password_env=SFTP_PASSWORD
```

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

HDFS and SMB haven't been tested against real servers. A copy to SMB or WebHDFS can't replace a file
that already exists: it is reported as failed.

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

- from S3 to S3 with the same endpoint, profile and customer encryption key, unless the source is
  anonymous
- from one Google Cloud Storage bucket to another
- within one Azure account
- between filesystems, where Linux copies inside the kernel

A `move` within one filesystem is a rename. Everything else streams through the cluster.

## Checksums

`--verify checksum` computes a CRC32C of every byte Rayferry reads. What happens next depends on
the destination.

| Destination | Check |
|---|---|
| S3, Google Cloud Storage | The store compares the CRC32C with what it stored and rejects a mismatch. |
| Filesystem | The file is read back and compared. |
| Azure | Each request carries an MD5 that Azure checks. The CRC32C is kept in the blob's metadata. |
| fsspec | No check at the destination. |

A copy made inside a store never passes through Rayferry, so there is nothing for it to checksum.
Add `--server-side never` if you want every byte read and checked.
