# Security and private networks

Rayferry has no service of its own. It runs as you, on your Ray cluster, with the credentials that
each node already has. It talks to Ray, to the two stores, and to whatever signs it in to them.

## Permissions

Give each side no more than this.

| Store | Reading from it | Writing to it |
|---|---|---|
| S3 | `s3:ListBucket`, `s3:GetObject` | `s3:ListBucket`, `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:AbortMultipartUpload` |
| Google Cloud Storage | Storage Object Viewer | Storage Object User |
| Azure | Storage Blob Data Reader | Storage Blob Data Contributor |

- `move` also deletes at the source: `s3:DeleteObject`, or the role for writing.
- S3 tags need `s3:GetObjectTagging` at the source and `s3:PutObjectTagging` at the destination:
  with `tags=true`, and for any object with tags that S3 copies itself.
- `acl` needs `s3:PutObjectAcl`, and `role_arn` needs `sts:AssumeRole` on that role.
- `impersonate` needs Service Account Token Creator on that account, and `user_project` needs
  `serviceusage.services.use` in that project.
- With your own KMS key, reading needs `kms:Decrypt`, and writing `kms:GenerateDataKey` and
  `kms:Decrypt`.
- Every node writes and deletes one small object at the destination before it gets work, which is
  why a plain copy needs to delete too.

For a bucket in another AWS account, use `role_arn` and `external_id`, and for another Google service
account `impersonate`. `bucket_owner` refuses an S3 bucket that isn't in the account you expect.

## Secrets

Options that end in `_env` name an environment variable, so the secret itself is never in a command,
in Ray's task arguments or in the state directory. A password or a SAS token in an address is worse:
other people on the machine can see it in the process list. Rayferry leaves passwords out of what it
writes down, and refuses an Azure address with a SAS token in it.

The [state directory](cli.md#state-directory) names files that could not be copied. Rayferry makes
it readable by you alone. A directory that already exists keeps its permissions, and one in a bucket
has the bucket's.

## The Ray cluster

Anyone who can reach a Ray cluster's ports can run code on it, with the credentials of its nodes.
Rayferry can't change that, so:

- Keep the cluster's ports, above all 6379, 8265 and 10001, closed to everything but its own nodes
  and the machine you submit from.
- Set `RAY_AUTH_MODE=token` on every node, if your Ray has it, to require a token.
- Set `RAY_USE_TLS=1` with your certificates to encrypt traffic between nodes. Files don't cross
  between nodes, but their names do.
- Don't share a cluster between teams that may not read each other's data. Every job on it can use
  the nodes' credentials.

## Servers that are who they say

Connections to cloud stores are checked against public certificate authorities.

| What you have | What to set |
|---|---|
| A store with a certificate from your own authority | `ca_bundle`, for S3, Google Cloud Storage and Azure. The file has to be on every node. |
| A proxy | `HTTPS_PROXY` and `NO_PROXY`, on every node. Leave the metadata address `169.254.169.254` out of the proxy. |
| A proxy that opens TLS | Also `AWS_CA_BUNDLE` and `REQUESTS_CA_BUNDLE`, so that signing in works too. |

An SFTP server has to be in `known_hosts` on every node, or it is refused before it sees a password:

```bash
ssh-keyscan -p 22 host >> ~/.ssh/known_hosts   # then compare the key with one you trust
```

`known_hosts=FILE` names another file. `host_key_policy=auto_add` accepts any server it hasn't seen,
which lets whoever answers at that address have the password and the files. A chained address, such
as `simplecache::sftp://host/x`, is refused, because the server's key couldn't be checked.

## Private networks

Use the store's private address where there is one, so that traffic stays off the internet and off
NAT gateways, which charge by the gigabyte and limit connections.

| Store | How |
|---|---|
| S3 | A gateway endpoint needs no option. For an interface endpoint: `endpoint_url`. |
| Google Cloud Storage | Private Google Access needs no option. For Private Service Connect: `endpoint`. |
| Azure | A private endpoint needs no option, if DNS gives its address. |

S3 copies a file itself only if both sides have the same `endpoint_url`.

**Use one name for a place in a run.** A bucket can also be reached through an access point, a second
host name, another API, or a directory it's mounted on. A `sync` or `move` between two names of one
place could delete its own source, so Rayferry first writes a small object to the destination and
looks for it in the source's store. If it's there, the run stops.

- For an access point or a second host name, the run also stops if it isn't allowed to look. That
  takes the right to list the source's whole bucket (`s3:ListBucket`).
- A dry run writes nothing, so it can't check. It warns if the names leave doubt.
- It can't see everything: a mount that shows only part of a bucket or remembers what it listed, for
  example, or two sites that copy to each other with a delay. It doesn't check the state directory
  either.

A cluster with no way out to the internet needs Rayferry and its libraries on the nodes beforehand:
in the machine image, or from a package index of your own. Rayferry sends its own code to the workers
through Ray.

The limits of a machine's network depend on where the traffic goes. Cloud providers often allow less
to another region or to the internet than within the region, and smaller machines have a burst speed
that runs out. Rayferry measures what it gets and adjusts. If other systems share the link or a
firewall counts connections, set `--max-gbps` and `--max-connections`.

## Records

`--manifest` writes a line for every file copied, with its size, version, CRC32C if one was computed
and the time, to `copied-*.parquet` in the state directory. It is saved every 5 minutes, and at the
end. A run that is killed outright can leave out the files since, and rerunning doesn't add them. The
store's own access logs say who read and wrote what.

## Retention and leftovers

- **Object Lock** on S3 needs a checksum with every write, which AWS buckets get by default. The
  small object each node writes before it starts then stays, as a version of one byte, until its
  retention ends.
- **Uploads left open** by a run that nobody resumes are charged for. Add a lifecycle rule that aborts
  incomplete multipart uploads after a week. Azure drops them by itself.
- **setuid and setgid** bits are never copied to a filesystem.
