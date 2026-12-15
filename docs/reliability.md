# When things fail

Rerun the same command. That is the recovery step for nearly everything: it lists both sides,
skips what's finished, and continues open uploads from the parts that arrived.

This works because a file only appears under its final name once it is complete. Filesystems get a
temporary file that is renamed at the end, and object stores get an upload that is completed at the
end.

## What happens when

| Event | Response |
|---|---|
| Timeout, dropped connection, 5xx | Retries with random, growing waits: 8 attempts, over 10 minutes at most. |
| Throttling (429, 503 SlowDown) | Waits as long as the store asks, and sends that store fewer requests. |
| More than 20% of a node's requests failing | Pauses the node, then tries it with one piece of work before resuming. |
| A worker or node is lost | The work runs again elsewhere. Parts already uploaded are kept. |
| Out of memory | Lowers that node's memory estimate and runs the work again. |
| A source file changes while it's copied | Reads are pinned to one version, so nothing is mixed. The file is listed again and copied afresh, up to 3 times. |
| Access denied on one file, or a name too long for the destination | Records that file as failed and goes on. |
| Missing bucket, full disk, bad credentials on every node | Stops and says why. |
| Ctrl-C, or the command is killed | Stops. Rerun to resume. |

Failed files are listed in `failures.parquet` in the [state directory](cli.md#state-directory), and
the first ten are in the summary.

## Moves

`move` deletes a source file only after its copy has been written. With `--verify checksum` the copy
must pass its check first. If the source can't be deleted, because of permissions or a hold, that
file is reported and the rest of the move goes on.

## Awkward files

- FIFOs, sockets and devices are reported and never opened.
- Objects that need a restore before they can be read (S3 Glacier Flexible Retrieval, Glacier Deep
  Archive and the Azure Archive tier) are reported and skipped.
- Two source names that would become one destination file are reported, never silently overwritten.
  That covers a key that is both a file and a folder, and names differing only in case on a
  filesystem that ignores it.
- A key ending in `/` becomes a directory on a filesystem.
- Sparse files keep their holes between filesystems.
- Unicode names keep their exact bytes.
- Google Cloud Storage objects stored with gzip encoding are copied as stored, never unpacked.
- If the destination is inside the source, it's left out of the listing.

Content type, encoding and user metadata are kept between object stores. Filesystems keep
modification time and permission bits.

## Limits

- Linux on x86 or ARM. macOS for single-machine runs. Windows isn't supported.
- Only the latest version of each object is copied.
- Empty folders are not copied.
- Ownership, ACLs, extended attributes and hard links on filesystems are not kept.
- Azure has only been tested against the Azurite emulator.
