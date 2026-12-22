# When things fail

Rerun the same command. That is the recovery step for nearly everything: it lists both sides,
skips what's finished, and continues open uploads from the parts that arrived. A large file it had
begun on a local disk is copied again from the start: a power loss can undo parts written there.

This works because a file only appears under its final name once it is complete. Filesystems get a
temporary file that is renamed at the end, and object stores get an upload that is completed at the
end.

Near the end of a copy, work that is running late is sent again, and Rayferry finishes as soon as
either try is done. If the store was copying the file itself, the late request can still complete
a little after the command has ended. It writes the same content, so wait a minute before you change
those files at the destination.

With other values for `--overwrite` or `--verify`, or `move` instead of `copy`, the command starts a
new run, and files the first one copied are judged like any others. Open uploads are continued either
way if they still fit: the source hasn't changed, and the destination's options are the same. Those
of files your filters now leave out wait for a run that includes them.

## What happens when

| Event | Response |
|---|---|
| Timeout, dropped connection, 5xx | Retries with random, growing waits, when listing as when copying: 8 attempts, within 10 minutes. |
| Throttling (429, 503 SlowDown) | Waits as long as the store asks, if that is within those 10 minutes, and when copying sends that store fewer requests. The names a store throttles in a batch delete go back to be sent again at that lower rate, up to 10 times for a batch of which none got through. |
| More than 20% of a node's requests failing | Pauses the node, then gives it one piece of work at a time until one goes well. Throttling doesn't count: that is about the store. |
| A worker or node is lost, or a node loses a mount | The work runs again elsewhere. Parts already uploaded are kept. |
| Out of memory | Lowers that node's memory estimate at once and runs the work again. |
| A task runs ten times longer than expected, and at least 5 minutes | Logs a warning that names the node and the first file. A dead mount can hang a task for ever. |
| A read crawls: over 5 minutes, at less than 10 KB/s | Gives it up and reads that file or part again. |
| A node's credentials stop working | Pauses the node and tries again, for a minute or two. Files don't fail for it. After that, gives the node no more work, and checks it again after 5 minutes. If it was the last one, stops and says why. |
| Nothing has worked for 5 minutes | Stops and gives the last error, if at least 20 files or parts have used up their attempts. |
| A source file changes while it's copied | Reads are pinned to one version, so nothing is mixed. The file is looked up again and copied afresh, up to 3 times. If your filters leave it out by then, it is reported and not copied. |
| Access denied on one file or folder, or a name too long for the destination | Reports the files it concerns and goes on. |
| Missing bucket, full disk or store, bad credentials on every node | Stops and says why. |
| Ctrl-C or SIGTERM | Stops all of its tasks, then writes the summary and the list of failures. Rerun to resume. |
| An error in Rayferry, or the command is killed | Stops all of its tasks. Rerun to resume. |

Failed files are listed in `failures.parquet` in the [state directory](cli.md#state-directory), and
the first ten are in the summary.

## Tested by breaking it

`benchmarks/faults.py` copies the 1.2 TB, 1,052,042-file [benchmark set](benchmarks.md) on 8 nodes
while it does this:

| When | Fault |
|---|---|
| 30 s | Kills Ray on one node, as losing a spot instance does. |
| 60 s to 150 s | Drops 10% of another node's packets and delays the rest by 100 ms. |
| Half the bytes copied (86 s) | Kills Rayferry itself, then runs the same command again. |

The copy finished 458 s after it started, against about 377 s without faults. Every file then
matched its CRC32C, and no uploads were left open. The second run found 192,298 files already done
and 100 GB of parts already uploaded, and sent neither again. We have run this once, in December
2026.

The script has since learned to check every byte itself, and to say so when a fault never happened,
because such a run proves nothing. We have not repeated the run with it.

The tests do the same on a small scale. They make up histories in which files change during a copy
or a move, results get lost, tasks run twice and Rayferry is killed and restarted, and check after
every step that the newest version of each file still exists.

## Moves

`move` deletes a source file only after its copy has been written. With `--verify checksum` the copy
must pass its check first. A copy goes in place only if its source is still the version that was
read, which costs one look at the source per file. Without that, a task given up as lost that wakes
up later could put an old version over a newer copy whose source the move had already deleted. For a
file under 256 MB the look comes just before the file is written out, so a task that stalls in the
middle of that one write could still land late. That needs the source to be changed, copied again
and deleted while the write is under way. If the source can't be deleted, because of permissions or a hold, that
file is reported and the rest of the move goes on.

If a source file was replaced after it was copied, the new one is kept and reported.
[How each store makes sure](stores.md#deleting). Rerun the move to copy it too.

A move that stops between a copy and its delete finishes the delete when you rerun it, if the
destination still has a file of that name and size. If Rayferry itself is killed, the deletes it had
yet to record, at most the last five seconds' worth, are not finished: those source files stay, and
the rerun leaves them because both sides are the same.

For a link to a file, the file's content is copied and only the link is deleted. A link to another
file inside the source is reported and left where it is, because that file is moving too.

## Awkward files

- FIFOs, sockets and devices are reported and never opened.
- Objects that need a restore before they can be read (S3 Glacier Flexible Retrieval, Glacier Deep
  Archive and the Azure Archive tier) are reported and skipped. On AWS, one that has been restored
  is copied for as long as the restored copy lasts.
- Two source names that would become one destination file are reported, never silently overwritten.
  That covers a key that is both a file and a folder, and names differing only in case on a
  filesystem that ignores it. Of two folders whose names differ only in case, the second is reported
  and nothing in it is copied.
- An empty object whose key ends in `/` becomes a folder on a filesystem or an fsspec store. One
  that holds data is reported: no file can have that name.
- Sparse files keep their holes between filesystems.
- Unicode names keep their exact bytes. A name that isn't valid UTF-8, which Linux allows, is
  reported and left where it is. `sync` leaves such a file at the destination too. The report writes
  the bytes that aren't valid as `\xe9`, for example.
- Google Cloud Storage objects stored with gzip encoding are copied as stored, never unpacked.
- Keys that aren't safe as paths, such as `a//b`, `../x` or `/etc/x`, are reported and never written
  to a filesystem or an fsspec store. Between object stores they are ordinary keys.
- If the destination is inside the source, it's left out of the listing. If the source is inside the
  destination, files that would land in it are reported and not copied.
- The run's state directory and profile are never copied or overwritten.

Content type, encoding and user metadata are kept between object stores, also for empty files, and
S3 object tags [if you ask](stores.md#s3). A file from a filesystem (a local or network disk, or
SFTP), which keeps no type, is stored in an object store with the content type its name implies, as
`index.html` is `text/html`, and so is what `pack`, `unpack`, `convert` and `map` write. A name
without a known extension sets none, and so does a compressed one such as `rows.csv.gz`, whose bytes
are gzip's. The names are looked up in Python's own table, so every node gives the same answer, with
`.webp` added. Between filesystems, the modification time is kept to the nanosecond, and so are the
permission bits, without setuid and setgid.

## Limits

- Linux on x86 or ARM. macOS for single-machine runs. Windows isn't supported.
- Only the latest version of each object is copied.
- Empty folders are not copied.
- Ownership, ACLs, extended attributes and hard links on filesystems are not kept.
- Azure has only been tested against the Azurite emulator.
