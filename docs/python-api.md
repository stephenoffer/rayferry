# Python API

```python
import rayferry

summary = rayferry.transfer("s3://source/data", "/mnt/nvme/data", verify="checksum")
```

`transfer(src, dst, **options)` does what `rayferry copy` does, what `move` does with
`move=True`, and what `sync` does with `mirror=True`. It returns [the summary](#the-summary) as a
dict. Every other command has a function of its own, which returns its summary too:

| Function | Does what this does | Counts in the summary |
|---|---|---|
| `check(src, dst, checksum=False)` | `rayferry check` | `missing`, `different`, `extra` and `same` |
| `hashes(uri, algos=("crc32c",))` | `rayferry hash` | the rows of `hashes.parquet`, as `hashed` |
| `rewrite(uri, options={...})` | `rayferry rewrite --set` | `files` rewritten, and `same` for those already as asked |
| `restore(uri, days=7, tier="bulk")` | `rayferry restore` | `restoring`, `already_restoring` and `same` |
| `undelete(uri)` | `rayferry undelete` | `undeleted` |
| `delete(uri, max_delete=None)` | `rayferry delete` | `deleted` |
| `map(src, dst=None, fn=..., args=None, suffix="", replace_extension=False)` | `rayferry map --fn`. `fn` is a function, which is shipped to every node, or `"module:function"`. | `mapped` |
| `map(src, lambda_function=ARN, args=None)` | `rayferry map --lambda`. `lambda_function` is an ARN, or the function's handler, `handler(event, context)`, as a function or `"module:handler"`, to run it on the cluster. | `mapped` |
| `convert(src, dst, to=..., compression="", level=None, row_group_size=None, max_side=None, split_size=256 MiB)` | `rayferry convert` | `mapped` |
| `pack(src, dst, target_size=1 GiB, name="shard")` | `rayferry pack` | `mapped`, and what it wrote as `outputs` |
| `compact(src, dst, target_size=1 GiB, name="part", compression="", level=None, replace=False)` | `rayferry compact` | `mapped` and `outputs` |
| `unpack(src, dst)` | `rayferry unpack` | `mapped` and `outputs` |
| `stage(src, dst, overwrite="if-different", verify="size")` | `rayferry stage`: `dst` is a directory on every node's own disk | each node's summary under `nodes`, by IP address, and their totals |

Besides their own, they all take the filters (`include`, `exclude`, `min_size`, `max_size`,
`min_age`, `max_age` and `files_from`), `src_options`, `state_dir`, `max_cpus` and
`max_connections`, and all but `stage` take `progress`. Some take more, all described under
[Options](#options):

- `dry_run`: all but `check` and `hashes`.
- `symlinks`: all but `rewrite`, `restore`, `undelete` and `delete`.
- `dst_options`: those with a destination, except `stage`.
- `overwrite`: `map`, `convert`, `pack`, `compact` and `stage`.

A function given to `map` raises `rayferry.TryAgain` to have a file tried again.

If Ray is already initialized it uses that session. Otherwise it joins a running cluster, or starts
Ray on this machine.

## Options

All are keyword-only. Those with a command-line twin behave [the same way](cli.md).

| Argument | Default | Notes |
|---|---|---|
| `move` | `False` | Delete each source file once its copy is safe. |
| `mirror` | `False` | What `sync` does. Can't be combined with `move`. |
| `max_delete` | `None` | With `mirror`, and for `delete`, delete nothing if more files than this would go. |
| `overwrite` | `"if-different"` | Or `"if-size-differs"`, `"never"`, `"always"`, as `--overwrite`. |
| `verify` | `"size"` | Or `"checksum"`. |
| `server_side` | `"auto"` | Or `"never"` or `"always"`, as `--server-side`. |
| `include`, `exclude` | `()` | Lists of globs, or a single one. |
| `min_size`, `max_size` | `0`, `None` | Bytes. |
| `min_age`, `max_age` | `None` | Seconds. |
| `files_from` | `None` | An iterable of paths relative to `src`. |
| `symlinks` | `"follow"` | Or `"skip"`. |
| `max_cpus` | `None` | The most Ray CPUs to hold across the cluster, at least 1. |
| `max_connections` | `None` | The most connections to copy with, across the cluster. |
| `max_gbps` | `None` | The most Gbit/s into the destination, except for copies made inside an object store. |
| `src_options`, `dst_options` | `None` | Dicts of [store options](stores.md), with string values. |
| `state_dir`, `profile` | `None` | As on the command line. |
| `dry_run`, `abort_incomplete`, `manifest` | `False` | As on the command line. |
| `progress` | `None` | A function called with a dict about once a second, and once more at the end. |

## The summary

| Key | Meaning |
|---|---|
| `status` | `complete`, or `partial` if a file failed or one that holds data was left out. `stopped` in the `summary.json` of a run that ended early. |
| `stopped` | Why it ended early, or an empty string |
| `files`, `bytes` | Copied in this run |
| `verified` | Files whose CRC32C the destination compared with what it received. Not those copied inside a store, or to an fsspec store. |
| `bytes_resumed` | Parts of large files that an earlier run had already sent |
| `seconds`, `bytes_per_s` | How long it took once the nodes were checked, and the average rate |
| `phases` | The seconds each phase took: `start` (finding Ray and checking the nodes), `list` (until everything was listed), `copy` (which overlaps it), `delete` (only for `mirror`) and `save` (writing the state files). `seconds` is `copy` and `delete`. |
| `files_planned`, `bytes_planned` | What the listing said needed copying |
| `listed`, `same` | Files seen at the source, and those already at the destination |
| `failed` | Files that could not be copied, or source files a move could not delete |
| `skipped` | Files that appeared at the destination during an `overwrite="never"` run |
| `vanished` | Files deleted from the source after they were listed, and paths in `files_from` that are not files there |
| `special` | Files left alone and reported, such as FIFOs, archived objects and unsafe names |
| `deleted` | Source files deleted by a move. 0 when the files were renamed instead. |
| `removed` | Destination files deleted by `mirror`, or that a dry run would delete |
| `first_removed` | The first ten of those, as paths |
| `route` | `streamed`, `server-side` or `rename` |
| `nodes`, `ray` | Nodes used, and whether Ray was `existing`, a `cluster` or `local` |
| `attempt` | 1 for a new run, more for a resumed one |
| `state_dir` | Where the [state files](cli.md#state-directory) are |
| `units` | For each kind of task: how many ran, the seconds predicted, running and from start to result, and the most memory one used (`peak_mb`) |
| `first_problems` | The first ten problems, as text |

The progress dict has `t` (seconds so far), `listing`, `files`, `bytes`, `bytes_resumed`,
`bytes_per_s` over the last 10 seconds, the two `_planned` totals and the same counters. While
`listing` is true the source is still being listed, and the planned totals grow.

## Errors

`transfer` returns normally when some files fail, so check that `summary["status"]` is `complete`. It
raises:

- `rayferry.TransferError` if the run can't start (the source is missing, or no node can reach both
  ends) or stops early. If it stopped early, the error's `summary` says what it had done, and running
  the same call again resumes.
- `ValueError` for options that don't make sense, such as `mirror` with `move`, a limit of 0, or a
  source and destination that are the same place. Nearly all are found before Ray starts.
- `ModuleNotFoundError` if a store's package isn't installed. It says which one to install.

[`examples/report_progress.py`](../examples/report_progress.py) handles all three outcomes.
