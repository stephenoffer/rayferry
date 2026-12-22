# Examples

Short scripts to copy into your own code, for most of the jobs Rayferry does. All but three run on
a laptop with no cloud account.

| Script | What it shows |
|---|---|
| [`quickstart.py`](quickstart.py) | A copy of 1,001 files, then a second run that skips them all. No cloud account needed. |
| [`report_progress.py`](report_progress.py) | Your own progress line, and a list of what failed and why |
| [`sync_safely.py`](sync_safely.py) | A mirror that shows what it would delete, asks, and never deletes more than that |
| [`check_a_copy.py`](check_a_copy.py) | Checking a copy byte for byte, and listing what differs |
| [`find_duplicates.py`](find_duplicates.py) | Hashing a bucket, then finding files with the same bytes |
| [`cool_old_objects.py`](cool_old_objects.py) | Moving objects past an age to a cheaper storage class, in place (needs a bucket) |
| [`compress_files.py`](compress_files.py) | A function of yours on every file: gzip each into another folder, then count each one's lines |
| [`tables_to_parquet.py`](tables_to_parquet.py) | Converting CSV and JSON Lines, gzipped or not, to Parquet, then reading the folder back as one table |
| [`stage_everywhere.py`](stage_everywhere.py) | Copying a model or dataset onto every node's own disk, and how each node did |
| [`compact_small_files.py`](compact_small_files.py) | Joining each folder's small Parquet files into fewer, bigger ones, and counting the rows on both sides |
| [`pack_for_training.py`](pack_for_training.py) | Packing training files into WebDataset shards, then reading one file back with a single ranged read |
| [`invoke_lambda.py`](invoke_lambda.py) | An AWS Lambda function written for S3 Batch Operations, on every object under a prefix: on Lambda, or with [`batch_handler.py`](batch_handler.py) on the cluster itself (needs a bucket) |
| [`restore_then_copy.py`](restore_then_copy.py) | Asking for archived objects back, then copying each out once it is readable (needs a bucket) |
| [`delete_old_files.py`](delete_old_files.py) | Deleting files older than an age, after counting them and asking |
| [`ray_job.sh`](ray_job.sh) | Submitting a copy to a Ray cluster from outside it |

Install Rayferry first ([getting started](../docs/getting-started.md)), then run one from the top
of the repository:

```bash
python examples/quickstart.py
```

CI runs all but `cool_old_objects.py`, `restore_then_copy.py` and `invoke_lambda.py`, which
need a bucket, on every push to `main`. For one-line recipes, see the
[command line](../docs/cli.md#recipes).
