# Examples

| Script | What it shows |
|---|---|
| [`quickstart.py`](quickstart.py) | A copy of 1,001 files, then a second run that skips them all. No cloud account needed. |
| [`report_progress.py`](report_progress.py) | Your own progress line, and a list of what failed and why |
| [`sync_safely.py`](sync_safely.py) | A mirror that shows what it would delete, asks, and never deletes more than that |
| [`ray_job.sh`](ray_job.sh) | Submitting a copy to a Ray cluster from outside it |

Install Rayferry first ([getting started](../docs/getting-started.md)), then run one from the top
of the repository:

```bash
python examples/quickstart.py
```

CI runs all four on every push to `main`. For one-line recipes, see the
[command line](../docs/cli.md#recipes).
