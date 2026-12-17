#!/usr/bin/env bash
# Run a copy as a job on a Ray cluster, installing rayferry on its nodes for the job.
#
#   examples/ray_job.sh http://HEAD_NODE:8265 s3://source/data s3://dest/data [options]
#
# The options are those of `rayferry copy`. Needs `pip install "ray[default]"` where you run it.
# To run the same code every time, name a commit: PACKAGE="rayferry[all] @ git+https://...@COMMIT".
set -euo pipefail
address=$1
shift
package=${PACKAGE:-rayferry[all] @ git+https://github.com/stephenoffer/rayferry}
ray job submit --address "$address" --runtime-env-json "{\"pip\": [\"$package\"]}" \
  -- python -m rayferry.cli copy "$@"
