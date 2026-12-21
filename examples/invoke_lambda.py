"""Run an AWS Lambda function on every object under an S3 prefix, as S3 Batch Operations
would, and print what it said of the first few and of those that failed. Give it the function's
ARN to invoke it on Lambda, or its handler's import path to run it on the Ray cluster's own
machines instead:

    python examples/invoke_lambda.py s3://ours/images \\
        arn:aws:lambda:us-east-1:123456789012:function:thumbnail size=256
    python examples/invoke_lambda.py s3://ours/images examples.batch_handler:handler

A function written for Batch Operations works unchanged: each object comes as the one task of a
schema 2.0 event, with the KEY=VALUE pairs as its userArguments. There is no manifest to write,
no job to create and no report bucket: what each invocation answered is in results.parquet, and
what failed in failures.parquet. Invocations go at the rate the function takes them.
"""

import sys

import pyarrow.parquet as pq

import rayferry


def main() -> None:
    src, function, *pairs = sys.argv[1:]  # an ARN, or module:handler
    args = dict(pair.split("=", 1) for pair in pairs)
    try:
        s = rayferry.map(src, lambda_function=function, args=args)
    except rayferry.TransferError as exc:  # stopped early: what it had done
        print(f"stopped: {exc}")
        if exc.summary is None:
            raise SystemExit(1) from exc
        s = exc.summary
    print(f"invoked for {s['mapped']:,} objects in {s['seconds']:.0f} s; {s['failed']:,} failed")
    if s["mapped"]:
        rows = pq.read_table(f"{s['state_dir']}/results.parquet", columns=["rel", "result"])
        for row in rows.slice(0, 5).to_pylist():
            print(f"  {row['rel']}: {row['result']}")
    if s["failed"]:
        failed = pq.read_table(f"{s['state_dir']}/failures.parquet").slice(0, 5).to_pylist()
        for row in failed:
            print(f"  failed {row['rel']}: {row['detail']}")


if __name__ == "__main__":
    main()
