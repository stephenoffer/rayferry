"""A Lambda handler written for S3 Batch Operations: it looks up each object and answers with its
size and content type. Deployed to Lambda, it runs there; given to Rayferry by its import path, it
runs on the Ray cluster's own machines, with no Lambda function or Batch Operations job at all:

    python examples/invoke_lambda.py s3://ours/images examples.batch_handler:handler

Every node must be able to import it: run that from the top of the repository, in a Ray job or
on a cluster that has the repository. It reads with each node's credentials.
"""

from typing import Any
from urllib.parse import unquote_plus

import boto3

s3 = boto3.client("s3")  # made once a process, as on Lambda; a client is safe to share by threads


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    task = event["tasks"][0]
    head = s3.head_object(Bucket=task["s3Bucket"], Key=unquote_plus(task["s3Key"]))
    text = f"{head['ContentLength']} bytes, {head.get('ContentType', 'no content type')}"
    return {"invocationSchemaVersion": "2.0", "treatMissingKeysAs": "PermanentFailure",
            "invocationId": event["invocationId"],
            "results": [{"taskId": task["taskId"], "resultCode": "Succeeded",
                         "resultString": text}]}
