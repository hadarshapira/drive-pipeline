"""
Start the pipeline for a newly uploaded raw file.

Invoked by EventBridge on S3 "Object Created" in the raw bucket. Reads the
date from the object key (drives/date=YYYY-MM-DD/file.jsonl) and starts one
Step Functions execution that processes only that date's folder.
"""

import json
import os
import re
import uuid

import boto3

STATE_MACHINE_ARN = os.environ["STATE_MACHINE_ARN"]
DATE_IN_KEY = re.compile(r"date=(\d{4}-\d{2}-\d{2})/")

sfn = boto3.client("stepfunctions")


def handler(event, context):
    bucket = event["detail"]["bucket"]["name"]
    key = event["detail"]["object"]["key"]

    match = DATE_IN_KEY.search(key)
    if not match:
        # Not a partitioned drive file: log and skip, do not fail
        print(json.dumps({"skipped": key, "reason": "no date=YYYY-MM-DD in key"}))
        return {"started": False}

    date = match.group(1)
    pipeline_input = {
        "date": date,
        "raw_path": f"s3://{bucket}/drives/date={date}/",
        "source_key": key,
    }

    # Execution names must be unique; the date prefix makes them easy to find
    execution = sfn.start_execution(
        stateMachineArn=STATE_MACHINE_ARN,
        name=f"{date}-{uuid.uuid4().hex[:12]}",
        input=json.dumps(pipeline_input),
    )
    print(json.dumps({"started": execution["executionArn"], **pipeline_input}))
    return {"started": True, "executionArn": execution["executionArn"]}
