"""Encola lotes de accidentes de la demo en AWS Glue."""

import json
from urllib.parse import unquote_plus

import boto3
from botocore.config import Config

BUCKET = "sutran-g5-datos-2026-4821"
PREFIX = "demo/entradas/accidentes/"
JOB = "sutran-pipeline-completo"
SCRIPT = f"s3://{BUCKET}/scripts/demo/incremental/__SCRIPT_VERSION__/sutran_pipeline_incremental.py"
glue = boto3.client("glue", config=Config(connect_timeout=3, read_timeout=5))


def lambda_handler(event, context):
    submitted = []
    for record in event.get("Records", []):
        if not record.get("eventName", "").startswith("ObjectCreated:"):
            continue
        source = record["s3"]
        key = unquote_plus(source["object"]["key"])
        if (
            source["bucket"]["name"] != BUCKET
            or not key.startswith(PREFIX)
            or not key.endswith(".csv")
        ):
            continue
        run = glue.start_job_run(
            JobName=JOB,
            JobRunQueuingEnabled=True,
            Arguments={"--scriptLocation": SCRIPT, "--demo-entrada": key},
        )
        submitted.append({"entrada": key, "job_run_id": run["JobRunId"]})
    result = {"status": "submitted" if submitted else "ignored", "ejecuciones": submitted}
    print(json.dumps(result), flush=True)
    return result
