import io
import json
import os
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from mypy_boto3_s3.client import S3Client

RAW_BUCKET = "raw"


def make_s3_client() -> S3Client:
    return boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT_URL"],
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name="us-east-1",
    )


@dataclass(frozen=True)
class RawJob:
    vendor: str
    board_slug: str
    job_id: str
    raw: str
    ingested_at: datetime
    logical_date: date


def to_raw_job(
    vendor: str,
    board_slug: str,
    job: dict[str, Any],
    ingested_at: datetime,
    logical_date: date,
) -> RawJob:
    return RawJob(
        vendor=vendor,
        board_slug=board_slug,
        job_id=str(job.get("id", "")),
        raw=json.dumps(job, ensure_ascii=False, separators=(",", ":")),
        ingested_at=ingested_at,
        logical_date=logical_date,
    )

def build_object_key(
    vendor: str,
    logical_date: date,
    part: int = 0,
) -> str:
    return (
        f"ats/vendor={vendor}/dt={logical_date.isoformat()}/part-{part:05d}.parquet"
    )


def write_parquet(
    client: S3Client,
    jobs: list[RawJob],
    key: str,
    bucket: str = RAW_BUCKET,
) -> int:
    if not jobs:
        return 0

    table = pa.table(
        {
            "vendor": [j.vendor for j in jobs],
            "board_slug": [j.board_slug for j in jobs],
            "job_id": [j.job_id for j in jobs],
            "raw": [j.raw for j in jobs],
            "ingested_at": [j.ingested_at for j in jobs],
            "logical_date": [j.logical_date for j in jobs],
        }
    )

    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="zstd")
    body = buffer.getvalue()

    client.put_object(Bucket=bucket, Key=key, Body=body)
    return len(body)
