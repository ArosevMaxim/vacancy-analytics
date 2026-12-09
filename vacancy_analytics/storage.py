from __future__ import annotations

import io
import json
import os
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

if TYPE_CHECKING:
    from mypy_boto3_s3.client import S3Client

RAW_BUCKET = "raw"
JOBS_DATASET = "jobs"
BOARDS_DATASET = "boards"

RAW_JOB_SCHEMA = pa.schema(
    [
        ("vendor", pa.string()),
        ("board_slug", pa.string()),
        ("job_id", pa.string()),
        ("raw", pa.string()),
        ("ingested_at", pa.timestamp("us", tz="UTC")),
        ("logical_date", pa.date32()),
    ]
)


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
    job_id: str | None = None,
) -> RawJob:
    return RawJob(
        vendor=vendor,
        board_slug=board_slug,
        job_id=job_id if job_id is not None else str(job.get("id", "")),
        raw=json.dumps(job, ensure_ascii=False, separators=(",", ":")),
        ingested_at=ingested_at,
        logical_date=logical_date,
    )


def partition_prefix(dataset: str, vendor: str, logical_date: date) -> str:
    return f"{dataset}/vendor={vendor}/dt={logical_date.isoformat()}/"


def build_object_key(vendor: str, logical_date: date, part: int = 0) -> str:
    return f"{partition_prefix(JOBS_DATASET, vendor, logical_date)}part-{part:05d}.parquet"


def list_keys(client: S3Client, prefix: str, bucket: str = RAW_BUCKET) -> list[str]:
    paginator = client.get_paginator("list_objects_v2")
    keys: list[str] = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        keys.extend(obj["Key"] for obj in page.get("Contents", []))
    return sorted(keys)


def delete_keys(client: S3Client, keys: list[str], bucket: str = RAW_BUCKET) -> int:
    for i in range(0, len(keys), 1000):
        client.delete_objects(
            Bucket=bucket,
            Delete={"Objects": [{"Key": k} for k in keys[i : i + 1000]]},
        )
    return len(keys)


def write_parquet(
    client: S3Client,
    jobs: list[RawJob],
    key: str,
    bucket: str = RAW_BUCKET,
    *,
    schema: pa.Schema | None = None,
) -> int:
    if not jobs and schema is None:
        return 0

    table = pa.table(
        {
            "vendor": [j.vendor for j in jobs],
            "board_slug": [j.board_slug for j in jobs],
            "job_id": [j.job_id for j in jobs],
            "raw": [j.raw for j in jobs],
            "ingested_at": [j.ingested_at for j in jobs],
            "logical_date": [j.logical_date for j in jobs],
        },
        schema=schema,
    )

    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="zstd")
    body = buffer.getvalue()

    client.put_object(Bucket=bucket, Key=key, Body=body)
    return len(body)


def require_board_partition_layout(
    client: S3Client,
    vendor: str,
    logical_date: date,
    bucket: str = RAW_BUCKET,
) -> None:
    prefix = partition_prefix(JOBS_DATASET, vendor, logical_date)
    if list_keys(client, f"{prefix}part-", bucket):
        raise ValueError(f"{vendor}/{logical_date}: партиция записана в старом формате")


def write_board_partition(
    client: S3Client,
    vendor: str,
    logical_date: date,
    board_slug: str,
    jobs: list[RawJob],
    bucket: str = RAW_BUCKET,
) -> tuple[str, int]:
    expected = (vendor, logical_date, board_slug)
    if any((job.vendor, job.logical_date, job.board_slug) != expected for job in jobs):
        raise ValueError(f"{vendor}/{logical_date}/{board_slug}: запись из другой доски")

    prefix = partition_prefix(JOBS_DATASET, vendor, logical_date)
    key = f"{prefix}board={quote(board_slug, safe='')}/jobs.parquet"
    size = write_parquet(client, jobs, key, bucket, schema=RAW_JOB_SCHEMA)
    return key, size


def batched(items: Iterable[RawJob], size: int) -> Iterator[list[RawJob]]:
    batch: list[RawJob] = []
    for item in items:
        batch.append(item)
        if len(batch) >= size:
            yield batch
            batch = []
    if batch:
        yield batch


def write_partition(
    client: S3Client,
    jobs: Iterable[RawJob],
    vendor: str,
    logical_date: date,
    batch_size: int = 5_000,
    bucket: str = RAW_BUCKET,
) -> list[tuple[str, int]]:
    written: list[tuple[str, int]] = []
    for part, chunk in enumerate(batched(jobs, batch_size)):
        key = build_object_key(vendor, logical_date, part)
        size = write_parquet(client, chunk, key, bucket)
        written.append((key, size))
    return written


def clear_partition(
    client: S3Client,
    vendor: str,
    logical_date: date,
    bucket: str = RAW_BUCKET,
) -> int:
    keys = list_keys(client, partition_prefix(JOBS_DATASET, vendor, logical_date), bucket)
    return delete_keys(client, keys, bucket)


def write_board_statuses(
    client: S3Client,
    statuses: list[tuple[str, str]],
    vendor: str,
    logical_date: date,
    ingested_at: datetime,
    bucket: str = RAW_BUCKET,
    *,
    failure_reasons: dict[str, str] | None = None,
) -> str:
    key = f"{partition_prefix(BOARDS_DATASET, vendor, logical_date)}boards.parquet"
    reasons = failure_reasons or {}
    table = pa.table(
        {
            "vendor": [vendor] * len(statuses),
            "board_slug": [slug for slug, _ in statuses],
            "status": [status for _, status in statuses],
            "ingested_at": [ingested_at] * len(statuses),
            "logical_date": [logical_date] * len(statuses),
            "failure_reason": pa.array(
                [reasons.get(slug) for slug, _ in statuses],
                type=pa.string(),
            ),
        }
    )
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="zstd")
    client.put_object(Bucket=bucket, Key=key, Body=buffer.getvalue())
    return key


def parse_partition_date(key: str) -> date | None:
    for part in key.split("/"):
        if part.startswith("dt="):
            try:
                return date.fromisoformat(part[3:])
            except ValueError:
                return None
    return None


def prune_lake(
    client: S3Client,
    today: date,
    keep_daily_days: int = 30,
    bucket: str = RAW_BUCKET,
) -> dict[str, int]:
    cutoff = today - timedelta(days=keep_daily_days)
    doomed: list[str] = []
    for dataset in (JOBS_DATASET, BOARDS_DATASET):
        for key in list_keys(client, f"{dataset}/", bucket):
            partition_date = parse_partition_date(key)
            if partition_date is None or partition_date >= cutoff:
                continue
            if partition_date.weekday() == 0:
                continue
            doomed.append(key)
    return {"deleted": delete_keys(client, doomed, bucket), "scanned": len(doomed)}