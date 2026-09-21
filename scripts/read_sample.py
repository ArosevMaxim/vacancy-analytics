import io
import json

import pyarrow.parquet as pq
from dotenv import load_dotenv

from vacancy_analytics.storage import RAW_BUCKET, make_s3_client

KEY = "ats/vendor=lever/dt=2026-09-18/part-00000.parquet"


def main() -> None:
    load_dotenv()
    s3 = make_s3_client()

    body = s3.get_object(Bucket=RAW_BUCKET, Key=KEY)["Body"].read()
    table = pq.read_table(io.BytesIO(body))

    print(f"Строк: {table.num_rows}")
    print(f"Схема:\n{table.schema}\n")

    first = table.slice(0, 1).to_pylist()[0]
    print(f"vendor: {first['vendor']}")
    print(f"board_slug: {first['board_slug']}")
    print(f"job_id: {first['job_id']}")
    print(f"ingested_at: {first['ingested_at']}")
    print(f"logical_date: {first['logical_date']}")

    job = json.loads(first["raw"])
    print(f"\nПоля внутри raw: {len(job)}")
    print(f"Заголовок: {job.get('text') or job.get('title')}")
    print(f"salaryRange: {job.get('salaryRange')}")


if __name__ == "__main__":
    main()
