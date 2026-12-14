import io
import os
import re
import shutil
from datetime import datetime, timezone
import boto3
import pandas as pd
from kaggle.api.kaggle_api_extended import KaggleApi

DATASET_SLUG = "vivekmali1436/banking-transactions-dataset"
BUCKET_NAME = "zakheni-banking"
REGION = os.getenv("AWS_DEFAULT_REGION", "eu-north-1")
S3_PREFIX = "raw/banking_transactions"
TMP_DIR = "/tmp/banking_raw"


def normalize_table_name(filename: str) -> str:
    stem = os.path.splitext(filename)[0].strip().lower()
    return re.sub(r"[^a-z0-9]+", "_", stem).strip("_")


def download_and_extract() -> list[str]:
    os.makedirs(TMP_DIR, exist_ok=True)
    api = KaggleApi()
    api.authenticate()
    print(f"Downloading {DATASET_SLUG}...")
    api.dataset_download_files(DATASET_SLUG, path=TMP_DIR, unzip=True)
    csv_files = sorted([f for f in os.listdir(TMP_DIR) if f.lower().endswith(".csv")])
    assert len(csv_files) == 10, f"Expected 10 CSVs, found {len(csv_files)}: {csv_files}"
    return csv_files


def upload_and_validate(csv_files: list[str]) -> None:
    s3 = boto3.client("s3", region_name=REGION)
    load_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    manifest = []

    for csv_name in csv_files:
        table_name = normalize_table_name(csv_name)
        local_path = os.path.join(TMP_DIR, csv_name)

        df = pd.read_csv(local_path, low_memory=False)
        source_rows = len(df)
        assert source_rows > 0, f"{csv_name} is empty!"

        df["_ingested_at_utc"] = datetime.now(timezone.utc).isoformat()
        df["_source_file"] = csv_name

        parquet_buffer = io.BytesIO()
        df.to_parquet(parquet_buffer, index=False, engine="pyarrow")
        parquet_bytes = parquet_buffer.getvalue()

        s3_key = f"{S3_PREFIX}/{table_name}/load_date={load_date}/{table_name}.parquet"
        s3.put_object(Bucket=BUCKET_NAME, Key=s3_key, Body=parquet_bytes)

        head = s3.head_object(Bucket=BUCKET_NAME, Key=s3_key)
        assert head["ContentLength"] == len(parquet_bytes), (
            f"Byte mismatch on {s3_key}: expected {len(parquet_bytes)}, got {head['ContentLength']}"
        )

        obj = s3.get_object(Bucket=BUCKET_NAME, Key=s3_key)
        s3_df = pd.read_parquet(io.BytesIO(obj["Body"].read()))
        assert len(s3_df) == source_rows, (
            f"Row count mismatch on {table_name}: source={source_rows}, s3={len(s3_df)}"
        )

        manifest.append(
            {
                "table": table_name,
                "rows_validated": source_rows,
                "size_mb": round(len(parquet_bytes) / (1024 * 1024), 2),
                "s3_uri": f"s3://{BUCKET_NAME}/{s3_key}",
            }
        )
        print(f"[OK] {table_name:<20} | {source_rows:>10,} rows | {manifest[-1]['size_mb']:>6.2f} MB -> {s3_key}")

    manifest_df = pd.DataFrame(manifest)
    manifest_key = f"{S3_PREFIX}/_manifests/manifest_{load_date}.csv"
    s3.put_object(
        Bucket=BUCKET_NAME,
        Key=manifest_key,
        Body=manifest_df.to_csv(index=False).encode("utf-8"),
    )
    print(f"\nAll 10 tables validated. Manifest saved to s3://{BUCKET_NAME}/{manifest_key}")


if __name__ == "__main__":
    try:
        files = download_and_extract()
        upload_and_validate(files)
    finally:
        shutil.rmtree(TMP_DIR, ignore_errors=True)
        print("Cleaned up /tmp/banking_raw.")
