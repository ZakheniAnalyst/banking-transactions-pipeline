import io
import os
import boto3
import pyarrow.parquet as pq
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState

BUCKET_NAME = "zakheni-banking"
S3_PREFIX = "raw/banking_transactions/"
CATALOG = "workspace"
VOLUME_PATH = f"/Volumes/{CATALOG}/bronze/raw_landing"

TABLES = [
    "accounts", "branches", "card_transactions", "cards", "customers",
    "employees", "loan_payments", "loans", "support_tickets", "transactions"
]

def run_sql(w: WorkspaceClient, warehouse_id: str, sql: str):
    resp = w.statement_execution.execute_statement(
        warehouse_id=warehouse_id,
        statement=sql,
        wait_timeout="50s"
    )
    if resp.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"SQL failed: {sql}\nError: {resp.status.error}")
    return resp

def main() -> None:
    host = os.environ["DATABRICKS_HOST"].replace("https://", "").strip("/")
    token = os.environ["DATABRICKS_TOKEN"]
    http_path = os.environ["DATABRICKS_HTTP_PATH"]
    warehouse_id = http_path.split("/")[-1]

    w = WorkspaceClient(host=f"https://{host}", token=token)
    s3 = boto3.client("s3", region_name=os.getenv("AWS_DEFAULT_REGION", "eu-north-1"))

    print("1. Creating schemas and Unity Catalog landing volume...")
    for schema in ["bronze", "silver", "snapshots", "gold"]:
        run_sql(w, warehouse_id, f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")
    run_sql(w, warehouse_id, f"CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.raw_landing")

    print("2. Loading S3 Parquet files into Bronze Delta tables...")
    resp = s3.list_objects_v2(Bucket=BUCKET_NAME, Prefix=S3_PREFIX)
    parquet_keys = {
        obj["Key"].split("/")[2]: obj["Key"]
        for obj in resp.get("Contents", [])
        if obj["Key"].endswith(".parquet")
    }

    for table in TABLES:
        s3_key = parquet_keys[table]
        parquet_bytes = s3.get_object(Bucket=BUCKET_NAME, Key=s3_key)["Body"].read()
        expected_rows = pq.read_metadata(io.BytesIO(parquet_bytes)).num_rows
        vol_file = f"{VOLUME_PATH}/{table}.parquet"

        w.files.upload(vol_file, io.BytesIO(parquet_bytes), overwrite=True)

        run_sql(w, warehouse_id, f"DROP TABLE IF EXISTS {CATALOG}.bronze.{table}")
        run_sql(w, warehouse_id, f"""
            CREATE TABLE {CATALOG}.bronze.{table}
            AS SELECT * FROM parquet.`{vol_file}`
        """)

        count_resp = run_sql(w, warehouse_id, f"SELECT COUNT(*) FROM {CATALOG}.bronze.{table}")
        loaded_rows = int(count_resp.result.data_array[0][0])
        assert loaded_rows == expected_rows, (
            f"Row mismatch on {table}: expected {expected_rows}, got {loaded_rows}"
        )
        print(f"[OK] {CATALOG}.bronze.{table:<18} | {loaded_rows:>10,} rows validated")

    print("\nAll 10 Bronze Delta tables loaded and row-validated!")

if __name__ == "__main__":
    main()
