from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_ROOT = "/workspaces/banking-transactions-pipeline"

default_args = {
    "owner": "zakheni",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="banking_transactions_databricks_etl",
    default_args=default_args,
    description="End-to-end S3 -> Databricks -> dbt Core (SCD2 & Incremental Marts) pipeline",
    schedule="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    tags=["fintech", "databricks", "dbt", "scd2"],
) as dag:

    extract_load_s3 = BashOperator(
        task_id="extract_kaggle_to_s3_parquet",
        bash_command=f"python3 {PROJECT_ROOT}/scripts/ingest_to_s3.py",
    )

    load_databricks_bronze = BashOperator(
        task_id="load_s3_to_databricks_bronze",
        bash_command=f"python3 {PROJECT_ROOT}/scripts/load_s3_to_databricks.py",
    )

    dbt_deps = BashOperator(
        task_id="dbt_install_packages",
        bash_command=f"cd {PROJECT_ROOT}/dbt_project && dbt deps --profiles-dir .",
    )

    dbt_build_medallion = BashOperator(
        task_id="dbt_build_silver_scd2_gold",
        bash_command=f"cd {PROJECT_ROOT}/dbt_project && dbt build --profiles-dir .",
    )

    extract_load_s3 >> load_databricks_bronze >> dbt_deps >> dbt_build_medallion
