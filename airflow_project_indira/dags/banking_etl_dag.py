from datetime import datetime, timedelta
import os
import csv
import subprocess
import duckdb

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator


# ============================================================================
# CONSTANTS & PATH CONFIGURATION
# ============================================================================

BASE_DIR = os.environ.get("AIRFLOW_HOME", "/opt/airflow")

DBT_PROJECT_DIR = os.path.join(BASE_DIR, "dbt", "banking_dw")
DUCKDB_PATH = os.path.join(DBT_PROJECT_DIR, "dev.duckdb")

DATA_DIR = os.path.join(BASE_DIR, "data")
RAW_DIR = os.path.join(DATA_DIR, "raw")
PROCESSED_DIR = os.path.join(DATA_DIR, "processed")

os.makedirs(RAW_DIR, exist_ok=True)
os.makedirs(PROCESSED_DIR, exist_ok=True)


# ============================================================================
# TASK 1 – EXTRACT DATA FROM DUCKDB
# ============================================================================

def extract_data_func(**context):
    import duckdb

    print("=" * 80)
    print("TASK 1 – EXTRACT DATA")
    print("=" * 80)

    print(f"Connecting to DuckDB (read-only) → {DUCKDB_PATH}")

    # READ ONLY → supaya tidak terjadi lock
    con = duckdb.connect(DUCKDB_PATH, read_only=True)

    # Cek apakah tabel ada
    tables = con.execute("SHOW TABLES").fetchall()
    table_names = [t[0] for t in tables]

    if "fact_transaction" not in table_names:
        con.close()
        raise ValueError("Tabel 'fact_transaction' tidak ditemukan di DuckDB.")

    # query = """
    #     SELECT
    #         transaction_id,
    #         account_id,
    #         transaction_date,
    #         transaction_time,
    #         transaction_type,
    #         amount,
    #         balance_after,
    #         merchant_name,
    #         merchant_category,
    #         channel,
    #         location,
    #         status
    #     FROM fact_transaction
    # """
    
    query = """
        SELECT
            transaction_key,
            transaction_id,
            account_id,
            transaction_date,
            transaction_time
        FROM fact_transaction
    """


    try:
        df = con.execute(query).fetch_df()
    finally:
        con.close()

    print(f"Extracted rows: {len(df)}")

    # Konversi datetime → string supaya bisa masuk XCom
    for col in df.columns:
        if "datetime" in str(df[col].dtype):
            df[col] = df[col].astype(str)

    records = df.to_dict(orient="records")
    context["ti"].xcom_push(key="raw_transactions", value=records)

    print("✓ Data pushed to XCom (raw_transactions)")


# ============================================================================
# TASK 2 – SAVE RAW CSV
# ============================================================================

def save_raw_csv_func(**context):

    print("=" * 80)
    print("TASK 2 – SAVE RAW CSV")
    print("=" * 80)

    records = context["ti"].xcom_pull(
        key="raw_transactions",
        task_ids="extract_data"
    )

    if not records:
        raise ValueError("No records found in XCom from extract_data task.")

    output_path = os.path.join(RAW_DIR, "transactions_raw.csv")

    fieldnames = list(records[0].keys())
    with open(output_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(records)

    print(f"✓ Saved {len(records)} rows to → {output_path}")


# ============================================================================
# TASK 3 – RUN DBT TRANSFORM (SUBPROCESS)
# ============================================================================

def run_dbt_transform_func():

    print("=" * 80)
    print("TASK 3 – RUN DBT TRANSFORM")
    print("=" * 80)

    cmd = ["dbt", "run", "--profiles-dir", DBT_PROJECT_DIR]

    result = subprocess.run(cmd, cwd=DBT_PROJECT_DIR, capture_output=True, text=True)

    print("STDOUT:\n", result.stdout)
    print("STDERR:\n", result.stderr)

    if result.returncode != 0:
        raise RuntimeError("dbt run failed")

    print("✓ DBT Transform completed")


# ============================================================================
# TASK 4 – VALIDATE OUTPUT
# ============================================================================

# def validate_output_func():

#     print("=" * 80)
#     print("TASK 4 – VALIDATE DBT OUTPUT")
#     print("=" * 80)

#     fact_path = os.path.join(PROCESSED_DIR, "fact_transactions.csv")

#     if not os.path.exists(fact_path):
#         raise FileNotFoundError(f"DBT output not found: {fact_path}")

#     rows = []
#     with open(fact_path, newline="") as f:
#         reader = csv.DictReader(f)
#         for row in reader:
#             rows.append(row)

#     if len(rows) == 0:
#         raise ValueError("fact_transactions.csv is empty")

#     print(f"✓ Number of records: {len(rows)}")

#     required_cols = [
#         "transaction_key",
#         "transaction_id",
#         "account_id",
#         "transaction_date",
#         "transaction_time",
#         "amount",
#     ]

#     missing = set(required_cols) - set(rows[0].keys())

#     if missing:
#         raise ValueError(f"Missing required columns: {missing}")

#     print("✓ Column validation OK")

#     null_tx = sum(1 for r in rows if not str(r["transaction_id"]).strip())
#     if null_tx > 0:
#         raise ValueError(f"{null_tx} empty transaction_id found")

#     print("✓ transaction_id valid")
#     print("✓ Validation completed successfully")

# def validate_output_func(**context):
#     con = duckdb.connect("/opt/airflow/dbt/banking_dw/dev.duckdb")
#     result = con.execute("SELECT COUNT(*) FROM fact_transactions").fetchone()[0]

#     if result == 0:
#         raise ValueError("DBT table fact_transactions is empty!")
    
#     print(f"Validation passed → table has {result} rows.")

def validate_output_func(**context):
    con = duckdb.connect("/opt/airflow/dbt/banking_dw/dev.duckdb")

    # Pastikan tabel fact_transaction ada
    tables = con.execute("SHOW TABLES").fetchall()
    table_names = [t[0] for t in tables]

    if "fact_transaction" not in table_names:
        raise ValueError("DBT table fact_transaction does not exist!")

    # Validasi jumlah baris
    count = con.execute("SELECT COUNT(*) FROM fact_transaction").fetchone()[0]

    if count == 0:
        raise ValueError("DBT table fact_transaction is empty!")

    print(f"Validation passed → fact_transaction berisi {count} baris.")


# ============================================================================
# DAG CONFIGURATION
# ============================================================================

default_args = {
    "owner": "indira",
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
}

with DAG(
    dag_id="banking_etl_dag",
    description="Full ETL + dbt pipeline for banking data",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    tags=["exam", "banking", "etl", "dbt"],
) as dag:

    extract_data = PythonOperator(
        task_id="extract_data",
        python_callable=extract_data_func,
    )

    save_raw_csv = PythonOperator(
        task_id="save_raw_csv",
        python_callable=save_raw_csv_func,
    )

    run_dbt_transform = PythonOperator(
        task_id="run_dbt_transform",
        python_callable=run_dbt_transform_func,
    )

    validate_output = PythonOperator(
        task_id="validate_output",
        python_callable=validate_output_func,
    )

    extract_data >> save_raw_csv >> run_dbt_transform >> validate_output
