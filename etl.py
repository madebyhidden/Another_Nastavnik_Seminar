import os
import sys
import json
import tempfile
import pandas as pd
from sqlalchemy import create_engine
import boto3

db_host = os.getenv("DB_HOST", "localhost")
db_port = os.getenv("DB_PORT", "5432")
db_name = os.getenv("DB_NAME", "oil_db")
db_user = os.getenv("DB_USER", "oil_user")
db_pass = os.getenv("DB_PASSWORD", "oil_password")

s3_endpoint = os.getenv("S3_ENDPOINT", "http://localhost:9000")
s3_access = os.getenv("AWS_ACCESS_KEY_ID", "minioadmin")
s3_secret = os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin")
bucket_name = "oil-data-lake"

test_mode = os.getenv("TEST_MODE", "0") == "1" or len(sys.argv) > 1 and sys.argv[1] == "--test"

if test_mode:
    engine = create_engine("sqlite:///test_oil.db")
else:
    engine = create_engine(f"postgresql://{db_user}:{db_pass}@{db_host}:{db_port}/{db_name}")

s3 = None
if not test_mode:
    try:
        s3 = boto3.client(
            "s3",
            endpoint_url=s3_endpoint,
            aws_access_key_id=s3_access,
            aws_secret_access_key=s3_secret
        )
    except:
        s3 = None

wm_file = "watermarks.json"
if os.path.exists(wm_file):
    with open(wm_file, "r") as f:
        watermarks = json.load(f)
else:
    watermarks = {}

tables = {
    "wells": "well_id",
    "production": "date",
    "well_telemetry": "timestamp",
    "well_targets": "date",
    "pumps": "pump_id",
    "pump_sensors": "timestamp",
    "pump_failures": "failure_date",
    "drivers": "driver_id",
    "vehicles": "vehicle_id",
    "deliveries": "date",
    "oil_stations": "station_id"
}

def check_dq(df, name):
    print(f"--- DQ for {name} ---")
    null_pct = df.isnull().mean() * 100
    for col, val in null_pct.items():
        if val > 0:
            print(f"  {col}: NULL % = {val:.2f}%")
    
    num_cols = df.select_dtypes(include=["number"]).columns
    for col in num_cols:
        col_mean = df[col].mean()
        col_std = df[col].std()
        if pd.notnull(col_std) and col_std > 0:
            outliers = df[abs(df[col] - col_mean) > 3 * col_std]
            if len(outliers) > 0:
                print(f"  {col}: {len(outliers)} outliers (> 3 std)")

def save_data(df, name, partition_cols=None):
    if test_mode:
        local_dir = f"./minio_mock/{bucket_name}/{name}"
        os.makedirs(local_dir, exist_ok=True)
        if partition_cols:
            df.to_parquet(local_dir, partition_cols=partition_cols, index=False)
        else:
            df.to_parquet(f"{local_dir}/data.parquet", index=False)
    else:
        with tempfile.TemporaryDirectory() as tmpdir:
            if partition_cols:
                df.to_parquet(tmpdir, partition_cols=partition_cols, index=False)
                for root, dirs, files in os.walk(tmpdir):
                    for file in files:
                        local_path = os.path.join(root, file)
                        rel_path = os.path.relpath(local_path, tmpdir)
                        s3_key = f"{name}/{rel_path}"
                        s3.upload_file(local_path, bucket_name, s3_key)
            else:
                tmp_file = os.path.join(tmpdir, "data.parquet")
                df.to_parquet(tmp_file, index=False)
                s3.upload_file(tmp_file, bucket_name, f"{name}/data.parquet")

def run_etl():
    new_wms = watermarks.copy()
    
    for tbl, col in tables.items():
        query = f"SELECT * FROM {tbl}"
        last_val = watermarks.get(tbl)
        
        if last_val and tbl in ["production", "well_telemetry", "pump_sensors", "deliveries", "pump_failures"]:
            query += f" WHERE {col} > '{last_val}'"
            
        try:
            df = pd.read_sql(query, engine)
        except Exception as e:
            print(f"Error reading {tbl}: {e}")
            continue
            
        if df.empty:
            print(f"No new data for {tbl}")
            continue
            
        check_dq(df, tbl)
        
        parts = None
        if tbl == "production":
            df["date_str"] = pd.to_datetime(df["date"]).dt.strftime("%Y-%m-%d")
            parts = ["date_str"]
        elif tbl == "well_telemetry":
            df["date_str"] = pd.to_datetime(df["timestamp"]).dt.strftime("%Y-%m-%d")
            parts = ["date_str"]
        elif tbl == "pump_sensors":
            df["date_str"] = pd.to_datetime(df["timestamp"]).dt.strftime("%Y-%m-%d")
            parts = ["date_str"]
        elif tbl == "deliveries":
            df["date_str"] = pd.to_datetime(df["date"]).dt.strftime("%Y-%m-%d")
            parts = ["date_str"]
            
        save_data(df, tbl, parts)
        
        if tbl in ["production", "well_telemetry", "pump_sensors", "deliveries", "pump_failures"]:
            max_val = str(df[col].max())
            new_wms[tbl] = max_val
            
    with open(wm_file, "w") as f:
        json.dump(new_wms, f)

if __name__ == "__main__":
    run_etl()
