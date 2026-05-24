from datetime import datetime, timedelta
import os
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "student",
    "depends_on_past": False,
    "start_date": datetime(2026, 5, 1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

def etl_func():
    import sys
    sys.path.append("/opt/airflow/dags")
    import etl
    etl.run_etl()

def run_notebook(nb_name):
    import nbformat
    from nbclient import NotebookClient
    
    nb_path = f"/opt/airflow/work/notebooks/{nb_name}.ipynb"
    with open(nb_path, "r", encoding="utf-8") as f:
        nb = nbformat.read(f, as_version=4)
        
    client = NotebookClient(nb, timeout=600, kernel_name="python3")
    client.execute()
    
    with open(nb_path, "w", encoding="utf-8") as f:
        nbformat.write(nb, f)

dag = DAG(
    "oil_pipeline",
    default_args=default_args,
    description="Oil Big Data and ML Pipeline",
    schedule_interval=timedelta(days=1),
    catchup=False,
)

t1 = PythonOperator(
    task_id="etl_postgres_to_minio",
    python_callable=etl_func,
    dag=dag,
)

t2 = PythonOperator(
    task_id="run_analytics_notebook",
    python_callable=run_notebook,
    op_args=["analytics"],
    dag=dag,
)

t3 = PythonOperator(
    task_id="run_ml_models_notebook",
    python_callable=run_notebook,
    op_args=["ml_models"],
    dag=dag,
)

t1 >> t2 >> t3
