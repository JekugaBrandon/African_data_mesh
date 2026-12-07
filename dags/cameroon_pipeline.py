from datetime import datetime, time, timedelta
from airflow import DAG 
from airflow.operators.python  import PythonOperator
from airflow.operators.empty import EmptyOperator

def extract_cameroon_data(**context):
    """pulling from HDX/WORLD BANK API."""
    print("Extracting Cameroon humanitarian indicators...")

    return {"records_fetched": 0, "source": "HDX"}

def transform_indicators(**context):
    """cleaning and standardize data"""

    ti = context["ti"]
    extracted = ti.xcom_pull(task_ids="extract")
    print(f"Transforming {extracted['records_fetched']} records from {extracted['source']}")
    return {"records_clean": 0}

def load_to_serving(**context):
    """Will write to data/serving/ and later s3/GCS."""
    ti = context["ti"]
    transformed = ti.xcom_pull(task_ids="transform")
    print(f"Loading {transformed['records_clean']} records to serving layer")

default_args = {
    "owner": "boss",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

with DAG(
    dag_id="cameroon_development_indicators",
    description="Ingest, transform, and serve Cameroon development data",
    default_args=default_args,
    start_date=datetime(2026, 1, 1), 
    schedule="@daily",
    catchup=False,
    tags=["cameroon", "africa", "humanitarian"],
) as dag:

    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    extract = PythonOperator(
        task_id="extract",
        python_callable=extract_cameroon_data,
    )

    transform = PythonOperator(
        task_id="transform",
        python_callable=transform_indicators
    )

    load = PythonOperator(
        task_id="load",
        python_callable=load_to_serving,
    )

    start >> extract >> transform >> load >> end