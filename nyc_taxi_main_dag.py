from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import sys
import os

# เพิ่ม Path เพื่อให้ Airflow หาโฟลเดอร์ NYC_TAXI เจอ (กรณีรันบน Docker)
sys.path.insert(0, os.path.abspath(os.path.dirname(__file__)))

# Import ฟังก์ชันจากโฟลเดอร์ NYC_TAXI
from NYC_TAXI.ingest import ingest_taxi_data
from NYC_TAXI.clean import clean_taxi_data
from NYC_TAXI.transform import transform_taxi_data
from NYC_TAXI.load import load_taxi_model

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2026, 3, 1),
    'retries': 1,
}

with DAG(
    'nyc_taxi_pipeline_v1',
    default_args=default_args,
    schedule='@daily',
    catchup=False
) as dag:

    t1 = PythonOperator(task_id='ingest', python_callable=ingest_taxi_data)
    t2 = PythonOperator(task_id='clean', python_callable=clean_taxi_data)
    t3 = PythonOperator(task_id='transform', python_callable=transform_taxi_data)
    t4 = PythonOperator(task_id='load', python_callable=load_taxi_model)

    t1 >> t2 >> t3 >> t4