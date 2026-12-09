import importlib.util
from datetime import datetime, timedelta
from airflow.decorators import dag
from airflow.operators.python import PythonOperator

# Load etl_process from your external script path (handles hyphens in filename)
script_path = '/opt/airflow/outputs/etl-python-script.py'
spec = importlib.util.spec_from_file_location('etl_script', script_path)
etl_script = importlib.util.module_from_spec(spec)
spec.loader.exec_module(etl_script)


@dag(
    dag_id='postgres_etl_dag',
    description='A PostgreSQL ETL DAG',
    schedule=None,
    start_date=datetime(2026, 12, 9),
    catchup=False,
    default_args={
        'owner': 'RK',
        'depends_on_past': False,
        'email_on_failure': False,
        'email_on_retry': False,
        'retries': 1,
        'retry_delay': timedelta(minutes=1),
    },
)
def postgres_etl_dag():
    PythonOperator(
        task_id='run_etl_postgres',
        python_callable=etl_script.etl_process,
    )

mydag = postgres_etl_dag()