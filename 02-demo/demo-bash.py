from datetime import datetime
from airflow.decorators import dag
from airflow.operators.bash import BashOperator

@dag(
    dag_id="ETL_bash_operator",    
    schedule=None,
    catchup=False,
    default_args={"owner": "RK"},
)
def etl_bash():
    extract = BashOperator(
        task_id="extract_bash",
        bash_command='cut -d":" -f1,3,6 /etc/passwd > /opt/airflow/outputs/extracted-data.txt',
    )

    transform = BashOperator(
        task_id="transform_bash",
        bash_command='tr ":" "," < /opt/airflow/outputs/extracted-data.txt > /opt/airflow/outputs/transformed-data.csv',
    )

    extract >> transform

mydag = etl_bash()