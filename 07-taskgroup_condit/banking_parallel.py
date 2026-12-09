from airflow.sdk import dag, task

@dag(
    dag_id="banking_parallel_risk_ingestion",
    description="Parallel banking data ingestion across API, DB, and S3 with XCom fan-in",
    schedule=None,
    catchup=False,
    default_args={
        "owner": "RK",
    },
)
def banking_parallel_risk_ingestion():

    @task.bash
    def preflight_check():
        return "echo 'Starting parallel banking feed ingestion...'"

    @task.python
    def fetch_card_api():
        data = {"source": "card_auth_api", "auth_refs": ["AUTH-101", "AUTH-102", "AUTH-103"]}
        return data

    @task.python
    def fetch_core_db():
        data = {"source": "core_banking_db", "account_ids": ["ACCT-8801", "ACCT-8802", "ACCT-8803"]}
        return data

    @task.python
    def fetch_s3_settlements():
        data = {"source": "s3_clearing_bucket", "batch_files": ["CLR-01.csv", "CLR-02.csv", "CLR-03.csv"]}
        return data

    @task.python
    def consolidate_banking_data(ti):
        api_data = ti.xcom_pull(task_ids="fetch_card_api", key="return_value")
        db_data = ti.xcom_pull(task_ids="fetch_core_db", key="return_value")
        s3_data = ti.xcom_pull(task_ids="fetch_s3_settlements", key="return_value")

        print("Consolidating Card API Data:", api_data)
        print("Consolidating Core DB Data:", db_data)
        print("Consolidating S3 Settlement Data:", s3_data)

    start_check = preflight_check()
    card_data = fetch_card_api()
    core_data = fetch_core_db()
    s3_data = fetch_s3_settlements()

    start_check >> [card_data, core_data, s3_data] >> consolidate_banking_data()

parallel_dag_rec = banking_parallel_risk_ingestion()