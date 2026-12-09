from airflow.sdk import dag, task

@dag(
    dag_id="transaction_banking_single_market_parallel",
    description="Parallel transaction banking feed ingestion across payment rails and accounts",
    schedule=None,
    catchup=False,
    default_args={
        "owner": "RK",
    },
)
def transaction_banking_single_market_parallel():

    @task.bash
    def task_bash():
        return "echo 'Starting parallel transaction banking ingestion for cash and payment feeds...'"

    @task.python
    def fetch_upi_payments():
        data = {
            "channel": "UPI",
            "batches": ["UPI-SET-101", "UPI-SET-102", "UPI-SET-103"],
        }
        return data

    @task.python
    def fetch_neft_rtgs():
        data = {
            "channel": "NEFT_RTGS",
            "batches": ["NEFT-CLR-201", "RTGS-CLR-202", "NEFT-CLR-203"],
        }
        return data

    @task.python
    def fetch_corporate_accounts():
        data = {
            "channel": "CORPORATE_CASH",
            "batches": ["CA-SWEEP-301", "CA-SWEEP-302", "CA-SWEEP-303"],
        }
        return data

    @task.python
    def process_data(ti):
        upi_data = ti.xcom_pull(task_ids="fetch_upi_payments", key="return_value")
        neft_data = ti.xcom_pull(task_ids="fetch_neft_rtgs", key="return_value")
        ca_data = ti.xcom_pull(task_ids="fetch_corporate_accounts", key="return_value")

        print("Processing UPI Settlement Feed:", upi_data)
        print("Processing NEFT/RTGS Clearing Feed:", neft_data)
        print("Processing Corporate Account Feed:", ca_data)

    bash_step = task_bash()
    upi_task = fetch_upi_payments()
    neft_task = fetch_neft_rtgs()
    ca_task = fetch_corporate_accounts()

    bash_step >> [upi_task, neft_task, ca_task] >> process_data()

parallel_dag_rec = transaction_banking_single_market_parallel()