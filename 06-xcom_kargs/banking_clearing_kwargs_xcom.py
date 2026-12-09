from datetime import timedelta
from airflow.sdk import dag, task

@dag(
    dag_id="banking_clearing_kwargs_xcom",
    description="Banking clearing batch flow using **kwargs, manual XComs, and @task.bash",
    schedule=None,
    catchup=False,
    default_args={
        "owner": "RK",
    },
)
def banking_clearing_kwargs_xcom():

    @task.python(retries=3, retry_delay=timedelta(seconds=5))
    def fetch_clearing_batch(**kwargs):
        print("Printing kwargs keys : ", list(kwargs.keys()))
        ti = kwargs["ti"]
        # Simulate fetching daily clearing batch metadata from core banking / clearing gateway
        clearing_batch = {
            "channel": "NEFT",
            "batch_ref": "NEFT-CLR-20261209-04",
            "txn_count": 850,
            "total_amount_inr": 42500000.00,
        }
        ti.xcom_push(key="clearing_batch", value=clearing_batch)

    @task.python(retries=3, retry_delay=timedelta(seconds=5))
    def validate_clearing_batch(**kwargs):
        ti = kwargs["ti"]
        pulled_batch = ti.xcom_pull(
            key="clearing_batch",
            task_ids="fetch_clearing_batch",
        )
        processed_summary = (
            f"Validated {pulled_batch['channel']} batch {pulled_batch['batch_ref']} "
            f"({pulled_batch['txn_count']} txns, ₹{pulled_batch['total_amount_inr']:,.2f})"
        )
        print(processed_summary)
        ti.xcom_push(key="validation_status", value="PASSED")

    @task.bash(retries=3, retry_delay=timedelta(seconds=5))
    def log_settlement_audit(**kwargs):
        audit_tag = "CORE-LEDGER-AUDIT"
        return f"""
            echo "Running {audit_tag} check. XCom clearing batch: {{{{ ti.xcom_pull(key='clearing_batch', task_ids='fetch_clearing_batch') }}}}"
        """
    # Define task dependencies
    fetch_clearing_batch() >> validate_clearing_batch() >> log_settlement_audit()

dag = banking_clearing_kwargs_xcom()