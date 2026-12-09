from airflow.sdk import dag, task
from airflow.operators.bash import BashOperator


@dag(
    dag_id='banking_fx_settlement_xcoms',
    description='Abanking_fx_settlement_xcoms & ti',
    schedule=None,    
    catchup=False,
    default_args={
        'owner': 'RK',            
    },
)
def banking_fx_settlement_xcoms():

    @task.python
    def fetch_fx_batch(ti):
        # Simulate fetching daily FX/settlement feed metadata and totals
        batch_summary = {
            "batch_id": "FX-SETTLE-20261209-01",
            "currency_pair": "USD/INR",
            "total_txns": 1420,
            "gross_amount_inr": 18450000.00,
        }
        ti.xcom_push(key="fx_batch_summary", value=batch_summary)
        
    @task.python
    def reconcile_fx_batch(ti):
        # Pull the batch summary from XCom manually
        pulled_batch = ti.xcom_pull(
            key="fx_batch_summary",
            task_ids="fetch_fx_batch",
        )

        # Simulate validation / reconciliation check
        reconciled_msg = (
            f"Reconciled {pulled_batch['batch_id']} ({pulled_batch['currency_pair']}): "
            f"{pulled_batch['total_txns']} txns, ₹{pulled_batch['gross_amount_inr']:,.2f}"
        )
        print(reconciled_msg)
        ti.xcom_push(key="reconciliation_status", value="RECONCILED")

    notify_ledger_audit = BashOperator(
        task_id="notify_ledger_audit",
        bash_command="echo 'Ledger reconciliation step completed for FX settlement batch.'",
    )

    # Define task dependencies
    fetch_fx_batch() >> reconcile_fx_batch() >> notify_ledger_audit

dag = banking_fx_settlement_xcoms()