from airflow.sdk import dag, task
from transactions_etl import transaction_asset
import json

@dag(
    is_paused_upon_creation=False,
    schedule=[transaction_asset]
)
def banking_report():

    @task
    def generate_report():
        with open("/opt/airflow/outputs/transactions.json", "r") as f:
            transactions = json.load(f)
        total_transactions = len(transactions)
        total_amount = sum(
            txn["amount"] for txn in transactions
        )
        total_fees = sum(
            txn["fee"] for txn in transactions
        )
        total_net_amount = sum(
            txn["net_amount"] for txn in transactions
        )
        print("BANKING TRANSACTION REPORT")
        print("--------------------------")
        print(f"Total Transactions: {total_transactions}")
        print(f"Total Amount: {total_amount}")
        print(f"Total Fees: {total_fees}")
        print(f"Total Net Amount: {total_net_amount}")

    generate_report()

report_dag = banking_report()