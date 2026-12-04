from airflow.sdk import dag, task
from airflow.sdk.definitions.asset import Asset

import os
import json

# Define Asset
transaction_asset = Asset(
    uri="file:///opt/airflow/outputs/transactions.json"
)

@dag(is_paused_upon_creation=False)
def banking_etl():

    @task
    def extract():
        # Sample banking transactions
        transactions = [
            {"txn_id": 101, "account": "ACC001", "amount": 10000},
            {"txn_id": 102, "account": "ACC002", "amount": 25000},
            {"txn_id": 103, "account": "ACC003", "amount": 15000},
            {"txn_id": 104, "account": "ACC004", "amount": 30000}
        ]
        return transactions

    @task
    def transform(transactions):
        processed_transactions = []
        for txn in transactions:
            amount = txn["amount"]
            # Transaction fee: 1%
            fee = amount * 0.01
            net_amount = amount - fee
            processed_transactions.append({
                "txn_id": txn["txn_id"],
                "account": txn["account"],
                "amount": amount,
                "fee": fee,
                "net_amount": net_amount
            })
        return processed_transactions

    @task(outlets=[transaction_asset])
    def load(transformed_data):
        print(f"Loading transactions: {transformed_data}")
        # os.makedirs("/opt/airflow/data", exist_ok=True)
        with open("/opt/airflow/outputs/transactions.json", "w") as f:
            json.dump(transformed_data, f, indent=4)
        print("Transactions successfully saved")

    # Task dependencies
    load(transform(extract()))

etl_dag = banking_etl()
