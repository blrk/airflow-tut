from airflow.sdk import dag, task

@dag(
    dag_id="banking_client_onboarding_routing",
    description="Parallel client onboarding checks with @task.branch routing by risk/document count",
    schedule=None,
    catchup=False,
    default_args={
        "owner": "RK",
    },
)
def banking_client_onboarding_routing():

    @task.bash
    def preflight_check():
        return "echo 'Starting client onboarding verification pipeline...'"

    @task.python
    def fetch_kyc_api():
        data = {"source": "kyc_verification_api", "checks": ["PAN_VALID", "CKYC_MATCH", "PEP_CLEAR"]}
        return data

    @task.python
    def fetch_core_customer_db():
        data = {"source": "core_customer_db", "signals": ["EXISTING_RELATIONSHIP", "BRANCH_MAPPED"]}
        return data

    @task.python
    def fetch_s3_docs():
        data = {"source": "s3_onboarding_docs", "docs": ["ID_PROOF.PDF", "ADDRESS_PROOF.PDF", "INCOME_SLIP.PDF"]}
        return data

    @task.python
    def aggregate_onboarding_signals(ti):
        kyc_data = ti.xcom_pull(task_ids="fetch_kyc_api", key="return_value")
        db_data = ti.xcom_pull(task_ids="fetch_core_customer_db", key="return_value")
        s3_data = ti.xcom_pull(task_ids="fetch_s3_docs", key="return_value")

        print("KYC API Signals:", kyc_data)
        print("Core Customer DB Signals:", db_data)
        print("S3 Onboarding Docs:", s3_data)

        combined_items = kyc_data["checks"] + db_data["signals"] + s3_data["docs"]
        return combined_items

    @task.branch
    def route_onboarding_path(ti):
        # Pull aggregated items to decide whether extra verification / manual review is needed
        combined_items = ti.xcom_pull(task_ids="aggregate_onboarding_signals", key="return_value")
        if len(combined_items) > 10:
            return "compliance_review"
        else:
            return "standard_account_setup"

    @task.python
    def compliance_review(ti):
        items = ti.xcom_pull(task_ids="aggregate_onboarding_signals", key="return_value")
        print("Additional checks/docs (>10) -> Routing to Compliance & EDD review:", items)

    @task.python
    def standard_account_setup(ti):
        items = ti.xcom_pull(task_ids="aggregate_onboarding_signals", key="return_value")
        print("Standard onboarding packet -> Proceeding with account setup:", items)

    # Define task dependencies
    (
        preflight_check()
        >> [fetch_kyc_api(), fetch_core_customer_db(), fetch_s3_docs()]
        >> aggregate_onboarding_signals()
        >> route_onboarding_path()
        >> [compliance_review(), standard_account_setup()]
    )

conditional_dag_rec = banking_client_onboarding_routing()