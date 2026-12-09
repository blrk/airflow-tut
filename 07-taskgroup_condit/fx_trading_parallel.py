from airflow.sdk import dag, task

@dag(
    dag_id="fx_trading_markets_hk_sg_in",
    description="Parallel FX trading blotter and rate ingestion across HK, SG, and IN",
    schedule=None,
    catchup=False,
    default_args={
        "owner": "RK",
    },
)
def fx_trading_markets_hk_sg_in():

    @task.bash
    def task_bash():
        return "echo 'Starting parallel FX trading feed collection for HK, SG, and IN desks...'"

    @task.python
    def fetch_hk():
        data = {
            "market": "HK",
            "pair": "USD/HKD",
            "trades": ["FX-HK-1001", "FX-HK-1002", "FX-HK-1003"],
        }
        return data

    @task.python
    def fetch_sg():
        data = {
            "market": "SG",
            "pair": "USD/SGD",
            "trades": ["FX-SG-2001", "FX-SG-2002", "FX-SG-2003"],
        }
        return data

    @task.python
    def fetch_in():
        data = {
            "market": "IN",
            "pair": "USD/INR",
            "trades": ["FX-IN-3001", "FX-IN-3002", "FX-IN-3003"],
        }
        return data

    @task.python
    def process_data(ti):
        hk_data = ti.xcom_pull(task_ids="fetch_hk", key="return_value")
        sg_data = ti.xcom_pull(task_ids="fetch_sg", key="return_value")
        in_data = ti.xcom_pull(task_ids="fetch_in", key="return_value")

        print("Processing HK FX Blotter:", hk_data)
        print("Processing SG FX Blotter:", sg_data)
        print("Processing IN FX Blotter:", in_data)

    bash_step = task_bash()
    hk_task = fetch_hk()
    sg_task = fetch_sg()
    in_task = fetch_in()

    bash_step >> [hk_task, sg_task, in_task] >> process_data()

parallel_dag_rec = fx_trading_markets_hk_sg_in()