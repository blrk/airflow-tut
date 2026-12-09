from datetime import datetime
import requests
from airflow.sdk import dag, task


@dag(
    dag_id = "Welcome_demo_DAG"
)
def Welcome_DAG():

    @task
    def print_welcome():
        print("Welcome to Airflow!")

    @task
    def print_date():
        print(f"Today is {datetime.today().date()}")

    @task
    def print_random_quote():
        try:
            response = requests.get("https://api.quotable.io/random", timeout=10)
            response.raise_for_status()
            quote = response.json()["content"]
        except requests.RequestException as exc:
            print(f"Could not fetch quote ({exc}), using fallback.")
            quote = "Keep building, keep learning."

        print(f'Quote of the day: "{quote}"')

    welcome = print_welcome()
    today = print_date()
    quote = print_random_quote()

    welcome >> today >> quote

mydag = Welcome_DAG()