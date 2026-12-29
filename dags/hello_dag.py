from datetime import datetime

from airflow.sdk import dag, task


@dag(schedule=None, start_date=datetime(2025, 1, 1), catchup=False)
def hello():
    @task
    def say_hello():
        print("Hello from Airflow")

    say_hello()


hello()
