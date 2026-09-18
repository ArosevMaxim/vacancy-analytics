from datetime import datetime

from airflow.sdk import dag, task


@dag(
    dag_id="hello_airflow",
    start_date=datetime(2026, 9, 1),
    schedule="@daily",
    catchup=False,
    tags=["learning"],
)
def hello_airflow():
    @task
    def pick_number() -> int:
        number = 42
        print(f"Выбрали число: {number}")
        return number

    @task
    def double_it(number: int) -> None:
        print(f"Удвоенное: {number * 2}")

    double_it(pick_number())


hello_airflow()
