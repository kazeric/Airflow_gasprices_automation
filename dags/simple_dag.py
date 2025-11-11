from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta


def print_hello_airflow():
    return "Hello Airflow!"

def print_goodbye_airflow():
    return "Goodbye Airflow!"


# define the Dag

with DAG (
    'simple_dag',
    start_date=datetime(2025, 10, 8),
    schedule='@daily',
    catchup=False,
) as dag:
    hello = PythonOperator(
        task_id='print_hello',
        python_callable=print_hello_airflow
    )

    goodbye = PythonOperator(
        task_id='print_goodbye',
        python_callable=print_goodbye_airflow
    )

    hello >> goodbye  