from airflow import DAG
from airflow.operators.bash_operator import BashOperator

from datetime import datetime, timedelta

default_args = {
    "owner": "dagner",
    "depends_on_past": True,
    "start_date": datetime(2025, 4, 12),
    "email": ["dagner@webbit.com"],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    # 'queue': 'bash_queue',
    # 'pool': 'backfill',
    # 'priority_weight': 10,
    # 'end_date': datetime(2016, 1, 1),
}

with DAG(dag_id="gather_public_data", default_args=default_args, schedule_interval=timedelta(1)) as dag:
    print_date = BashOperator(task_id="print_date", bash_command="date")

    hello = BashOperator(task_id="hello", bash_command="echo hello")

    gather_inflation_price_index = BashOperator(task_id="gather_inflation_price_index", bash_command="curl http://public-data-gather/service/IBGE/Inflacao/IndicePreco")

    # Set dependencies between tasks
    print_date >> hello >> gather_inflation_price_index