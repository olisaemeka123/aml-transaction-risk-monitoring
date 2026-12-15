from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

REPO = "/Users/raissamagne/transaction-risk-monitoring"
PYTHON = f"{REPO}/venv/bin/python"
DBT = "/Users/raissamagne/.local/bin/dbt"
DBT_DIR = f"{REPO}/dbt_transaction_risk_monitoring"

default_args = {
    "owner": "olisa",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="transaction_risk_pipeline",
    description="Check API, load with dlt, build and test with dbt",
    start_date=datetime(2026, 12, 1),
    schedule="0 * * * *",
    catchup=False,
    default_args=default_args,
    tags=["aml", "dlt", "dbt"],
) as dag:

    check_api = BashOperator(
        task_id="check_api_is_up",
        bash_command="curl -sf http://localhost:8000/docs > /dev/null",
    )

    load_with_dlt = BashOperator(
        task_id="load_with_dlt",
        bash_command=f"cd {REPO} && {PYTHON} pipeline.py",
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"cd {DBT_DIR} && {DBT} build",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_DIR} && {DBT} test",
    )

    check_api >> load_with_dlt >> dbt_build >> dbt_test