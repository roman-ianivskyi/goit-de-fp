from datetime import datetime
import os

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

# DAGS_DIR = os.path.dirname(os.path.abspath(__file__))

with DAG(
    dag_id="olympic_datalake_etl_ri",
    start_date=datetime(2026, 11, 26),
    schedule=None,
    catchup=False,
    tags=["datalake", "spark", "medallion"],
) as dag:

    landing_to_bronze = BashOperator(
        task_id="landing_to_bronze",
        bash_command=f"python {os.path.join(DAGS_DIR, 'landing_to_bronze.py')}",
    )

    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=f"python {os.path.join(DAGS_DIR, 'bronze_to_silver.py')}",
    )

    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        bash_command=f"python {os.path.join(DAGS_DIR, 'silver_to_gold.py')}",
    )

    landing_to_bronze >> bronze_to_silver >> silver_to_gold