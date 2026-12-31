"""DAG for P1: messy multi-source campaign data pipeline.

Generates deliberately dirty data, then processes it through bronze -> silver ->
gold using PySpark jobs. Runs on-demand (schedule=None) so it can be triggered
manually from the Airflow UI or via the CLI.

Idempotent by design: bronze/silver/gold jobs overwrite their tables, so
rerunning never duplicates rows.
"""
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

with DAG(
    "p1_campaigns",
    description="Campaign data: generate -> bronze -> silver -> gold",
    schedule=None,
    catchup=False,
    tags=["p1", "campaigns"],
) as dag:
    generate = BashOperator(
        task_id="generate_data",
        bash_command="python /opt/project/jobs/p1_generate.py",
    )

    bronze = BashOperator(
        task_id="process_bronze",
        bash_command="python /opt/project/jobs/p1_bronze.py",
    )

    silver = BashOperator(
        task_id="process_silver",
        bash_command="python /opt/project/jobs/p1_silver.py",
    )

    gold = BashOperator(
        task_id="process_gold",
        bash_command="python /opt/project/jobs/p1_gold.py",
    )

    generate >> bronze >> silver >> gold