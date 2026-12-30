from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG("smoke_test", schedule=None, catchup=False, max_active_runs=1):
    tasks = [
        BashOperator(task_id=name,
                     bash_command=f"python /opt/project/jobs/{name}.py")
        for name in ("produce", "bronze", "gold")
    ]
    tasks[0] >> tasks[1] >> tasks[2]
