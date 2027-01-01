# Local data engineering stack

Needs Docker with Compose v2. Give Docker about 8 GB of RAM.

## Start
Linux only, run first so containers can write to ./data:

    echo "AIRFLOW_UID=$(id -u)" > .env

Then:

    docker compose up -d --build
    docker compose ps

## Test end to end
1. Open http://localhost:8080, unpause `smoke_test` and trigger it.
2. When all three tasks are green, open http://localhost:8000/order-totals

API docs: http://localhost:8000/docs

## Data quality tests
Run the PySpark tests inside the Airflow container:

    docker compose exec airflow pytest -q /opt/project/tests/test_p1_data_quality.py

## Ports
| Service | From your machine | From containers |
|---|---|---|
| Airflow | localhost:8080 | airflow:8080 |
| FastAPI | localhost:8000 | api:8000 |
| Kafka | localhost:9092 | kafka:19092 |
| Postgres (user de, password de_local_only, db source) | localhost:5432 | postgres:5432 |

## Stop
    docker compose down        # keeps data
    docker compose down -v     # wipes Postgres and Kafka

After `down -v`, also delete the folders inside ./data, or old
streaming checkpoints will clash with the new Kafka topic.

Local development only: no login on Airflow, plain-text passwords.
