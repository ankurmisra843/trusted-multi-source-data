# AGENTS.md

## Project
Data engineering portfolio, run locally with Docker Compose on Windows (PowerShell).
The goal is to show sound engineering on realistic business problems, so prefer
clear, explainable code over clever or heavily abstracted code.

Use cases, in order:
1. **Messy multi-source data** (current): campaign spend and CRM leads, medallion layers, data quality.
2. **Legacy migration and reconciliation:** Postgres `source` db to Delta, with row count, total and hash checks.
3. **Real-time order events:** Kafka and Structured Streaming with late and duplicate events.

## Stack
- Airflow 3.4.1 (`standalone`, LocalExecutor), Python 3.12
- PySpark 4.1.0 and Delta Lake 4.1.0, `local[2]`, inside the Airflow container
- Kafka 4.1.1 (single broker, KRaft), Postgres 17, FastAPI with `deltalake`
- Databricks Free Edition is a later porting target (serverless only, cannot reach local Kafka)

## Layout
- `dags/`: Airflow DAGs (orchestration only, no transformation logic)
- `jobs/`: Python and PySpark jobs, flat, named `p<N>_<step>.py`; shared code in `common.py`
- `api/main.py`: FastAPI, reads gold Delta tables
- `data/`: generated data, Delta tables, checkpoints (git-ignored)

## Commands (PowerShell, from the repo root)
```powershell
docker compose up -d --build                 # start
docker compose ps                            # status
docker compose logs airflow --tail 100       # logs
docker compose exec airflow python /opt/project/jobs/<job>.py
docker compose exec airflow airflow dags list-import-errors
docker compose up -d --build api             # required after editing api/
docker compose down                          # stop, keep data
```
UIs: Airflow http://localhost:8080, API docs http://localhost:8000/docs

## Paths and addresses (inside containers)
- Data root: `/opt/project/data` (Airflow), `/data` (API, read-only)
- Project N data: `data/p<N>/{landing,bronze,silver,gold,quarantine}`
- Kafka: `kafka:19092` (from Windows: `localhost:9092`)
- Postgres: `postgres:5432`

## Conventions
- Get Spark sessions from `common.get_spark(app_name)`.
- Airflow 3 imports: `from airflow.sdk import DAG`; operators from `airflow.providers.standard`.
- Jobs must be idempotent: rerunning never duplicates rows. Use MERGE or a scoped overwrite.
- Bronze keeps raw values and adds source file and load time.
- Silver enforces types and keys. Rejected rows go to quarantine with a reason.
- Do not drop rows silently.
- Seed random data generators.

## Verifying changes
There is no test suite yet. Run the changed job directly, rerun it to confirm
row counts are unchanged, then run the DAG. When adding tests, use `pytest`
on small in-memory DataFrames, and add `pytest` to `airflow/Dockerfile` first.

## Gotchas
- `airflow/Dockerfile` creates a `which` shim so Java certificates get installed. Do not remove it or the `keytool` check.
- Keep `pyspark`, `delta-spark` and the Kafka connector on matching versions.
- Do not create `.env` with PowerShell `echo >`; it writes UTF-16 in Windows PowerShell.
- Deleting Kafka data without deleting streaming checkpoints breaks the stream.

## Ask before
- Running `docker compose down -v` or deleting anything under `data/`
- Changing pinned versions or adding services

## Boundaries
- Use synthetic or public data only. Never commit real data or secrets.
- Local credentials and disabled Airflow login are for development only.