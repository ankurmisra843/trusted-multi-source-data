import importlib.util
import shutil
import sys
from pathlib import Path

import pandas as pd
import pytest

pytest.importorskip("pyspark")
pytest.importorskip("delta")

from pyspark.sql import functions as F

JOBS = Path(__file__).parents[1] / "jobs"
sys.path.insert(0, str(JOBS))

AD_ROWS = [
    {"campaign_id": "CAMP-0001", "date": "2024-01-01", "spend": "100.00", "channel": "google"},
    {"campaign_id": "CAMP-0001", "date": "01/02/2024", "spend": "200.00", "channel": "facebook"},
    {"campaign_id": "CAMP-0002-ALT", "date": "2024-01-01", "spend": "50.00", "channel": "tiktok"},
    {"campaign_id": "CAMP-0001", "date": "2024-01-01", "spend": "100.00", "channel": "google"},
    {"campaign_id": "CAMP-0003", "date": "2024-01-02", "spend": "300.00", "channel": "display"},
    {"campaign_id": "CAMP-1", "date": "2024-01-03", "spend": "10.00", "channel": "email"},
    {"campaign_id": "CAMP-0001", "date": "not-a-date", "spend": "10.00", "channel": "email"},
    {"campaign_id": "CAMP-0004", "date": "2024-01-04", "spend": "-5.00", "channel": "display"},
    {"campaign_id": None, "date": "2024-01-05", "spend": "10.00", "channel": "email"},
    {"campaign_id": "CAMP-0005", "date": None, "spend": "10.00", "channel": "email"},
    {"campaign_id": "CAMP-0006", "date": "2024-01-06", "spend": None, "channel": "email"},
]

CRM_ROWS = [
    {"campaign_id": "CAMP-0001", "lead_id": "lead-1", "source": "organic", "status": "new", "created_at": "2024-01-01T10:00:00"},
    {"campaign_id": "CAMP-0002", "lead_id": "lead-2", "source": "paid_search", "status": "contacted", "created_at": "01/02/2024 10:00:00"},
    {"campaign_id": "CAMP-0001-ALT", "lead_id": "lead-3", "source": "referral", "status": "won", "created_at": "2024-01-02"},
    {"campaign_id": "CAMP-0001", "lead_id": "lead-1", "source": "organic", "status": "new", "created_at": "2024-01-01T10:00:00"},
    {"campaign_id": "CAMP-1", "lead_id": "lead-4", "source": "direct", "status": "new", "created_at": "2024-01-01T10:00:00"},
    {"campaign_id": "CAMP-0001", "lead_id": None, "source": "direct", "status": "new", "created_at": "2024-01-01T10:00:00"},
    {"campaign_id": "CAMP-0001", "lead_id": "lead-6", "source": "direct", "status": None, "created_at": "2024-01-01T10:00:00"},
    {"campaign_id": "CAMP-0001", "lead_id": "lead-7", "source": "direct", "status": "pending", "created_at": "2024-01-01T10:00:00"},
    {"campaign_id": "CAMP-0001", "lead_id": "lead-8", "source": "direct", "status": "new", "created_at": "not-a-date"},
]


def _load_job(name):
    path = JOBS / f"{name}.py"
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def _write_landing(landing):
    landing.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(AD_ROWS).to_csv(landing / "ad_spend.csv", index=False)
    pd.DataFrame(CRM_ROWS).to_json(landing / "crm_leads.json", orient="records", lines=True)


def _prepare(monkeypatch, tmp_path, spark):
    bronze = _load_job("p1_bronze")
    silver = _load_job("p1_silver")
    gold = _load_job("p1_gold")

    landing = tmp_path / "landing"
    _write_landing(landing)

    monkeypatch.setattr(bronze, "LANDING", str(landing))
    monkeypatch.setattr(bronze, "BRONZE", str(tmp_path / "bronze"))
    monkeypatch.setattr(silver, "BRONZE", str(tmp_path / "bronze"))
    monkeypatch.setattr(silver, "SILVER", str(tmp_path / "silver"))
    monkeypatch.setattr(silver, "QUARANTINE", str(tmp_path / "quarantine"))
    monkeypatch.setattr(gold, "SILVER", str(tmp_path / "silver"))
    monkeypatch.setattr(gold, "GOLD", str(tmp_path / "gold"))
    monkeypatch.setattr(gold, "get_spark", lambda name: spark)
    return {
        "bronze": bronze,
        "silver": silver,
        "gold": gold,
        "landing": landing,
        "bronze": tmp_path / "bronze",
        "silver": tmp_path / "silver",
        "quarantine": tmp_path / "quarantine",
        "gold": tmp_path / "gold",
    }


def _run(ctx, spark):
    ctx["bronze"].load_ad_spend(spark)
    ctx["bronze"].load_crm_leads(spark)
    ctx["silver"].process_ad_spend(spark)
    ctx["silver"].process_crm_leads(spark)
    ctx["gold"].main()


def _read(spark, path):
    return spark.read.format("delta").load(str(path))


def _quarantine_count(spark, ctx, table, reason):
    path = ctx["quarantine"] / f"{table}_{reason}.parquet"
    if not path.exists():
        return 0
    return spark.read.parquet(str(path)).count()


@pytest.fixture(scope="session")
def spark():
    if not shutil.which("java"):
        pytest.skip("Java is required to run Spark tests")
    from common import get_spark

    session = get_spark("p1_data_quality_tests")
    yield session
    session.stop()


def test_bronze_preserves_rows_and_metadata(monkeypatch, tmp_path, spark):
    ctx = _prepare(monkeypatch, tmp_path, spark)
    ctx["bronze"].load_ad_spend(spark)
    ctx["bronze"].load_crm_leads(spark)

    ad = _read(spark, ctx["bronze"] / "ad_spend")
    crm = _read(spark, ctx["bronze"] / "crm_leads")

    assert ad.count() == len(AD_ROWS)
    assert crm.count() == len(CRM_ROWS)
    assert ad.filter(F.col("source_file") == "ad_spend.csv").count() == len(AD_ROWS)
    assert crm.filter(F.col("source_file") == "crm_leads.json").count() == len(CRM_ROWS)
    assert ad.filter(F.col("load_ts").isNull()).count() == 0
    assert crm.filter(F.col("load_ts").isNull()).count() == 0


def test_silver_normalizes_and_quarantines_invalid_rows(monkeypatch, tmp_path, spark):
    ctx = _prepare(monkeypatch, tmp_path, spark)
    _run(ctx, spark)

    ad_silver = _read(spark, ctx["silver"] / "ad_spend")
    crm_silver = _read(spark, ctx["silver"] / "crm_leads")

    assert ad_silver.count() == 4
    assert ad_silver.filter(F.col("campaign_id") == "CAMP-0001").count() == 2
    assert ad_silver.filter(F.col("campaign_id") == "CAMP-0002").count() == 1
    assert ad_silver.filter(F.col("campaign_id") == "CAMP-0003").count() == 1

    assert crm_silver.count() == 3
    assert crm_silver.filter(F.col("campaign_id") == "CAMP-0001").count() == 2
    assert crm_silver.filter(F.col("campaign_id") == "CAMP-0002").count() == 1

    assert _quarantine_count(spark, ctx, "ad_spend", "invalid_campaign_id") == 2
    assert _quarantine_count(spark, ctx, "ad_spend", "invalid_date") == 2
    assert _quarantine_count(spark, ctx, "ad_spend", "invalid_spend") == 2
    assert _quarantine_count(spark, ctx, "crm_leads", "invalid_campaign_id") == 1
    assert _quarantine_count(spark, ctx, "crm_leads", "missing_lead_id") == 1
    assert _quarantine_count(spark, ctx, "crm_leads", "missing_status") == 1
    assert _quarantine_count(spark, ctx, "crm_leads", "invalid_status") == 1
    assert _quarantine_count(spark, ctx, "crm_leads", "invalid_created_at") == 1


def test_gold_aggregates_and_left_joins_leads(monkeypatch, tmp_path, spark):
    ctx = _prepare(monkeypatch, tmp_path, spark)
    _run(ctx, spark)

    gold = _read(spark, ctx["gold"] / "campaign_daily_metrics")
    assert gold.count() == 4

    camp1 = gold.filter(
        (F.col("campaign_id") == "CAMP-0001") & (F.col("date") == "2024-01-01")
    ).first()
    assert camp1.total_spend == 100.0
    assert camp1.spend_records == 1
    assert camp1.leads_count == 2
    assert camp1.unique_leads == 2
    assert camp1.cost_per_lead == 50.0

    camp1_feb = gold.filter(
        (F.col("campaign_id") == "CAMP-0001") & (F.col("date") == "2024-02-01")
    ).first()
    assert camp1_feb.total_spend == 200.0
    assert camp1_feb.cost_per_lead == 100.0

    camp3 = gold.filter(
        (F.col("campaign_id") == "CAMP-0003") & (F.col("date") == "2024-01-02")
    ).first()
    assert camp3.total_spend == 300.0
    assert camp3.leads_count == 0
    assert camp3.unique_leads == 0
    assert camp3.cost_per_lead is None


def test_reruns_are_idempotent(monkeypatch, tmp_path, spark):
    ctx = _prepare(monkeypatch, tmp_path, spark)
    _run(ctx, spark)
    first = (
        _read(spark, ctx["gold"] / "campaign_daily_metrics")
        .orderBy("campaign_id", "date")
        .toPandas()
    )

    _run(ctx, spark)
    second = (
        _read(spark, ctx["gold"] / "campaign_daily_metrics")
        .orderBy("campaign_id", "date")
        .toPandas()
    )

    assert first.equals(second)
    assert _read(spark, ctx["bronze"] / "ad_spend").count() == len(AD_ROWS)
    assert _read(spark, ctx["bronze"] / "crm_leads").count() == len(CRM_ROWS)
    assert _read(spark, ctx["silver"] / "ad_spend").count() == 4
    assert _read(spark, ctx["silver"] / "crm_leads").count() == 3
