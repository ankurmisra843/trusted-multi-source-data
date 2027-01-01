import importlib.util
import sys
import types
from pathlib import Path


def load_silver(monkeypatch):
    functions = types.ModuleType("pyspark.sql.functions")
    types_module = types.ModuleType("pyspark.sql.types")
    types_module.StringType = lambda: "string"
    types_module.DoubleType = lambda: "double"
    pyspark_sql = types.ModuleType("pyspark.sql")
    pyspark_sql.DataFrame = object
    pyspark_sql.Window = object
    pyspark_sql.functions = functions
    pyspark_sql.types = types_module
    pyspark = types.ModuleType("pyspark")
    pyspark.sql = pyspark_sql
    common = types.ModuleType("common")
    common.DATA = "/data"
    common.get_spark = lambda name: None
    monkeypatch.setitem(sys.modules, "pyspark", pyspark)
    monkeypatch.setitem(sys.modules, "pyspark.sql", pyspark_sql)
    monkeypatch.setitem(sys.modules, "pyspark.sql.functions", functions)
    monkeypatch.setitem(sys.modules, "pyspark.sql.types", types_module)
    monkeypatch.setitem(sys.modules, "common", common)

    path = Path(__file__).parents[1] / "jobs" / "p1_silver.py"
    spec = importlib.util.spec_from_file_location("p1_silver", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_campaign_id_and_spend_parsers(monkeypatch):
    module = load_silver(monkeypatch)
    assert module.normalize_campaign_id(" CAMP-0001-ALT ") == "CAMP-0001"
    assert module.normalize_campaign_id("CAMP-1") is None
    assert module.normalize_campaign_id(None) is None
    assert module.parse_spend("12.50") == 12.5
    assert module.parse_spend("-1") is None
    assert module.parse_spend("bad") is None


def test_date_and_timestamp_parsers(monkeypatch):
    module = load_silver(monkeypatch)
    assert module.parse_date_any("2024-01-31") == "2024-01-31"
    assert module.parse_date_any("31/01/2024") == "2024-01-31"
    assert module.parse_date_any("2024/01/31") is None
    assert module.parse_timestamp_any("2024-01-31 10:20:30") == "2024-01-31T10:20:30"
    assert module.parse_timestamp_any("01/31/2024 10:20:30") == "2024-01-31T10:20:30"
    assert module.parse_timestamp_any("2024-01-31") == "2024-01-31T00:00:00"
