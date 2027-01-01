import importlib.util
import sys
import types
from pathlib import Path


class FakeWrite:
    def __init__(self, owner):
        self.owner = owner

    def format(self, value):
        self.owner["format"] = value
        return self

    def mode(self, value):
        self.owner["mode"] = value
        return self

    def save(self, path):
        self.owner["save"] = path


class FakeDataFrame:
    def __init__(self, owner):
        self.owner = owner
        self.columns = ["campaign_id"]
        self.write = FakeWrite(owner)

    def withColumn(self, name, value):
        self.owner.setdefault("columns", []).append((name, value))
        return self

    def count(self):
        return 2


class FakeSpark:
    def __init__(self, owner):
        self.owner = owner
        self.read = self

    def csv(self, path, header):
        self.owner["read"] = ("csv", path, header)
        return FakeDataFrame(self.owner)

    def json(self, path):
        self.owner["read"] = ("json", path)
        return FakeDataFrame(self.owner)


def load_bronze(monkeypatch):
    functions = types.ModuleType("pyspark.sql.functions")
    functions.lit = lambda value: ("lit", value)
    functions.current_timestamp = lambda: "now"
    pyspark_sql = types.ModuleType("pyspark.sql")
    pyspark_sql.functions = functions
    pyspark = types.ModuleType("pyspark")
    pyspark.sql = pyspark_sql
    common = types.ModuleType("common")
    common.DATA = "/data"
    common.get_spark = lambda name: None
    monkeypatch.setitem(sys.modules, "pyspark", pyspark)
    monkeypatch.setitem(sys.modules, "pyspark.sql", pyspark_sql)
    monkeypatch.setitem(sys.modules, "pyspark.sql.functions", functions)
    monkeypatch.setitem(sys.modules, "common", common)

    path = Path(__file__).parents[1] / "jobs" / "p1_bronze.py"
    spec = importlib.util.spec_from_file_location("p1_bronze", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_load_ad_spend_and_crm_leads(monkeypatch):
    module = load_bronze(monkeypatch)
    owner = {}
    spark = FakeSpark(owner)
    module.load_ad_spend(spark)
    assert owner["read"] == ("csv", "/data/p1/landing/ad_spend.csv", True)
    assert owner["save"] == "/data/p1/bronze/ad_spend"
    assert owner["format"] == "delta"
    assert owner["mode"] == "overwrite"

    owner.clear()
    module.load_crm_leads(spark)
    assert owner["read"] == ("json", "/data/p1/landing/crm_leads.json")
    assert owner["save"] == "/data/p1/bronze/crm_leads"
