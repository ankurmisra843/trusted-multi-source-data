import runpy
import sys
import types
from pathlib import Path


class FakeColumn:
    def alias(self, name):
        return self

    def __gt__(self, value):
        return ("gt", value)

    def __truediv__(self, value):
        return ("divide", value)


class FakeCondition:
    def otherwise(self, value):
        return ("otherwise", value)


class FakeDataFrame:
    def __init__(self, owner):
        self.owner = owner
        self.write = self

    def format(self, value):
        self.owner["format"] = value
        return self

    def mode(self, value):
        self.owner["mode"] = value
        return self

    def save(self, path):
        self.owner["save"] = path

    def groupBy(self, *args):
        return self

    def agg(self, *args):
        return self

    def join(self, *args, **kwargs):
        return self

    def fillna(self, *args, **kwargs):
        return self

    def withColumn(self, *args):
        return self

    def orderBy(self, *args):
        return self

    def count(self):
        return 0


class FakeSpark:
    def __init__(self, owner):
        self.owner = owner
        self.read = self
        self.stopped = False

    def format(self, value):
        self.owner["read_format"] = value
        return self

    def load(self, path):
        self.owner.setdefault("loads", []).append(path)
        return FakeDataFrame(self.owner)

    def stop(self):
        self.stopped = True


def test_main_aggregates_and_overwrites_gold(monkeypatch):
    owner = {}
    spark = FakeSpark(owner)
    common = types.ModuleType("common")
    common.DATA = "/data"
    common.get_spark = lambda name: spark
    functions = types.ModuleType("pyspark.sql.functions")
    functions.count = lambda *args: FakeColumn()
    functions.countDistinct = lambda *args: FakeColumn()
    functions.sum = lambda *args: FakeColumn()
    functions.col = lambda name: FakeColumn()
    functions.when = lambda *args: FakeCondition()
    pyspark_sql = types.ModuleType("pyspark.sql")
    pyspark_sql.functions = functions
    pyspark = types.ModuleType("pyspark")
    pyspark.sql = pyspark_sql
    monkeypatch.setitem(sys.modules, "common", common)
    monkeypatch.setitem(sys.modules, "pyspark", pyspark)
    monkeypatch.setitem(sys.modules, "pyspark.sql", pyspark_sql)
    monkeypatch.setitem(sys.modules, "pyspark.sql.functions", functions)

    path = Path(__file__).parents[1] / "jobs" / "p1_gold.py"
    runpy.run_path(str(path), run_name="__main__")
    assert owner["loads"] == [
        "/data/p1/silver/ad_spend",
        "/data/p1/silver/crm_leads",
    ]
    assert owner["save"] == "/data/p1/gold/campaign_daily_metrics"
    assert owner["format"] == "delta"
    assert owner["mode"] == "overwrite"
    assert spark.stopped
