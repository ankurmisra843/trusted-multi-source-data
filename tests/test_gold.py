import runpy
import sys
import types
from pathlib import Path


class FakeColumn:
    def alias(self, name):
        return self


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

    def select(self, *args):
        return self

    def dropDuplicates(self, *args):
        return self

    def groupBy(self, *args):
        return self

    def agg(self, *args):
        return self


class FakeSpark:
    def __init__(self, owner):
        self.owner = owner
        self.read = self
        self.stopped = False

    def format(self, value):
        return self

    def load(self, path):
        self.owner["load"] = path
        return FakeDataFrame(self.owner)

    def stop(self):
        self.stopped = True


def test_gold_top_level_aggregates_and_overwrites(monkeypatch):
    owner = {}
    spark = FakeSpark(owner)
    common = types.ModuleType("common")
    common.DATA = "/data"
    common.get_spark = lambda name: spark
    functions = types.ModuleType("pyspark.sql.functions")
    functions.from_json = lambda *args: FakeColumn()
    functions.count = lambda *args: FakeColumn()
    functions.sum = lambda *args: FakeColumn()
    functions.round = lambda *args: FakeColumn()
    pyspark_sql = types.ModuleType("pyspark.sql")
    pyspark_sql.functions = functions
    pyspark = types.ModuleType("pyspark")
    pyspark.sql = pyspark_sql
    monkeypatch.setitem(sys.modules, "common", common)
    monkeypatch.setitem(sys.modules, "pyspark", pyspark)
    monkeypatch.setitem(sys.modules, "pyspark.sql", pyspark_sql)
    monkeypatch.setitem(sys.modules, "pyspark.sql.functions", functions)

    path = Path(__file__).parents[1] / "jobs" / "gold.py"
    runpy.run_path(str(path), run_name="gold_test")
    assert owner["load"] == "/data/bronze/orders"
    assert owner["save"] == "/data/gold/order_totals"
    assert owner["format"] == "delta"
    assert owner["mode"] == "overwrite"
    assert spark.stopped
