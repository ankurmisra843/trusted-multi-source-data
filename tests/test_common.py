import importlib.util
import sys
import types
from pathlib import Path


def load_common(monkeypatch):
    calls = {}

    class Builder:
        def appName(self, name):
            calls["app"] = name
            return self

        def master(self, value):
            calls["master"] = value
            return self

        def config(self, key, value):
            calls.setdefault("configs", {})[key] = value
            return self

        def getOrCreate(self):
            calls["created"] = True
            return "spark"

    spark_session = types.SimpleNamespace(builder=Builder())
    pyspark_sql = types.ModuleType("pyspark.sql")
    pyspark_sql.SparkSession = spark_session
    pyspark = types.ModuleType("pyspark")
    pyspark.sql = pyspark_sql
    delta = types.ModuleType("delta")
    delta.configure_spark_with_delta_pip = lambda builder, extra_packages: (
        calls.update(extra_packages=extra_packages) or builder
    )
    monkeypatch.setitem(sys.modules, "pyspark", pyspark)
    monkeypatch.setitem(sys.modules, "pyspark.sql", pyspark_sql)
    monkeypatch.setitem(sys.modules, "delta", delta)

    path = Path(__file__).parents[1] / "jobs" / "common.py"
    spec = importlib.util.spec_from_file_location("jobs_common", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module, calls


def test_get_spark_configures_delta_and_kafka(monkeypatch):
    common, calls = load_common(monkeypatch)

    assert common.get_spark("test-app") == "spark"
    assert calls["app"] == "test-app"
    assert calls["master"] == "local[2]"
    assert calls["created"] is True
    assert calls["extra_packages"] == [
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.0"
    ]
    assert calls["configs"]["spark.sql.shuffle.partitions"] == "4"
