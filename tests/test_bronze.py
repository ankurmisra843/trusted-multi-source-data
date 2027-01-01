import runpy
import sys
import types
from pathlib import Path


class FakeStream:
    def __init__(self, owner):
        self.owner = owner

    def format(self, value):
        self.owner["format"] = value
        return self

    def option(self, key, value):
        self.owner.setdefault("options", {})[key] = value
        return self

    def load(self):
        return self

    def selectExpr(self, *args):
        return self

    @property
    def writeStream(self):
        return self

    def trigger(self, **kwargs):
        self.owner["trigger"] = kwargs
        return self

    def start(self, path):
        self.owner["start"] = path
        return self

    def awaitTermination(self):
        self.owner["awaited"] = True


class FakeSpark:
    def __init__(self, owner):
        self.owner = owner
        self.readStream = FakeStream(owner)
        self.stopped = False

    def stop(self):
        self.stopped = True


def test_bronze_stream_runs_available_now(monkeypatch):
    owner = {}
    spark = FakeSpark(owner)
    common = types.ModuleType("common")
    common.DATA = "/data"
    common.get_spark = lambda name: spark
    monkeypatch.setitem(sys.modules, "common", common)
    monkeypatch.setenv("KAFKA_BOOTSTRAP", "kafka:19092")
    path = Path(__file__).parents[1] / "jobs" / "bronze.py"
    runpy.run_path(str(path), run_name="bronze_test")
    assert owner["format"] == "delta"
    assert owner["options"]["kafka.bootstrap.servers"] == "kafka:19092"
    assert owner["options"]["checkpointLocation"] == "/data/checkpoints/orders"
    assert owner["trigger"] == {"availableNow": True}
    assert owner["start"] == "/data/bronze/orders"
    assert owner["awaited"]
    assert spark.stopped
