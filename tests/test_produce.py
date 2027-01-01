import runpy
import sys
import types
from pathlib import Path


class FakeProducer:
    instances = []

    def __init__(self, config):
        self.config = config
        self.messages = []
        self.__class__.instances.append(self)

    def produce(self, topic, value):
        self.messages.append((topic, value))

    def flush(self, timeout):
        self.flush_timeout = timeout
        return self.flush_result


def load_produce(monkeypatch, flush_result=0):
    FakeProducer.instances.clear()
    producer_module = types.ModuleType("confluent_kafka")
    producer_module.Producer = FakeProducer
    monkeypatch.setitem(sys.modules, "confluent_kafka", producer_module)
    monkeypatch.setenv("KAFKA_BOOTSTRAP", "localhost:9092")
    FakeProducer.flush_result = flush_result
    path = Path(__file__).parents[1] / "jobs" / "produce.py"
    runpy.run_path(str(path), run_name="produce_test")
    return FakeProducer.instances[0]


def test_produce_emits_100_orders(monkeypatch):
    producer = load_produce(monkeypatch)
    assert producer.config == {"bootstrap.servers": "localhost:9092"}
    assert len(producer.messages) == 100
    assert all(topic == "orders" for topic, _ in producer.messages)
    assert producer.flush_timeout == 30


def test_produce_raises_when_delivery_fails(monkeypatch):
    try:
        load_produce(monkeypatch, flush_result=1)
    except RuntimeError as error:
        assert str(error) == "Some messages were not delivered"
    else:
        raise AssertionError("expected delivery failure")
