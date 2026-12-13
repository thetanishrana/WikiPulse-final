import logging

from common.kafka import KafkaSink


class FakeProducer:
    def __init__(self, left=0):
        self.sent, self.left = [], left

    def produce(self, topic, key=None, value=None, on_delivery=None):
        self.sent.append((topic, key, value, on_delivery))

    def poll(self, timeout):
        return 0

    def flush(self, timeout):
        return self.left


class FakeMessage:
    def topic(self):
        return "events.text"


def _sink(producer):
    sink = object.__new__(KafkaSink)      # no broker needed
    sink._producer, sink.failed = producer, 0
    return sink


def test_every_message_is_sent_with_a_delivery_callback_that_counts_failures(caplog):
    producer = FakeProducer()
    sink = _sink(producer)
    sink.send("events.text", "k", "v")
    callback = producer.sent[0][3]
    assert callback is not None
    callback(None, FakeMessage())                        # delivered: nothing recorded
    assert sink.failed == 0
    with caplog.at_level(logging.ERROR, logger="common.kafka"):
        callback("broker down", FakeMessage())
    assert sink.failed == 1 and "events.text" in caplog.text and "broker down" in caplog.text


def test_flush_reports_messages_that_never_left(caplog):
    with caplog.at_level(logging.ERROR, logger="common.kafka"):
        _sink(FakeProducer(left=3)).flush()
        assert "3 messages were still waiting" in caplog.text
    caplog.clear()
    with caplog.at_level(logging.ERROR, logger="common.kafka"):
        _sink(FakeProducer(left=0)).flush()
    assert caplog.text == ""
