"""The scorer and the writer against a real broker, Redis and Postgres. `make test` starts them."""

import json
import os
import threading
import uuid
from pathlib import Path

import numpy as np
import psycopg
import pytest
import redis
from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from drift.__main__ import recent
from events import encode
from features import RedisHistory
from generator.prepare import prepare
from generator.replay import replay_events
from scorer.metrics import DEAD_LETTERS, SCORED
from scorer.model import Model
from scorer.scorer import Scorer
from service.loop import make_consumer, retry, run
from training.train import train
from writer.__main__ import LOCAL_POSTGRES
from writer.store import ScoreStore

SAMPLE = Path(__file__).parents[1] / "sample" / "transactions.csv"
BROKERS = os.environ.get("BROKERS", "127.0.0.1:19092")
REDIS_URL = os.environ.get("REDIS_URL", "redis://127.0.0.1:16379/1")
POSTGRES_URL = os.environ.get("POSTGRES_URL", LOCAL_POSTGRES)


@pytest.fixture(scope="module")
def prepared(tmp_path_factory):
    folder = tmp_path_factory.mktemp("pipeline")
    prepare(SAMPLE, folder / "t.parquet")
    train(folder / "t.parquet", folder / "model")
    return folder


@pytest.fixture
def topics():
    admin = AdminClient({"bootstrap.servers": BROKERS})
    names = [f"test-{uuid.uuid4().hex[:8]}-{kind}" for kind in ("transactions", "scores", "dlq")]
    for future in admin.create_topics([NewTopic(n, 3, 1) for n in names]).values():
        future.result(10)
    yield names
    for future in admin.delete_topics(names).values():
        future.result(10)


@pytest.fixture
def history():
    client = redis.Redis.from_url(REDIS_URL)
    client.flushdb()
    yield RedisHistory(client)
    client.flushdb()


@pytest.fixture
def run_id():
    name = f"test-{uuid.uuid4().hex[:8]}"
    yield name
    with psycopg.connect(POSTGRES_URL) as connection:
        if connection.execute("SELECT to_regclass('scores')").fetchone()[0]:
            connection.execute("DELETE FROM scores WHERE run_id = %s", [name])


def consume(topic, handle, count, group=None):
    """Run the service loop until it has handled count messages. Returns them."""
    stop, seen = threading.Event(), []

    def handle_and_count(messages):
        handle(messages)
        seen.extend(messages)
        if len(seen) >= count:
            stop.set()

    timer = threading.Timer(20, stop.set)
    timer.start()
    try:
        run(make_consumer(BROKERS, group or uuid.uuid4().hex), topic, handle_and_count, stop, batch_size=50)
    finally:
        timer.cancel()
    assert len(seen) == count
    return seen


def test_twice_through_gives_the_same_scores_and_no_extra_rows(prepared, topics, history, run_id):
    transactions, scores, dead_letters = topics
    producer = Producer({"bootstrap.servers": BROKERS, "enable.idempotence": True})
    for event in replay_events(prepared / "t.parquet", run_id, count=400):
        producer.produce(transactions, key=event["card_key"], value=encode(event | {"sent_at_us": 1}))
        if event["sequence"] == 200:
            producer.produce(transactions, key=event["card_key"], value=b"{broken")
            producer.produce(transactions, key=event["card_key"], value=None)
    producer.flush()

    scored, bad = SCORED._value.get(), DEAD_LETTERS._value.get()
    scorer = Scorer(Model(prepared / "model"), history, producer, scores, dead_letters)
    for _ in range(2):  # a new group each time, so everything is read again
        consume(transactions, scorer.handle, 402)
    assert (SCORED._value.get() - scored, DEAD_LETTERS._value.get() - bad) == (800, 4)

    results = [json.loads(m.value()) for m in consume(scores, lambda _: None, 800)]
    by_id = {}
    for result in results:
        by_id.setdefault(result["transaction_id"], []).append((result["score"], result["features"]))
    assert len(by_id) == 400
    assert all(len(pair) == 2 and pair[0] == pair[1] for pair in by_id.values())

    dead = consume(dead_letters, lambda _: None, 4)
    assert {(m.value(), dict(m.headers())["reason"]) for m in dead} == {
        (b"{broken", b"not valid JSON"), (None, b"not valid JSON")}
    assert dict(dead[0].headers())["source"].startswith(f"{transactions}/".encode())

    store = ScoreStore(POSTGRES_URL, threading.Event())
    consume(scores, store.handle, 800)
    store.close()
    with psycopg.connect(POSTGRES_URL) as connection:
        rows = connection.execute(
            "SELECT transaction_id, score, features FROM scores WHERE run_id = %s", [run_id]).fetchall()
        latest = recent(connection, ["score", "C1", "D2"], scorer._model.version, 100)
    assert len(rows) == 400
    assert all((score, features) == by_id[i][0] for i, score, features in rows)
    assert latest.shape == (100, 3)
    known = {(s, f["C1"], f["D2"]) for _, s, f in rows}
    assert {tuple(None if np.isnan(v) else v for v in row) for row in latest} <= known


def test_a_failed_batch_is_not_committed(topics):
    producer = Producer({"bootstrap.servers": BROKERS})
    producer.produce(topics[0], value=b"x")
    producer.flush()

    def fail(_):
        raise RuntimeError("crash")

    with pytest.raises(RuntimeError):
        consume(topics[0], fail, 1, group=f"g-{topics[0]}")
    assert consume(topics[0], lambda _: None, 1, group=f"g-{topics[0]}")[0].value() == b"x"


def test_scorer_fails_if_the_broker_rejects_a_score(prepared, topics, history):
    producer = Producer({"bootstrap.servers": BROKERS, "message.timeout.ms": 1500})
    scorer = Scorer(Model(prepared / "model"), history, producer, "not a valid topic name!", topics[2])
    event = next(replay_events(prepared / "t.parquet", "r")) | {"sent_at_us": 1}

    class FakeMessage:
        def value(self):
            return encode(event)

    with pytest.raises(KafkaException):
        scorer.handle([FakeMessage()])


def test_retry_waits_out_an_outage_and_stops_when_asked():
    calls = []

    def action():
        calls.append(1)
        if len(calls) < 3:
            raise ConnectionError
        return "ok"

    assert retry(action, (ConnectionError,), "thing", threading.Event()) == "ok"
    stop = threading.Event()
    stop.set()
    calls.clear()
    with pytest.raises(ConnectionError):
        retry(action, (ConnectionError,), "thing", stop)
