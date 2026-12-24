"""Parity: the scorer's path (message bytes, Redis) gives exactly the features training uses.

Needs Redis: `make test` starts it.
"""

import math
import os
from pathlib import Path

import numpy as np
import pytest
import redis

from events import decode, encode
from features import FEATURES, KEEP_SECONDS, ROLLING_FEATURES, MemoryHistory, RedisHistory, live_features
from generator.prepare import prepare
from generator.replay import replay_events

SAMPLE = Path(__file__).parents[1] / "sample" / "transactions.csv"
REDIS_URL = os.environ.get("REDIS_URL", "redis://127.0.0.1:16379/1")
DAY = 86400


@pytest.fixture(scope="module")
def events(tmp_path_factory):
    path = tmp_path_factory.mktemp("data") / "sample.parquet"
    prepare(SAMPLE, path)
    # Three loops cover 30 days, long enough for old entries to be dropped.
    return [e | {"sent_at_us": 1} for e in replay_events(path, "r", count=3000)]


@pytest.fixture
def redis_history():
    """Database 1, so the tests never touch the scorer's data in database 0."""
    client = redis.Redis.from_url(REDIS_URL)
    client.flushdb()
    yield RedisHistory(client)
    client.flushdb()


def training_features(events):
    history = MemoryHistory()
    return np.array(live_features(events, history))


def test_training_and_scorer_features_are_identical(events, redis_history):
    messages = [encode(e) for e in events]
    live = []
    for start in range(0, len(messages), 70):  # the scorer works in batches
        live += live_features([decode(m) for m in messages[start:start + 70]], redis_history)
    np.testing.assert_array_equal(live, training_features(events))


def test_rolling_features_match_a_separate_calculation(events):
    cards = np.array([e["card_key"] for e in events])
    times = np.array([e["event_time"] for e in events])
    amounts = np.array([e["raw"]["TransactionAmt"] for e in events])
    expected = []
    for card, now in zip(cards, times):
        age = now - times
        past = (cards == card) & (age > 0) & (age <= 7 * DAY)
        values = [age[past].min() if past.any() else math.nan]
        for seconds in (3600, DAY, 7 * DAY):
            inside = past & (age <= seconds)
            values += [inside.sum(), amounts[inside].sum()]
        expected.append(values)
    actual = training_features(events)[:, : len(ROLLING_FEATURES)]
    np.testing.assert_allclose(actual, np.array(expected, dtype=float), rtol=1e-12)
    assert (actual[:, 1] > 0).any() and np.isnan(actual[:, 0]).any()  # both cases are really covered


def test_redelivered_batches_get_the_same_features(events, redis_history):
    first = np.array(live_features(events[:1200], redis_history))
    again = np.array(live_features(events[900:1200], redis_history))
    np.testing.assert_array_equal(again, first[900:])


@pytest.fixture(params=["memory", "redis"])
def history(request):
    return MemoryHistory() if request.param == "memory" else request.getfixturevalue("redis_history")


def record(history, card, transaction_id, event_time, amount, run_id="r"):
    [earlier] = history.record([{
        "run_id": run_id, "card_key": card, "transaction_id": transaction_id, "event_time": event_time,
        "raw": {"TransactionAmt": amount},
    }])
    return earlier


def test_window_edges_and_ties(history):
    now = 100 * DAY
    record(history, "card", "at-the-edge", now - 7 * DAY, 1.5)
    record(history, "card", "too-old", now - 7 * DAY - 1, 100.0)
    record(history, "card", "later", now + 1, 100.0)
    assert record(history, "card", "a", now, 10.0) == [(now - 7 * DAY, 1.5)]
    assert record(history, "card", "b", now, 20.0) == [(now - 7 * DAY, 1.5)]  # same second as "a"
    assert record(history, "other card", "c", now, 5.0) == []
    assert record(history, "card", "d", now, 5.0, run_id="other run") == []


def test_equal_amounts_in_one_second_both_count(history):
    record(history, "card", "a", 100, 9.99)
    record(history, "card", "b", 100, 9.99)
    assert record(history, "card", "c", 101, 1.0) == [(100, 9.99), (100, 9.99)]


def test_a_late_retry_still_finds_its_window(history):
    record(history, "card", "a", 0, 1.0)
    before = record(history, "card", "b", 7 * DAY, 2.0)
    record(history, "card", "c", KEEP_SECONDS, 3.0)
    assert record(history, "card", "b", 7 * DAY, 2.0) == before == [(0, 1.0)]


def test_feature_names():
    assert len(FEATURES) == len(set(FEATURES)) == 45
    assert "isFraud" not in FEATURES
