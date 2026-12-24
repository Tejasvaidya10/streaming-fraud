"""Parity: the scorer's path (message bytes, Redis) gives exactly the features training uses.

Needs Redis: `make test` starts it.
"""

import math
import os
import uuid
from pathlib import Path

import numpy as np
import pytest
import redis

from events import decode, encode
from features import FEATURES, KEEP_SECONDS, ROLLING_FEATURES, MemoryHistory, RedisHistory, live_features
from generator.prepare import prepare
from generator.replay import replay_events

SAMPLE = Path(__file__).parents[1] / "sample" / "transactions.csv"
REDIS_URL = os.environ.get("REDIS_URL", "redis://127.0.0.1:16379/0")
DAY = 86400


@pytest.fixture(scope="module")
def events(tmp_path_factory):
    path = tmp_path_factory.mktemp("data") / "sample.parquet"
    prepare(SAMPLE, path)
    # Three loops cover 30 days, long enough for old entries to be dropped.
    return [e | {"sent_at_us": 1} for e in replay_events(path, "r", count=3000)]


@pytest.fixture
def redis_history():
    client = redis.Redis.from_url(REDIS_URL)
    client.ping()
    namespace = f"test-{uuid.uuid4()}"
    yield RedisHistory(client, namespace)
    if keys := list(client.scan_iter(f"history:{namespace}:*", count=1000)):
        client.delete(*keys)


def training_features(events):
    history = MemoryHistory()
    return np.array([live_features(e, history) for e in events])


def test_training_and_scorer_features_are_identical(events, redis_history):
    live = np.array([live_features(decode(encode(e)), redis_history) for e in events])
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
    first = np.array([live_features(e, redis_history) for e in events[:1200]])
    again = np.array([live_features(e, redis_history) for e in events[900:1200]])
    np.testing.assert_array_equal(again, first[900:])


@pytest.fixture(params=["memory", "redis"])
def history(request):
    return MemoryHistory() if request.param == "memory" else request.getfixturevalue("redis_history")


def test_window_edges_and_ties(history):
    now = 100 * DAY
    history.record("card", "at-the-edge", now - 7 * DAY, 1.5)
    history.record("card", "too-old", now - 7 * DAY - 1, 100.0)
    history.record("card", "later", now + 1, 100.0)
    assert history.record("card", "a", now, 10.0) == [(now - 7 * DAY, 1.5)]
    assert history.record("card", "b", now, 20.0) == [(now - 7 * DAY, 1.5)]  # same second as "a"
    assert history.record("other card", "c", now, 5.0) == []


def test_equal_amounts_in_one_second_both_count(history):
    history.record("card", "a", 100, 9.99)
    history.record("card", "b", 100, 9.99)
    assert history.record("card", "c", 101, 1.0) == [(100, 9.99), (100, 9.99)]


def test_a_late_retry_still_finds_its_window(history):
    history.record("card", "a", 0, 1.0)
    before = history.record("card", "b", 7 * DAY, 2.0)
    history.record("card", "c", KEEP_SECONDS, 3.0)
    assert history.record("card", "b", 7 * DAY, 2.0) == before == [(0, 1.0)]


def test_feature_names():
    assert len(FEATURES) == len(set(FEATURES)) == 45
    assert "isFraud" not in FEATURES
