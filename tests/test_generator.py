from pathlib import Path

import pandas as pd
import pytest

from events import InvalidEvent, decode, encode
from generator.bad import KINDS, break_event
from generator.check import RunCheck
from generator.prepare import prepare
from generator.replay import pace, replay_events
from scripts.make_sample import make_sample

SAMPLE = Path(__file__).parents[1] / "sample" / "transactions.csv"


@pytest.fixture(scope="module")
def prepared(tmp_path_factory):
    folder = tmp_path_factory.mktemp("data")
    shuffled = folder / "raw.csv"
    pd.read_csv(SAMPLE).sample(frac=1, random_state=1).to_csv(shuffled, index=False)
    prepare(shuffled, folder / "t.parquet")
    return folder / "t.parquet"


def test_sample_file_matches_its_script():
    pd.testing.assert_frame_equal(pd.read_csv(SAMPLE), make_sample(), check_dtype=False)


def test_replay_is_in_time_order_and_whole(prepared):
    events = list(replay_events(prepared, "r"))
    times = [e["event_time"] for e in events]
    assert times == sorted(times)
    assert [e["sequence"] for e in events] == list(range(1000))


def test_looping_keeps_time_moving_and_ids_unique(prepared):
    events = list(replay_events(prepared, "r", count=2500))
    times = [e["event_time"] for e in events]
    assert len(events) == 2500 and times == sorted(times)
    assert times[1000] > times[999]
    assert len({e["transaction_id"] for e in events}) == 2500


class FakeTime:
    def __init__(self):
        self.now = 0.0

    def clock(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


def test_start_skips_transactions_once(prepared):
    whole = list(replay_events(prepared, "r"))
    events = list(replay_events(prepared, "r", count=len(whole) + 10, start=300))
    assert [e["sequence"] for e in events] == list(range(len(whole) + 10))
    assert [e["raw"] for e in events[:700]] == [e["raw"] for e in whole[300:]]
    assert events[700]["raw"] == whole[0]["raw"]  # the next loop is the whole file
    times = [e["event_time"] for e in events]
    assert times == sorted(times)
    with pytest.raises(ValueError, match="has only"):
        next(replay_events(prepared, "r", start=len(whole)))


def test_pace_sends_on_schedule():
    t, sent = FakeTime(), []
    late, _ = pace(range(5), 10, lambda _: sent.append(t.now), t.clock, t.sleep)
    assert sent == pytest.approx([0, 0.1, 0.2, 0.3, 0.4])
    assert late == pytest.approx([0] * 5)


def test_pace_catches_up_after_a_stall():
    t, sent = FakeTime(), []

    def send(i):
        sent.append(t.now)
        if i == 1:
            t.now += 0.35  # stall: items 2, 3 and 4 are now overdue

    late, _ = pace(range(7), 10, send, t.clock, t.sleep)
    assert sent == pytest.approx([0, 0.1, 0.45, 0.45, 0.45, 0.5, 0.6])
    assert late == pytest.approx([0, 0, 0.25, 0.15, 0.05, 0, 0])


def feed(events, partition=0):
    check = RunCheck("r")
    for e in events:
        check.add(partition, e["card_key"].encode(), encode(e | {"sent_at_us": 1}), 0)
    return check


def test_check_accepts_a_good_run(prepared):
    assert not any(feed(replay_events(prepared, "r")).problems(1000).values())


def test_check_finds_problems(prepared):
    events = list(replay_events(prepared, "r"))
    assert feed(events[:-3]).problems(1000)["missing"] == 3
    assert feed(events + events[-1:]).problems(1000)["duplicates"] == 1
    assert feed(reversed(events)).problems(1000)["out of order within a card"] > 0
    check = feed(events[:500])
    for e in events[500:]:
        check.add(1, b"other", encode(e | {"sent_at_us": 1}), 0)
    assert check.problems(1000)["cards on more than one partition"] > 0
    assert check.problems(1000)["wrong message key"] == 500


def test_every_kind_of_bad_event_is_rejected(prepared):
    event = next(replay_events(prepared, "r")) | {"sent_at_us": 1}
    before = encode(event)
    reasons = set()
    for i in range(KINDS):
        with pytest.raises(InvalidEvent) as error:
            decode(break_event(event, i))
        reasons.add(str(error.value))
    assert len(reasons) == KINDS
    assert encode(event) == before
