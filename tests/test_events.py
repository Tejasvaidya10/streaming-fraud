import json

import pytest

from events import RAW_FIELDS, InvalidEvent, build_event, card_key, decode, encode


@pytest.fixture
def event():
    raw = dict.fromkeys(RAW_FIELDS) | {"TransactionAmt": 50.0, "card1": 13926.0, "card3": 150.0}
    raw["isFraud"] = 1
    built = build_event(raw, source_id=7, run_id="r1", sequence=0, event_time=86400)
    return built | {"sent_at_us": 1_700_000_000_000_000}


def test_round_trip(event):
    assert decode(encode(event)) == event
    assert event["transaction_id"] == "r1-0-7"


def test_label_never_enters_the_event(event):
    assert b"isFraud" not in encode(event)
    assert "isFraud" not in RAW_FIELDS


def test_card_key_keeps_missing_apart_from_values(event):
    assert event["card_key"] == "13926_na_150_na_na_na"
    assert card_key(event["raw"] | {"addr1": 1.0}) != event["card_key"]


@pytest.mark.parametrize("change, reason", [
    ({"card_key": None}, "card_key must be str"),
    ({"sequence": True}, "sequence must be int"),
    ({"schema_version": 2}, "unsupported schema_version 2"),
    ({"transaction_id": ""}, "transaction_id must be 1 to 200"),
    ({"card_key": "a\x00b"}, "card_key must be 1 to 200"),
    ({"run_id": "\ud800"}, "run_id must be 1 to 200"),
    ({"event_time": -1}, "event_time is out of range"),
    ({"event_time": 10**400}, "event_time is out of range"),
])
def test_bad_header(event, change, reason):
    with pytest.raises(InvalidEvent, match=reason):
        decode(json.dumps(event | change).encode())


@pytest.mark.parametrize("field, value, reason", [
    ("TransactionAmt", None, "zero or more"),
    ("TransactionAmt", -1, "zero or more"),
    ("C1", "x", "raw.C1 must be a number"),
    ("C1", float("nan"), "raw.C1 must be a number"),
    ("C1", 1e39, "raw.C1 must be a number"),
    ("C1", 10**400, "raw.C1 must be a number"),
])
def test_bad_raw_value(event, field, value, reason):
    event["raw"][field] = value
    with pytest.raises(InvalidEvent, match=reason):
        decode(json.dumps(event).encode())


def test_missing_parts(event):
    del event["raw"]["D15"]
    with pytest.raises(InvalidEvent, match="missing raw.D15"):
        decode(encode(event))
    del event["event_time"]
    with pytest.raises(InvalidEvent, match="missing event_time"):
        decode(encode(event))


@pytest.mark.parametrize("data", [None, b"", b"{oops", b"\xff\xfe", b"[1]", b"[" * 100_000])
def test_not_an_event(data):
    with pytest.raises(InvalidEvent):
        decode(data)
