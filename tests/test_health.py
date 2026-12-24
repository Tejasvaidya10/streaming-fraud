import threading
import urllib.error
import urllib.request

import pytest

from service.health import STUCK_SECONDS, Health
from service.loop import retry


def get(server, path):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{server.server_port}{path}", timeout=5) as answer:
            return answer.status, answer.read().decode()
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


@pytest.fixture
def broken():
    return {}


@pytest.fixture
def setup(broken):
    now = [0.0]

    def check():
        if "redis" in broken:
            raise ConnectionError("away")

    health = Health({"redis": check}, clock=lambda: now[0])
    server = health.serve(0)
    yield health, server, now
    server.shutdown()
    server.server_close()


def test_an_outage_makes_a_pod_unready_but_not_dead(setup, broken):
    health, server, _ = setup
    assert get(server, "/ready") == (503, "has not joined the consumer group\n")
    health.joined()
    assert get(server, "/ready")[0] == 200
    broken["redis"] = True
    assert get(server, "/ready") == (503, "redis: away\n")
    assert get(server, "/live")[0] == 200


def test_a_stuck_loop_is_not_live(setup):
    health, server, now = setup
    now[0] = STUCK_SECONDS + 1
    assert get(server, "/live")[0] == 503
    health.beat()
    assert get(server, "/live")[0] == 200


def test_waiting_for_an_outage_keeps_beating():
    beats, tries = [], []

    def action():
        tries.append(1)
        if len(tries) < 3:
            raise ConnectionError

    retry(action, (ConnectionError,), "thing", threading.Event(), lambda: beats.append(1))
    assert len(beats) == 3


def test_metrics_are_served(setup):
    status, body = get(setup[1], "/metrics")
    assert status == 200 and "fraud_service_ready" in body
