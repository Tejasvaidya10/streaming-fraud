"""Break one thing under load, then check that every transaction was still scored and stored.

    uv run python -m benchmarks.failure_test            # all five faults and a run without one, 3 times each
    uv run python -m benchmarks.failure_test redis      # one fault, 3 times; the others keep their results

Needs `make deploy MODEL=ieee-cis` first. Clears the scores, card histories and
messages in the cluster. Results are written to benchmarks/failure_runs.json.

A kill is SIGKILL sent to the process from the cluster node, so it gets no
chance to clean up. Kubernetes then restarts it.
"""

import argparse
import json
import math
import subprocess
import time
from collections import Counter

from benchmarks.load_test import HERE, finish, kube, pin_replicas, reset, sql, start_generator, wait_until
from events import decode
from features import FEATURES, MemoryHistory, live_features

NODE = "streaming-fraud-control-plane"
RATE, SECONDS, SCORERS, BAD = 1000, 60, 3, 100
FAULT_AFTER = 15  # seconds of normal traffic first
POSTGRES_AWAY = 30
REPEATS = 3
SCORED_MS, STORED_MS = 50, 250  # back to normal: p95 from sent to published, and from published to stored
CALM_SECONDS = 5


def kill(container: str) -> None:
    """SIGKILL the main process of one running container."""
    script = (f"id=$(crictl ps -q --state running --name '^{container}$' | head -1); "
              "kill -9 $(crictl inspect -o go-template --template '{{.info.pid}}' $id)")
    subprocess.run(["docker", "exec", NODE, "sh", "-ec", script], check=True, capture_output=True, text=True)


def stop_postgres() -> None:
    kube("scale", "statefulset/postgres", "--replicas=0")
    time.sleep(POSTGRES_AWAY)
    kube("scale", "statefulset/postgres", "--replicas=1")


FAULTS = {
    "scorer": lambda: kill("scorer"),
    "broker": lambda: kill("redpanda"),
    "redis": lambda: kill("redis"),
    "bad-events": lambda: None,  # mixed into the traffic by the generator
    "postgres": stop_postgres,
    "nothing": lambda: None,  # what normal running looks like, to compare the others with
}


def restarts() -> Counter:
    """Container restarts so far, by name."""
    total = Counter()
    for pod in json.loads(kube("get", "pods", "-o", "json"))["items"]:
        for container in pod["status"].get("containerStatuses", []):
            total[container["name"]] += container["restartCount"]
    return total


def messages(topic: str, run: str) -> list[str]:
    lines = kube("exec", "redpanda-0", "--", "rpk", "topic", "consume", topic, "--offset", ":end",
                 "-f", "%v\n").splitlines()
    return [line for line in lines if f'"{run}"' in line or f"{run}-" in line]


def recovery(times: list[tuple[float, float]], fault: float, limit_ms: float) -> tuple[float, float]:
    """Seconds from the fault until delays are normal again, and the longest delay in ms.

    times holds (moment, delay in ms) for each event. Normal means 5 whole seconds in
    a row with a p95 under the limit, counted from the last slow second after the fault.
    """
    seconds: dict[int, list[float]] = {}
    for moment, delay in times:
        if moment >= fault:
            seconds.setdefault(int(moment - fault), []).append(delay)
    p95 = {s: sorted(v)[math.ceil(len(v) * 0.95) - 1] for s, v in seconds.items()}
    worst = max(d for v in seconds.values() for d in v)
    slow = [s for s, v in p95.items() if v > limit_ms]
    if not slow:
        return 0, worst
    for s in range(min(slow), max(p95) - CALM_SECONDS + 1):
        if all(p95.get(s + i, 0) <= limit_ms for i in range(1, CALM_SECONDS + 1)):
            return s + 1, worst
    return math.nan, worst


def wrong_features(sent: dict[str, dict], run: str) -> int:
    """Rows whose features differ from a clean replay with nothing broken: state was lost or counted twice."""
    events = sorted(sent.values(), key=lambda e: e["sequence"])
    clean = {e["transaction_id"]: row for e, row in zip(events, live_features(events, MemoryHistory()), strict=True)}
    wrong = 0
    for line in sql(f"SELECT transaction_id, features FROM scores WHERE run_id = '{run}'").splitlines():
        key, features = line.split("|", 1)
        stored = json.loads(features)
        wrong += any(not (math.isnan(want) if stored[name] is None else math.isclose(stored[name], want, rel_tol=1e-6))
                     for name, want in zip(FEATURES, clean[key], strict=True))
    return wrong


def one_run(fault: str, repeat: int) -> dict:
    run, count = f"fail-{fault}-{repeat}-{int(time.time())}", RATE * SECONDS
    bad = BAD if fault == "bad-events" else 0
    if pod := {"broker": "redpanda", "redis": "redis"}.get(fault):
        # A new pod: Kubernetes makes one that keeps crashing wait longer before each restart.
        kube("delete", "pod", f"{pod}-0")
        kube("rollout", "status", f"statefulset/{pod}", "--timeout=120s")
        time.sleep(5)
    reset(SCORERS)
    before = restarts()
    start_generator(run, RATE, count, bad)
    wait_until(lambda: sql(f"SELECT 1 FROM scores WHERE run_id = '{run}' LIMIT 1"), "first score", 30)
    time.sleep(FAULT_AFTER)
    moment = time.time()
    FAULTS[fault]()
    log = finish(run, count, SECONDS)

    sent = {e["transaction_id"]: e for e in map(decode_or_none, messages("transactions", run)) if e}
    stored = sql(f"SELECT transaction_id FROM scores WHERE run_id = '{run}'").split()
    published = messages("scores", run)
    rows = [tuple(map(float, line.split("|"))) for line in sql(
        "SELECT sent_at_us / 1e6, published_at_us / 1e6, extract(epoch FROM written_at) "
        f"FROM scores WHERE run_id = '{run}'").splitlines()]
    scoring, scoring_worst = recovery([(s, (p - s) * 1000) for s, p, _ in rows], moment, SCORED_MS)
    storing, storing_worst = recovery([(p, (w - p) * 1000) for _, p, w in rows], moment, STORED_MS)
    return {
        "fault": fault, "repeat": repeat, "sent": len(sent), "stored": len(stored),
        "missing": len(sent.keys() - set(stored)), "unexpected": len(set(stored) - sent.keys()),
        "duplicate_rows": len(stored) - len(set(stored)), "scored_twice": len(published) - len(stored),
        "wrong_features": wrong_features(sent, run),
        "bad_sent": bad, "dead_letters": len(kube(
            "exec", "redpanda-0", "--", "rpk", "topic", "consume", "transactions.dlq", "--offset", ":end",
            "-f", "%p/%o\n").split()) if bad else 0,
        "scoring_recovery_s": scoring, "scoring_worst_ms": round(scoring_worst),
        "storing_recovery_s": storing, "storing_worst_ms": round(storing_worst),
        "restarts": dict(restarts() - before), "generator": log.splitlines()[-2:],
    }


def decode_or_none(line: str) -> dict | None:
    try:
        return decode(line.encode())
    except ValueError:
        return None


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("fault", nargs="?", choices=FAULTS)
    args = parser.parse_args()
    path, faults = HERE / "failure_runs.json", [args.fault] if args.fault else list(FAULTS)
    runs = [r for r in json.loads(path.read_text()) if r["fault"] not in faults] if path.exists() else []
    for repeat in range(1, REPEATS + 1):
        for fault in faults:
            runs.append(one_run(fault, repeat))
            print(json.dumps(runs[-1]), flush=True)
            path.write_text(json.dumps(runs, indent=1) + "\n")
    pin_replicas(None)


if __name__ == "__main__":
    main()
