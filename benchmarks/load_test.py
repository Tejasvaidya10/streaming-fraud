"""Load tests on the local cluster. Needs `make deploy MODEL=ieee-cis` first.

    uv run python -m benchmarks.load_test matrix   # low, target and 2x, fixed and autoscaled, 3 times each
    uv run python -m benchmarks.load_test trace    # one low, high, low run for the replica chart

Each run starts with empty topics, tables and card histories, and a short
warm-up. Results are added to benchmarks/load_runs.json and benchmarks/trace.json.
"""

import argparse
import json
import subprocess
import threading
import time
from pathlib import Path

HERE = Path(__file__).parent
RATES = {"low": 500, "target": 2500, "2x": 5000}
FIXED_REPLICAS = 4  # enough for the target rate, by the autoscaler's 625 per second per scorer
SECONDS = 60
LAST_SECONDS = 20
REPEATS = 3

STATS = """
WITH r AS (SELECT sent_at_us, published_at_us, (published_at_us - sent_at_us) / 1000.0 AS ms
           FROM scores WHERE run_id = '{run}'),
     steps AS (SELECT sent_at_us AS t, 1 AS d FROM r UNION ALL SELECT published_at_us, -1 FROM r),
     waiting AS (SELECT sum(d) OVER (ORDER BY t, d DESC) AS n FROM steps)
SELECT json_build_object(
  'rows', (SELECT count(*) FROM r),
  'latency_ms', (SELECT percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP (ORDER BY ms) FROM r),
  'last_p95_ms', (SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY ms) FROM r
                  WHERE sent_at_us > (SELECT max(sent_at_us) FROM r) - {last} * 1000000),
  'max_waiting', (SELECT max(n) FROM waiting))
"""


def kube(*args: str, stdin: str | None = None) -> str:
    done = subprocess.run(["kubectl", "--context", "kind-streaming-fraud", "-n", "fraud", *args],
                          input=stdin, capture_output=True, text=True, check=False)
    if done.returncode:
        raise RuntimeError(f"kubectl {' '.join(args[:4])}: {done.stderr.strip()}")
    return done.stdout


def sql(query: str) -> str:
    return kube("exec", "-i", "postgres-0", "--", "psql", "-U", "fraud", "-qAt", "-v", "ON_ERROR_STOP=1", stdin=query)


def pin_replicas(count: int | None) -> None:
    """Hold the scorer at a number of replicas, or hand it back to KEDA."""
    value = "autoscaling.keda.sh/paused-replicas" + ("-" if count is None else f"={count}")
    kube("annotate", "scaledobject", "scorer", value, "--overwrite")


def ready_scorers() -> tuple[int, int]:
    """Replicas asked for, and replicas ready."""
    status = json.loads(kube("get", "deployment", "scorer", "-o", "json"))
    return status["spec"]["replicas"], status["status"].get("readyReplicas", 0)


def wait_until(check, what: str, seconds: float) -> None:
    deadline = time.monotonic() + seconds
    while not check():
        if time.monotonic() > deadline:
            raise TimeoutError(what)
        time.sleep(1)


def start_generator(run: str, rate: int, count: int, bad: int = 0, start: int = 0,
                    drift_amount: float = 1, drift_after: int = 0) -> None:
    job = (HERE.parent / "k8s" / "generator-job.yaml").read_text()
    for name, value in {"RUN_ID": run, "INPUT": "transactions.parquet", "RATE": rate,
                        "COUNT": count, "BAD": bad,
                        "START": start, "DRIFT_AMOUNT": drift_amount, "DRIFT_AFTER": drift_after}.items():
        job = job.replace(name, str(value))
    kube("delete", "job", f"generator-{run}", "--ignore-not-found")
    kube("apply", "-f", "-", stdin=job)


def finish(run: str, count: int, seconds: float) -> str:
    """Wait for the generator to end and the rows to arrive. Returns what the generator printed."""
    def ended() -> bool:
        status = json.loads(kube("get", "job", f"generator-{run}", "-o", "json"))["status"]
        if status.get("failed"):
            raise RuntimeError(f"generator {run} failed")
        return bool(status.get("succeeded"))

    wait_until(ended, f"generator {run}", seconds + 60)
    # On a new cluster, the writer makes the table when the first scores arrive.
    wait_until(lambda: sql("SELECT to_regclass('scores')").strip() and
               int(sql(f"SELECT count(*) FROM scores WHERE run_id = '{run}'")) >= count, f"rows of {run}", 180)
    return kube("logs", f"job/generator-{run}")


def reset(replicas: int) -> None:
    pin_replicas(replicas)
    wait_until(lambda: ready_scorers() == (replicas, replicas), "scorers to settle", 120)
    # On a new cluster the writer has not made the table yet.
    sql("SELECT 'TRUNCATE scores' WHERE to_regclass('scores') IS NOT NULL \\gexec")
    kube("exec", "redis-0", "--", "redis-cli", "FLUSHALL")
    for topic in ("transactions", "scores", "transactions.dlq"):
        kube("exec", "redpanda-0", "--", "rpk", "topic", "trim-prefix", topic, "--offset", "end", "--no-confirm")
    warm = f"warm-{int(time.time())}"
    start_generator(warm, 500, 2500)
    finish(warm, 2500, 5)


class Watcher(threading.Thread):
    """Records the replicas about once a second."""

    def __init__(self):
        super().__init__(daemon=True)
        self.start_time = time.time()
        self.samples: list[tuple[float, int, int]] = []
        self._stop_event = threading.Event()

    def run(self) -> None:
        while not self._stop_event.wait(1):
            self.samples.append((round(time.time() - self.start_time, 1), *ready_scorers()))

    def stop(self) -> list[tuple[float, int, int]]:
        self._stop_event.set()
        self.join()
        return self.samples


def one_run(level: str, mode: str, repeat: int) -> dict:
    rate, run = RATES[level], f"{level}-{mode}-{repeat}-{int(time.time())}"
    count = rate * SECONDS
    reset(FIXED_REPLICAS if mode == "fixed" else 1)
    if mode == "autoscaled":
        pin_replicas(None)
    watcher = Watcher()
    watcher.start()
    start_generator(run, rate, count)
    log = finish(run, count, SECONDS)
    samples = watcher.stop()
    stats = json.loads(sql(STATS.format(run=run, last=LAST_SECONDS)))
    if stats["rows"] != count:
        raise RuntimeError(f"{run}: {stats['rows']} rows for {count} events")
    return {"level": level, "rate": rate, "mode": mode, "repeat": repeat, **stats,
            "max_ready": max(ready for _, _, ready in samples), "generator": log.splitlines()[-2:]}


def matrix() -> None:
    path = HERE / "load_runs.json"
    runs = json.loads(path.read_text()) if path.exists() else []
    done = {(r["level"], r["mode"], r["repeat"]) for r in runs}
    # Repeats are spread out, so a slow spell on the machine does not land on one setting.
    for repeat in range(1, REPEATS + 1):
        for level in RATES:
            for mode in ("fixed", "autoscaled"):
                if (level, mode, repeat) in done:
                    continue
                result = one_run(level, mode, repeat)
                runs.append(result)
                path.write_text(json.dumps(runs, indent=1) + "\n")
                print(level, mode, repeat, [round(v, 1) for v in result["latency_ms"]],
                      "last", round(result["last_p95_ms"], 1), "waiting", result["max_waiting"],
                      "ready", result["max_ready"], flush=True)
    pin_replicas(None)


def trace() -> None:
    reset(1)
    pin_replicas(None)
    stages = [(500, 40), (5000, 90), (500, 170)]
    watcher, marks, rows = Watcher(), [], []
    watcher.start()
    for i, (rate, seconds) in enumerate(stages):
        run = f"trace-{i}-{int(time.time())}"
        start_generator(run, rate, rate * seconds)
        finish(run, rate * seconds, seconds)
        first, last = map(int, sql(f"SELECT min(sent_at_us), max(sent_at_us) FROM scores WHERE run_id = '{run}'")
                          .strip().split("|"))
        marks.append({"rate": rate, "start": round(first / 1e6 - watcher.start_time, 1),
                      "end": round(last / 1e6 - watcher.start_time, 1)})
        rows += [[round(float(t) - watcher.start_time, 1), round(float(p95), 1)] for t, p95 in (
            line.split("|") for line in sql(
                "SELECT sent_at_us / 5000000 * 5, percentile_cont(0.95) WITHIN GROUP "
                f"(ORDER BY (published_at_us - sent_at_us) / 1000.0) FROM scores WHERE run_id = '{run}' "
                "GROUP BY 1 ORDER BY 1").split())]
    result = {"stages": marks, "replicas": watcher.stop(), "p95_ms": rows}
    (HERE / "trace.json").write_text(json.dumps(result) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("what", choices=["matrix", "trace"])
    {"matrix": matrix, "trace": trace}[parser.parse_args().what]()
