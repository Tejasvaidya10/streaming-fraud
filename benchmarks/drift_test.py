"""Check that the Drift alert fires on changed amounts, and stays quiet on normal traffic.

    uv run python -m benchmarks.drift_test

Needs `make deploy MODEL=ieee-cis` first. Clears the scores, card histories and
messages in the cluster. Results are written to benchmarks/drift_runs.json.
"""

import json
import time
from urllib.parse import quote

from benchmarks.load_test import FIXED_REPLICAS, HERE, finish, kube, pin_replicas, reset, sql, start_generator

RATE = 1000
TEST_ROWS = 177_162  # later than anything the model was trained on
# Card histories look back 7 days, so start that much earlier. These rows are part of the check too.
LEAD_ROWS = 23_000
START = 590_540 - TEST_ROWS - LEAD_ROWS
DRIFT_AFTER, DRIFT_EVENTS = 30_000, 60_000
SETTLE_SECONDS = 45  # the alert waits 30 seconds before it fires


def query(expression: str, begin: float, end: float) -> list[dict]:
    path = (f"/api/v1/namespaces/fraud/services/prometheus:9090/proxy/api/v1/query_range"
            f"?query={quote(expression)}&start={begin:.0f}&end={end:.0f}&step=5")
    return json.loads(kube("get", "--raw", path))["data"]["result"]


def one_run(amount: float) -> dict:
    count = LEAD_ROWS + TEST_ROWS if amount == 1 else DRIFT_EVENTS
    reset(FIXED_REPLICAS)
    sql("TRUNCATE scores")  # the warm-up events
    time.sleep(35)  # let an alert from the run before end
    run = f"drift-{amount:g}-{int(time.time())}".replace(".", "-")
    start_generator(run, RATE, count, start=START, drift_amount=amount, drift_after=DRIFT_AFTER)
    finish(run, count, count / RATE)
    time.sleep(SETTLE_SECONDS)
    begin = float(sql(f"SELECT min(sent_at_us) / 1e6 FROM scores WHERE run_id = '{run}'"))
    end = time.time()
    seen = {s["metric"]["input"]: [[round(t - begin), round(float(v), 4)] for t, v in s["values"]]
            for s in query("fraud_drift_psi", begin, end)}
    ks = {s["metric"]["input"]: max(float(v) for _, v in s["values"]) for s in query("fraud_drift_ks", begin, end)}
    alerts = {s["metric"]["input"]: round(s["values"][0][0] - begin)
              for s in query('ALERTS{alertname="Drift",alertstate="firing"}', begin, end)}
    return {"amount": amount, "events": count, "drift_after": None if amount == 1 else DRIFT_AFTER,
            "max_psi": {name: max(v for _, v in values) for name, values in seen.items()},
            "max_ks": {name: round(v, 4) for name, v in ks.items()}, "alerts_after_s": alerts, "psi": seen}


def main() -> None:
    runs = []
    for amount in (1, 1.5, 1.25, 1.1):
        runs.append(one_run(amount))
        print({k: v for k, v in runs[-1].items() if k != "psi"}, flush=True)
        (HERE / "drift_runs.json").write_text(json.dumps(runs) + "\n")
    pin_replicas(None)


if __name__ == "__main__":
    main()
