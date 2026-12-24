"""Compare the most recent scores and features with the reference period, and publish PSI and KS as metrics.

    uv run python -m drift

Settings come from the environment: POSTGRES_URL, MODEL_DIR, DRIFT_WINDOW and
HEALTH_PORT (no health server without it). The alert is in observability/alerts.yml.
"""

import json
import logging
import os
from pathlib import Path

import numpy as np
import psycopg
from prometheus_client import Gauge

from drift.profile import ks, psi
from service.health import Health
from service.loop import retry, stop_on_signals
from writer.__main__ import LOCAL_POSTGRES
from writer.store import ping

EVERY_SECONDS = 5
PSI = Gauge("fraud_drift_psi", "Population stability index against the reference period", ["input"])
KS = Gauge("fraud_drift_ks", "Kolmogorov-Smirnov statistic against the reference period, for information", ["input"])
EVENTS = Gauge("fraud_drift_window_events", "Recent events the drift check can use. It waits for a full window")

log = logging.getLogger(__name__)


def recent(connection: psycopg.Connection, inputs: list[str], model_version: str, window: int) -> np.ndarray:
    """One row per event, newest first, with NaN for missing values. Only scores of this model."""
    columns = ", ".join("score" if name == "score" else f"(features->>'{name}')::float8" for name in inputs)
    try:
        rows = connection.execute(
            f"SELECT {columns} FROM scores WHERE model_version = %s ORDER BY written_at DESC LIMIT %s",
            [model_version, window]).fetchall()
    except psycopg.errors.UndefinedTable:  # the writer has not stored anything yet
        rows = []
    return np.array(rows, dtype=float).reshape(-1, len(inputs))


def check(reference: dict[str, dict], values: np.ndarray, window: int) -> None:
    """A fixed number of events, not a time span: small windows swing a lot on normal traffic."""
    EVENTS.set(len(values))
    if len(values) < window:
        PSI.clear()
        KS.clear()
        return
    for i, (name, profile) in enumerate(reference.items()):
        PSI.labels(name).set(psi(profile, values[:, i]))
        KS.labels(name).set(ks(profile, values[:, i]))


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop = stop_on_signals()
    url = os.environ.get("POSTGRES_URL", LOCAL_POSTGRES)
    folder = Path(os.environ.get("MODEL_DIR", "models/ieee-cis"))
    window = int(os.environ.get("DRIFT_WINDOW", "10000"))
    reference = json.loads((folder / "drift.json").read_text())
    version = json.loads((folder / "model.json").read_text())["model_version"]
    health = Health({"postgres": lambda: ping(url)})
    if port := os.environ.get("HEALTH_PORT"):
        health.serve(int(port))

    def look() -> np.ndarray:
        # A new connection each time: it is cheap at this pace, and an outage needs no special handling.
        with psycopg.connect(url, connect_timeout=3, autocommit=True) as connection:
            return recent(connection, list(reference), version, window)

    log.info("comparing the last %d events with model %s's reference", window, version)
    while not stop.is_set():
        try:
            values = retry(look, (psycopg.OperationalError,), "Postgres", stop, health.beat)
        except psycopg.OperationalError:
            break  # asked to stop during an outage
        check(reference, values, window)
        health.joined()
        stop.wait(EVERY_SECONDS)
    log.info("stopped")


if __name__ == "__main__":
    main()
