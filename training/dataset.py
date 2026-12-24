"""Build the training table by replaying the transactions through the live feature code."""

from itertools import batched
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from features import FEATURES, MemoryHistory, live_features
from generator.replay import replay_events


def build_table(transactions: Path) -> pd.DataFrame:
    """One row per transaction in time order: ID, time, label and the 45 features."""
    labels = pq.read_table(transactions, columns=["TransactionID", "TransactionDT", "isFraud"]).to_pandas()
    values = np.empty((len(labels), len(FEATURES)), dtype="float32")
    history = MemoryHistory()
    row = 0
    for events in batched(replay_events(transactions, "training"), 1000):
        values[row:row + len(events)] = live_features(events, history)
        row += len(events)
    return pd.concat([labels, pd.DataFrame(values, columns=list(FEATURES))], axis=1)


def time_split(times: pd.Series, train_share: float) -> np.ndarray:
    """True for training rows: those up to the time by which train_share of transactions happened.

    This is SentryNet's split, so both models are tested on the same rows.
    """
    return (times <= times.quantile(train_share)).to_numpy()
