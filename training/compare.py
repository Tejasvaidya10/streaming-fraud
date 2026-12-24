"""Compare test-period score files. They must cover the same transactions.

    uv run python -m training.compare models/sentrynet_test_scores.parquet models/ieee-cis/test_scores.parquet
"""

import sys

import pandas as pd

from training.evaluate import evaluate


def compare(paths: list[str]) -> dict[str, dict[str, float]]:
    tables = [pd.read_parquet(p).sort_values("TransactionID", ignore_index=True) for p in paths]
    for path, table in zip(paths, tables):
        if not table[["TransactionID", "isFraud"]].equals(tables[0][["TransactionID", "isFraud"]]):
            raise ValueError(f"{path} covers different transactions than {paths[0]}")
    return {p: evaluate(t["isFraud"], t["score"]) for p, t in zip(paths, tables)}


if __name__ == "__main__":
    for path, metrics in compare(sys.argv[1:]).items():
        print(path, metrics)
