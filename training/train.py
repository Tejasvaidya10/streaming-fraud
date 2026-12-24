"""Train the fraud model, test it on later transactions and save what the scorer and drift job need.

    uv run python -m training.train

Writes to --out:
  model.ubj          XGBoost model, trained on the first 70% of the time range
  model.json         feature order, review threshold, metrics and versions
  reference.parquet  the last 20% of the training rows, scored by a model that
                     never saw them: what normal looks like for the drift check
  drift.json         a small summary of it, which the drift service reads
  test_scores.parquet  test-period scores, for comparing models
"""

import argparse
import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd
import xgboost as xgb

from drift.profile import WATCHED, profile
from features import FEATURES
from training.dataset import build_table, time_split
from training.evaluate import REVIEW_RATE, evaluate

TRAIN_SHARE = 0.7
FIT_SHARE = 0.8  # of the training rows; the rest is the drift reference
SEED = 42


def fit(table: pd.DataFrame) -> xgb.XGBClassifier:
    """SentryNet's settings: XGBoost defaults, with fraud weighted up to balance the classes."""
    labels = table["isFraud"]
    model = xgb.XGBClassifier(
        scale_pos_weight=(len(labels) - labels.sum()) / labels.sum(), eval_metric="aucpr", random_state=SEED,
    )
    return model.fit(table[list(FEATURES)], labels)


def score(model: xgb.XGBClassifier, table: pd.DataFrame) -> np.ndarray:
    return model.predict_proba(table[list(FEATURES)])[:, 1]


def train(transactions: Path, out: Path) -> dict:
    table = build_table(transactions)
    in_train = time_split(table["TransactionDT"], TRAIN_SHARE)
    training, test = table[in_train], table[~in_train]
    in_fit = time_split(training["TransactionDT"], FIT_SHARE)
    reference = training[~in_fit]

    reference_scores = score(fit(training[in_fit]), reference)
    model = fit(training)
    test_scores = score(model, test)

    out.mkdir(parents=True, exist_ok=True)
    model.save_model(out / "model.ubj")
    reference = reference[list(FEATURES)].assign(score=reference_scores)
    reference.to_parquet(out / "reference.parquet", index=False)
    profiles = {name: profile(reference[name].to_numpy(dtype=float)) for name in WATCHED}
    (out / "drift.json").write_text(json.dumps(profiles) + "\n")
    test[["TransactionID", "isFraud"]].assign(score=test_scores).to_parquet(out / "test_scores.parquet", index=False)
    info = {
        "model_version": hashlib.sha256((out / "model.ubj").read_bytes()).hexdigest()[:12],
        "features": list(FEATURES),
        # Picked on the reference rows, so the test period stays unseen.
        "review_threshold": float(np.quantile(reference_scores, 1 - REVIEW_RATE)),
        "rows": {"train": len(training), "reference": len(reference), "test": len(test)},
        "test_metrics": evaluate(test["isFraud"], test_scores),
        "xgboost": xgb.__version__,
        "transactions_sha256": hashlib.sha256(transactions.read_bytes()).hexdigest(),
    }
    (out / "model.json").write_text(json.dumps(info, indent=2) + "\n")
    return info


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--input", type=Path, default=Path("data/transactions.parquet"))
    parser.add_argument("--out", type=Path, default=Path("models/ieee-cis"))
    args = parser.parse_args()
    info = train(args.input, args.out)
    print(json.dumps({k: v for k, v in info.items() if k != "features"}, indent=2))


if __name__ == "__main__":
    main()
