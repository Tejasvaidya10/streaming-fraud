"""Retrain SentryNet and save its test-period scores. Runs in SentryNet's own environment:

    ../SentryNet/.venv/bin/python training/score_sentrynet.py ../SentryNet models/sentrynet_test_scores.parquet

It only reads from the SentryNet folder. It uses SentryNet's own feature table,
feature list, split and training step, the same as its reported numbers.
"""

import sys
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
from sentrynet.data.split import temporal_split
from sentrynet.pipeline import _fit, feature_columns


def main() -> None:
    root, out = Path(sys.argv[1]), Path(sys.argv[2])
    path = root / "data" / "features.parquet"
    columns = feature_columns(pq.ParquetFile(path).schema.names)
    # merchant_risk is not in the file: _fit's encoder makes it from the training rows.
    stored = [c for c in columns if c != "merchant_risk"]
    df = pd.read_parquet(path, columns=["TransactionID", "TransactionDT", "ProductCD", "isFraud", *stored])
    train, test = temporal_split(df)
    encoder, model = _fit(train, columns)
    scores = model.predict_proba(test.assign(merchant_risk=encoder.transform(test))[columns])[:, 1]
    out.parent.mkdir(parents=True, exist_ok=True)
    test[["TransactionID", "isFraud"]].assign(score=scores).to_parquet(out, index=False)
    print(f"wrote {len(test)} scores to {out}, {len(columns)} features")


if __name__ == "__main__":
    main()
