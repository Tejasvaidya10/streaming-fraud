"""Turn the raw transaction CSV into a small, time-ordered Parquet file for replay.

    uv run python -m generator.prepare --raw path/to/train_transaction.csv
"""

import argparse
from pathlib import Path

import pandas as pd

from events import RAW_FIELDS

COLUMNS = ["TransactionID", "TransactionDT", "isFraud", *RAW_FIELDS]


def prepare(raw_csv: Path, out: Path) -> int:
    """isFraud is kept for training and evaluation. The generator never reads it."""
    df = pd.read_csv(raw_csv, usecols=COLUMNS)[COLUMNS]
    df = df.astype({name: "float64" for name in RAW_FIELDS})
    df = df.sort_values(["TransactionDT", "TransactionID"], ignore_index=True)
    out.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(out, index=False)
    return len(df)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--raw", type=Path, default=Path("data/raw/train_transaction.csv"))
    parser.add_argument("--out", type=Path, default=Path("data/transactions.parquet"))
    args = parser.parse_args()
    print(f"wrote {prepare(args.raw, args.out)} transactions to {args.out}")


if __name__ == "__main__":
    main()
