"""Write sample/transactions.csv: made-up transactions with the IEEE-CIS column names.

Every value comes from a seeded random generator. Nothing is copied from the
real dataset, so the sample can be committed. It is for demos and CI, and says
nothing about model accuracy.
"""

from pathlib import Path

import numpy as np
import pandas as pd

from events import CARD_FIELDS, RAW_FIELDS

ROWS, CARDS, DAYS = 1000, 60, 10


def make_sample() -> pd.DataFrame:
    rng = np.random.default_rng(7)
    cards = pd.DataFrame({
        "card1": rng.integers(1000, 20000, CARDS), "card2": rng.integers(100, 600, CARDS),
        "card3": 150, "card5": rng.integers(100, 240, CARDS),
        "addr1": rng.integers(100, 500, CARDS), "addr2": 87,
    }).astype(float)
    cards.loc[rng.random(CARDS) < 0.1, ["addr1", "addr2"]] = np.nan
    card = rng.choice(CARDS, ROWS, p=rng.dirichlet(np.ones(CARDS)))
    fraud = rng.random(ROWS) < 0.05
    df = cards.iloc[card].reset_index(drop=True)
    df["TransactionID"] = np.arange(1, ROWS + 1)
    df["TransactionDT"] = np.sort(rng.integers(86400, 86400 * (1 + DAYS), ROWS))
    df["isFraud"] = fraud.astype(int)
    df["TransactionAmt"] = (rng.lognormal(4, 1, ROWS) * np.where(fraud, 3, 1)).round(2)
    for name in RAW_FIELDS:
        if name in CARD_FIELDS or name == "TransactionAmt":
            continue
        values = rng.poisson(np.where(fraud, 6, 2)).astype(float)
        if not name.startswith("C"):
            values[rng.random(ROWS) < 0.4] = np.nan
        df[name] = values
    return df[["TransactionID", "isFraud", "TransactionDT", *RAW_FIELDS]]


if __name__ == "__main__":
    out = Path(__file__).resolve().parents[1] / "sample" / "transactions.csv"
    make_sample().to_csv(out, index=False)
    print(f"wrote {out}")
