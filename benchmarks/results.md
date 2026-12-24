# Results

## Model

Both models train on the first 70% of the IEEE-CIS time range (413,378 transactions) and are tested on the same later 177,162, of which 3.5% are fraud.

| Model | Features | PR-AUC | Recall when reviewing 3% |
|---|---|---|---|
| SentryNet, retrained from its repo (offline) | 387 | 0.5022 | 45.7% |
| This project, on live features | 45 | 0.4774 | 43.9% |

"Recall when reviewing 3%" is the share of all fraud found by checking the 3% of transactions with the highest scores.

What to know when reading this:

- SentryNet's graph features were built from all transactions, so its training rows can see later activity. The live model has no such look-ahead.
- The rolling features do not raise accuracy here. In an early test, the 38 columns read straight from the event scored 0.487 without them. They are kept to show stateful streaming features.
- SentryNet ran on XGBoost 3.2 and this project on 3.5, both with default settings plus class weighting. Neither was tuned.

Reproduce with `make data`, `make train` and `make compare`. The last one needs the SentryNet folder with its feature table (`data/features.parquet`) already built.

## Load and failure tests

Not run yet.
