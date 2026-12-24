# Streaming Fraud Scoring on Kubernetes

Scores card transactions for fraud as they arrive, on a local Kubernetes cluster, with lag-based autoscaling, failure recovery and drift monitoring.

**Status:** in progress. Transactions are generated, scored and stored, with every part running locally. Kubernetes, autoscaling and monitoring are not built yet.

## Try it

You need Docker, `make` and [uv](https://docs.astral.sh/uv/). This uses a small made-up sample, so no download is needed.

```bash
make up
make sample
make scorer MODEL_DIR=models/sample   # in a second terminal
make writer                           # in a third terminal
make check-scores INPUT=data/sample.parquet RATE=300 COUNT=1500
```

`check-scores` sends events at a fixed rate and checks that each one ends up as exactly one row in Postgres. `make check-run` checks only the broker: order within each card, completeness and arrival rate. `make down` stops the containers, and `make test` runs the tests, which start the containers they need.

## Real data

The [IEEE-CIS Fraud Detection](https://www.kaggle.com/c/ieee-fraud-detection) dataset is not included. Accept the competition rules on Kaggle, set up an API token, then:

```bash
./scripts/download_data.sh
make data
make train
make scorer        # in a second terminal
make writer        # in a third terminal
make check-scores RATE=500 COUNT=5000
```

If you already have the file, use `make data RAW=path/to/train_transaction.csv`.

## Docs

- [Event format and card key](docs/events.md)
- [Features and how training and scoring stay the same](docs/features.md)
- [Scoring, dead letters and the writer](docs/scoring.md)
- [Results](benchmarks/results.md)

Builds on the data and drift work in [SentryNet](https://github.com/Tejasvaidya10/SentryNet).
