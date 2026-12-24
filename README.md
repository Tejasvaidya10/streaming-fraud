# Streaming Fraud Scoring on Kubernetes

Scores card transactions for fraud as they arrive, on a local Kubernetes cluster, with lag-based autoscaling, failure recovery and drift monitoring.

**Status:** in progress. The broker, the event format and the event generator work. The scorer, Kubernetes setup and monitoring are not built yet.

## Try it

You need Docker, `make` and [uv](https://docs.astral.sh/uv/). This uses a small made-up sample, so no download is needed.

```bash
make up
make sample
make check-run INPUT=data/sample.parquet RATE=300 COUNT=1500
```

`check-run` sends events at a fixed rate, reads them back, and checks that none are missing or duplicated, that each card's events are in order, and how fast they arrived. `make down` stops the broker, and `make test` runs the tests.

## Real data

The [IEEE-CIS Fraud Detection](https://www.kaggle.com/c/ieee-fraud-detection) dataset is not included. Accept the competition rules on Kaggle, set up an API token, then:

```bash
./scripts/download_data.sh
make data
make check-run RATE=500 COUNT=5000
```

If you already have the file, use `make data RAW=path/to/train_transaction.csv`.

## Docs

- [Event format and card key](docs/events.md)

Builds on the data and drift work in [SentryNet](https://github.com/Tejasvaidya10/SentryNet).
