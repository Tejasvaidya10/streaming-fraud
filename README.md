# Streaming Fraud Scoring on Kubernetes

Scores card transactions for fraud as they arrive, on a local Kubernetes cluster, with lag-based autoscaling, failure recovery and drift monitoring.

**Status:** planning. Nothing here runs yet.

It uses the [IEEE-CIS Fraud Detection](https://www.kaggle.com/c/ieee-fraud-detection) dataset, which is not included in this repo, and builds on the model and drift code from [SentryNet](https://github.com/Tejasvaidya10/SentryNet).
