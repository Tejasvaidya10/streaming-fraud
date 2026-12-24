# Kubernetes

Everything runs on a local [kind](https://kind.sigs.k8s.io) cluster named `streaming-fraud`, in the namespace `fraud`. The scripts always name that cluster, so they can't touch another one.

| Command | What it does |
|---|---|
| `make demo` | From nothing: creates the cluster, deploys everything with a model trained on the made-up sample, sends 1,000 events and checks the rows |
| `make deploy MODEL=ieee-cis` | Creates or updates the cluster with the real model (after `make data` and `make train`) |
| `make load MODEL=ieee-cis RATE=500 COUNT=5000` | Sends a run from inside the cluster and checks it |
| `make dashboard` | Opens Grafana and Prometheus on this machine, see [monitoring.md](monitoring.md) |
| `make status` | Lists the pods and jobs |
| `make undeploy` | Deletes the cluster and all its data |

## What runs

| Workload | Kind | Memory limit |
|---|---|---|
| Redpanda, one broker | StatefulSet with a volume | 1.5 GiB |
| Redis, append-only file on | StatefulSet with a volume | 512 MiB |
| Postgres | StatefulSet with a volume | 512 MiB |
| Scorer | Deployment | 512 MiB |
| Writer | Deployment | 256 MiB |
| Prometheus, Grafana | Deployments | 512 MiB each |
| Broker setup, and each generator run | Job | 256 and 512 MiB |

- The scorer, writer and generator share one image, built locally and loaded into kind.
- The model is a ConfigMap, so changing it does not need a new image. A ConfigMap holds at most 1 MiB; the current model is about 0.4 MiB.
- The Postgres password is generated on first deploy and kept in a Secret. It is never in the repo.
- The generator reads transactions from the repo's `data` folder, mounted read-only.

## Probes

- **Ready** means the service has joined its consumer group, and the broker and Redis (scorer) or Postgres (writer) answer.
- **Live** means the service's loop has moved in the last two minutes. It ignores the broker, Redis and Postgres, so an outage doesn't restart every pod.

## Stopping

On SIGTERM, the scorer and writer finish their batch, commit and leave the group. Their partitions then move to the other pods. Scoring pauses for a moment while that happens.
