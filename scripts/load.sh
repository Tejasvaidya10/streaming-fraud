#!/usr/bin/env bash
# Send one run of transactions inside the cluster, and check that every event has one row.
set -euo pipefail
cd "$(dirname "$0")/.."
INPUT=${INPUT:-sample.parquet} RATE=${RATE:-100} COUNT=${COUNT:-3000} BAD=${BAD:-0}
START=${START:-0} DRIFT_AMOUNT=${DRIFT_AMOUNT:-1} DRIFT_AFTER=${DRIFT_AFTER:-0}
RUN_ID=${RUN_ID:-$(date -u +%Y%m%dt%H%M%S)}
kube() { kubectl --context kind-streaming-fraud -n fraud "$@"; }

sed -e "s/RUN_ID/$RUN_ID/g" -e "s/INPUT/$INPUT/" -e "s/RATE/$RATE/" -e "s/COUNT/$COUNT/" -e "s/BAD/$BAD/" \
    -e "s/START/$START/" -e "s/DRIFT_AMOUNT/$DRIFT_AMOUNT/" -e "s/DRIFT_AFTER/$DRIFT_AFTER/" k8s/generator-job.yaml |
  kube apply -f -
job=job/generator-$RUN_ID
kube wait --for=condition=Ready pod -l "job-name=generator-$RUN_ID" --timeout=60s >/dev/null || true
kube logs -f "$job"
kube exec deploy/writer -- python -m writer.check --run-id "$RUN_ID" --count "$COUNT" --timeout "${TIMEOUT:-60}"
