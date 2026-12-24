#!/usr/bin/env bash
# Start the local cluster if needed, and deploy everything to it. Safe to run again.
set -euo pipefail
cd "$(dirname "$0")/.."
MODEL=${MODEL:-sample}
CLUSTER=streaming-fraud
# Always name the cluster, so this can never touch another one.
kube() { kubectl --context "kind-$CLUSTER" -n fraud "$@"; }

[[ -f models/$MODEL/drift.json ]] || { echo "models/$MODEL is missing: run make sample or make train" >&2; exit 1; }

if ! grep -qx "$CLUSTER" <<<"$(kind get clusters 2>/dev/null)"; then
  mkdir -p data
  kind create cluster --config k8s/kind.yaml --wait 120s
fi

docker build -q --provenance=false -t streaming-fraud:dev .
kind load docker-image streaming-fraud:dev --name "$CLUSTER"

# KEDA scales the scorer. It gets its own namespace.
keda=https://github.com/kedacore/keda/releases/download/v2.21.2/keda-2.21.2-core.yaml
if ! kube get deployment keda-operator -n keda >/dev/null 2>&1; then
  kubectl --context "kind-$CLUSTER" apply --server-side -f "$keda" >/dev/null
fi
for name in keda-operator keda-metrics-apiserver; do
  kubectl --context "kind-$CLUSTER" -n keda rollout status "deployment/$name" --timeout=300s
done

kube apply -f k8s/base/namespace.yaml
if ! kube get secret postgres >/dev/null 2>&1; then
  # Made here, so no password is ever in the repo. It lives as long as the cluster.
  openssl rand -hex 16 | tr -d '\n' | kube create secret generic postgres --from-file=password=/dev/stdin
fi
kube create configmap model --dry-run=client -o yaml \
  --from-file="models/$MODEL/model.ubj" --from-file="models/$MODEL/model.json" \
  --from-file="models/$MODEL/drift.json" |
  kube apply --server-side --force-conflicts -f -

updating=$(kube get deployment scorer -o name 2>/dev/null || true)
kube delete job setup-broker --ignore-not-found  # so that it runs again, with the current settings
kube apply -k k8s/base
kube apply -k observability
if [[ -n $updating ]]; then
  # The image tag and model name never change, so Kubernetes cannot tell that they are new.
  kube rollout restart deployment/scorer deployment/writer deployment/drift
fi

kube wait --for=condition=complete job/setup-broker --timeout=300s
for name in statefulset/redpanda statefulset/redis statefulset/postgres deployment/scorer deployment/writer deployment/drift \
  deployment/prometheus deployment/grafana; do
  kube rollout status "$name" --timeout=300s
done
