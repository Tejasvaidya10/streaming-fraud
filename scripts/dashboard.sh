#!/usr/bin/env bash
# Open Grafana and Prometheus to this machine until Ctrl-C.
set -euo pipefail
trap 'kill $(jobs -p) 2>/dev/null' EXIT
forward() { kubectl --context kind-streaming-fraud -n fraud port-forward "service/$1" "$2" >/dev/null & }
forward grafana 13000:3000
forward prometheus 19090:9090
echo "Grafana     http://localhost:13000"
echo "Prometheus  http://localhost:19090/alerts"
wait
