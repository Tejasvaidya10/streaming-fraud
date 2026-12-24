#!/usr/bin/env bash
# Create the topics. Safe to run again: existing topics are left alone.
set -euo pipefail

create() {
  local topic=$1; shift
  if rpk topic describe "$topic" -X brokers="$BROKERS" >/dev/null 2>&1; then
    echo "$topic already exists"
  else
    rpk topic create "$topic" -X brokers="$BROKERS" -r 1 "$@"
  fi
}

# Broker append time lets the check measure the rate at which events arrive.
create transactions -p "$PARTITIONS" -c message.timestamp.type=LogAppendTime
create scores -p "$PARTITIONS"
create transactions.dlq -p 1
