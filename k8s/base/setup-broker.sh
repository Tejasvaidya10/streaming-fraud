#!/usr/bin/env bash
# Set up the broker: settings, then topics. Safe to run again.
set -euo pipefail

set_config() { rpk cluster config set "$1" "$2" -X admin.hosts="$ADMIN"; }

# A typo in a topic name must fail, not make a new topic.
set_config auto_create_topics_enabled false
# Save a message to disk before confirming it. With write caching the broker confirms first, so a
# crash loses messages that the generator and scorer were told are safe.
set_config write_caching_default false
# Report consumer lag as a metric. The default is to refresh it once a minute, which is too slow here.
set_config enable_consumer_group_metrics '["group","partition","consumer_lag"]'
set_config consumer_group_lag_collection_interval_sec 5

create() {
  local topic=$1 partitions=$2; shift 2
  if rpk topic describe "$topic" -X brokers="$BROKERS" >/dev/null 2>&1; then
    local have; have=$(rpk topic describe "$topic" -s -X brokers="$BROKERS" | awk '/^PARTITIONS/ {print $2}')
    [[ $have == "$partitions" ]] || { echo "$topic has $have partitions, not $partitions" >&2; exit 1; }
    echo "$topic already exists"
  else
    rpk topic create "$topic" -X brokers="$BROKERS" -p "$partitions" -r 1 "$@"
  fi
}

# Broker append time shows when events really arrived, and when scores were really published.
create transactions "$PARTITIONS" -c message.timestamp.type=LogAppendTime
create scores "$PARTITIONS" -c message.timestamp.type=LogAppendTime
create transactions.dlq 1
