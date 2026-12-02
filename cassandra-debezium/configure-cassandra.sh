#!/bin/bash
# Build-time: enable CDC in cassandra.yaml (set existing key or append a new one).
set -e
F=/etc/cassandra/cassandra.yaml

set_key() {
  if grep -Eq "^$1:" "$F"; then
    sed -i -E "s|^$1:.*|$1: $2|" "$F"
  else
    printf '\n%s: %s\n' "$1" "$2" >> "$F"
  fi
}

set_key cdc_enabled true
set_key cdc_raw_directory /var/lib/cassandra/cdc_raw
set_key commitlog_directory /var/lib/cassandra/commitlog

# faster commit-log sync -> CDC index file is updated every second (low latency)
if grep -Eq "^commitlog_sync_period_in_ms:" "$F"; then
  set_key commitlog_sync_period_in_ms 1000
else
  set_key commitlog_sync_period 1000ms
fi

echo "--- resulting CDC / commitlog settings ---"
grep -E "^(cdc_enabled|cdc_raw_directory|commitlog_directory|commitlog_sync)" "$F"