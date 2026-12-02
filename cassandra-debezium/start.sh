#!/bin/bash
# Runs Cassandra (official entrypoint) and the Debezium connector side by side.
# Debezium can be paused/resumed without touching Cassandra via the flag file below
# (the Streamlit app uses this).
set -u
STATE=/debezium/state
FLAG=$STATE/debezium.disabled
mkdir -p "$STATE/offsets" "$STATE/relocation"
chown -R cassandra:cassandra "$STATE"

run_as_cassandra() {
  if command -v gosu >/dev/null 2>&1; then gosu cassandra "$@"; else runuser -u cassandra -- "$@"; fi
}

# JVM module flags: take them from the image's own Cassandra options file
JV=$(java -version 2>&1 | sed -n 's/.*version "\([0-9]*\).*/\1/p' | head -1)
OPTS=/etc/cassandra/jvm${JV}-server.options
[ -f "$OPTS" ] || OPTS=/etc/cassandra/jvm11-server.options
JVM_FLAGS=$(grep -hE '^--add-(exports|opens)' "$OPTS" 2>/dev/null | tr '\r\n' '  ')
if [ -z "$JVM_FLAGS" ]; then
  JVM_FLAGS="--add-exports java.base/jdk.internal.misc=ALL-UNNAMED --add-exports java.base/jdk.internal.ref=ALL-UNNAMED --add-exports java.base/sun.nio.ch=ALL-UNNAMED --add-exports java.management.rmi/com.sun.jmx.remote.internal.rmi=ALL-UNNAMED --add-exports java.rmi/sun.rmi.registry=ALL-UNNAMED --add-exports java.rmi/sun.rmi.server=ALL-UNNAMED --add-exports java.sql/java.sql=ALL-UNNAMED --add-opens java.base/java.lang.module=ALL-UNNAMED --add-opens java.base/jdk.internal.loader=ALL-UNNAMED --add-opens java.base/jdk.internal.ref=ALL-UNNAMED --add-opens java.base/jdk.internal.reflect=ALL-UNNAMED --add-opens java.base/jdk.internal.math=ALL-UNNAMED --add-opens java.base/jdk.internal.module=ALL-UNNAMED --add-opens java.base/jdk.internal.util.jar=ALL-UNNAMED --add-opens jdk.management/com.sun.management.internal=ALL-UNNAMED"
fi

debezium_loop() {
  while true; do
    if [ -f "$FLAG" ]; then sleep 2; continue; fi
    echo "[debezium-launcher] starting connector"
    run_as_cassandra java -Xms256m -Xmx512m $JVM_FLAGS \
      -Dcassandra.storagedir=/var/lib/cassandra \
      -Dcassandra.config=file:///etc/cassandra/cassandra.yaml \
      -Dlogback.configurationFile=/debezium/logback.xml \
      -jar /debezium/debezium-connector-cassandra.jar /debezium/config.properties
    echo "[debezium-launcher] connector exited (code $?), retry in 5s"
    sleep 5
  done
}

# 1) Cassandra through the official entrypoint (applies env vars, drops to user cassandra)
docker-entrypoint.sh cassandra -f &
CASS_PID=$!

shutdown() {
  echo "[launcher] shutting down"
  [ -n "${DBZ_PID:-}" ] && kill "$DBZ_PID" 2>/dev/null
  pkill -f '[d]ebezium-connector-cassandra' 2>/dev/null
  kill -TERM "$CASS_PID" 2>/dev/null
  wait "$CASS_PID"
  exit 0
}
trap shutdown TERM INT

# 2) wait until CQL answers, then start Debezium
until cqlsh -e "DESCRIBE KEYSPACES" >/dev/null 2>&1; do
  kill -0 "$CASS_PID" 2>/dev/null || { echo "[launcher] Cassandra died"; exit 1; }
  sleep 3
done
echo "[launcher] Cassandra is up"

debezium_loop &
DBZ_PID=$!
wait "$CASS_PID"