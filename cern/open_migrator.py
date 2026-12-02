"""One-shot migration job: copies a range of runs (+ lumi blocks, events, trigger records, particles,
stations, trigger configurations) from ClickHouse cern_internal into the Kafka topics cern.open.*.
The open_sink worker loads those topics into cern_open_data."""
from __future__ import annotations

import argparse
import json
import time

from . import common as C
from . import tables as T

RANGE = "BETWEEN {a:UInt64} AND {b:UInt64}"
STATION_FILTER = f"station_id IN (SELECT DISTINCT station_id FROM runs WHERE run_id {RANGE})"

# entity -> WHERE clause on the internal table (all entities are filtered by the run range)
WHERE = {
    "stations": STATION_FILTER,
    "trigger_configurations": STATION_FILTER,
    "runs": f"run_id {RANGE}",
    "luminosity_blocks": f"run_id {RANGE}",
    "events": f"run_id {RANGE}",
    "trigger_records": f"run_id {RANGE}",
    "particles": f"run_id {RANGE}",
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--job-id", type=int, required=True)
    args = ap.parse_args()

    stop = C.StopFlag("open_migrator")
    cluster, s = C.cassandra_session()
    log = C.PipelineLog(s, "open_migrator")
    job = s.execute("SELECT run_from, run_to FROM migration_jobs WHERE job_id = %s", (args.job_id,)).one()
    if job is None:
        log.error(f"job {args.job_id} not found")
        raise SystemExit(1)
    a, b = job.run_from, job.run_to
    s.execute("UPDATE migration_jobs SET state = 'running', started_at = toTimestamp(now()), message = '' "
              "WHERE job_id = %s", (args.job_id,))
    log.info(f"job {args.job_id}: migrating runs {a}..{b} to open data")

    counts = {e: 0 for e in T.ENTITIES}
    errors: list[str] = []
    state, message = "done", ""

    def cb(err, _m):
        if err:
            errors.append(str(err))

    def progress():
        s.execute("UPDATE migration_jobs SET counts = %s WHERE job_id = %s", (json.dumps(counts), args.job_id))
        log.status("running", sum(counts.values()), json.dumps(counts))

    ch = C.ch_client(T.INTERNAL_DB)
    producer = C.kafka_producer()
    try:
        unit = {int(t): u for t, u in ch.query(
            "SELECT trigger_id, argMax(input_unit, updated_at) FROM trigger_configurations GROUP BY trigger_id"
        ).result_rows}
        params = {"a": a, "b": b}
        for entity in T.ENTITIES:  # dict order: stations, runs, ..., particles
            cols = T.ENTITIES[entity]["internal"]
            sql = f"SELECT {', '.join(cols)} FROM {entity} FINAL WHERE {WHERE[entity]}"
            n = 0
            with ch.query_rows_stream(sql, parameters=params) as stream:
                for row in stream:
                    payload = {c: (T.to_ms(v) if c in T.TS_COLS else v) for c, v in zip(cols, row)}
                    if entity == "trigger_records":
                        payload["input_unit"] = unit.get(payload["trigger_id"], "")
                    key = payload.get("event_id") or payload.get("run_id") or payload.get("station_id")
                    C.send_json(producer, T.topic(entity, True), key, payload, cb)
                    n += 1
                    if n % 2000 == 0:
                        producer.poll(0)
                        counts[entity] = n
                        if stop.requested():
                            raise InterruptedError("stopped by user")
                    if n % 20000 == 0:
                        progress()
            counts[entity] = n
            progress()
        producer.flush(60)
        if errors:
            raise RuntimeError(f"kafka delivery errors: {errors[:2]}")
        message = f"published {sum(counts.values())} rows"
    except InterruptedError as e:
        state, message = "stopped", str(e)
    except Exception as e:
        state, message = "failed", str(e)[:500]
        log.error(message)
    finally:
        producer.flush(30)
        s.execute(
            "UPDATE migration_jobs SET state = %s, finished_at = toTimestamp(now()), counts = %s, message = %s "
            "WHERE job_id = %s", (state, json.dumps(counts), message, args.job_id))
        log.status("stopped", sum(counts.values()), f"job {args.job_id}: {state}")
        log.info(f"job {args.job_id} {state}: {counts} {message}")
        cluster.shutdown()


if __name__ == "__main__":
    main()