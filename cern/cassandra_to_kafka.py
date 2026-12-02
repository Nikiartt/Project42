"""Cassandra -> Kafka loader (independent of the generator).
Reads export_queue (a row = a COMPLETE lumi block or run), loads the data from the Cassandra tables and
publishes it to Kafka topics cern.<entity>. A per-station checkpoint (export_checkpoint) makes it restartable
(at-least-once; all consumers are idempotent)."""
from __future__ import annotations

import time

from cassandra.concurrent import execute_concurrent_with_args

from . import common as C
from . import tables as T

CONSUMER = "cassandra_to_kafka"


def main():
    stop = C.StopFlag(CONSUMER)
    cluster, s = C.cassandra_session()
    log = C.PipelineLog(s, CONSUMER)
    producer = C.kafka_producer()
    errors: list[str] = []
    counts = {"stations": 0, "trigger_configurations": 0, "runs": 0, "luminosity_blocks": 0,
              "events": 0, "trigger_records": 0}

    def cb(err, _msg):
        if err:
            errors.append(str(err))

    def send(entity: str, key, payload: dict):
        C.send_json(producer, T.topic(entity), key, payload, cb)
        counts[entity] += 1

    P = {
        "q_first": s.prepare("SELECT queued_at, kind, run_id, lb_id, event_ids FROM export_queue WHERE station_id = ? LIMIT 200"),
        "q_next": s.prepare(
            "SELECT queued_at, kind, run_id, lb_id, event_ids FROM export_queue "
            "WHERE station_id = ? AND queued_at > ? LIMIT 200"),
        "lb": s.prepare(
            "SELECT integrated_luminosity, luminosity_quality, start_time, end_time "
            "FROM luminosity_blocks_by_run WHERE run_id = ? AND lb_id = ?"),
        "ev": s.prepare("SELECT event_timestamp FROM events_by_id WHERE event_id = ?"),
        "trg": s.prepare("SELECT triggers_by_event_id, trigger_id, input_value FROM triggers_by_event WHERE event_id = ?"),
        "run": s.prepare("SELECT station_id, start_time, end_time FROM runs_by_id WHERE run_id = ?"),
        "cp_get": s.prepare("SELECT last_queued_at FROM export_checkpoint WHERE consumer = ? AND station_id = ?"),
        "cp_set": s.prepare(
            "INSERT INTO export_checkpoint (consumer, station_id, last_queued_at, updated_at) "
            "VALUES (?, ?, ?, toTimestamp(now()))"),
    }

    # ---- reference data: stations + trigger configurations (small, re-sent at every start) ----
    stations = sorted(r.station_id for r in s.execute("SELECT station_id FROM stations_by_id"))
    if not stations:
        log.error("no stations found - run the setup first")
        raise SystemExit(1)
    for r in s.execute("SELECT station_id, start_time, end_time FROM stations_by_id"):
        send("stations", r.station_id, {"station_id": r.station_id, "start_time": T.to_ms(r.start_time),
                                        "end_time": T.to_ms(r.end_time)})
    unit = {}
    for r in s.execute("SELECT trigger_id, start_time, end_time, station_id, trigger_level, trigger_row, "
                       "trigger_position, trigger_name, input_unit, threshold_min_value, threshold_max_value "
                       "FROM trigger_configs_by_id"):
        unit[r.trigger_id] = r.input_unit
        send("trigger_configurations", f"{r.trigger_id}", {
            "trigger_id": r.trigger_id, "station_id": r.station_id, "trigger_level": r.trigger_level,
            "trigger_row": r.trigger_row, "trigger_position": r.trigger_position,
            "trigger_name": r.trigger_name, "input_unit": r.input_unit,
            "threshold_min_value": r.threshold_min_value, "threshold_max_value": r.threshold_max_value,
            "start_time": T.to_ms(r.start_time), "end_time": T.to_ms(r.end_time)})
    producer.flush(15)

    checkpoint = {}
    for st in stations:
        row = s.execute(P["cp_get"], (CONSUMER, st)).one()
        checkpoint[st] = row.last_queued_at if row else None

    def export_lb(st, run_id, lb_id, event_ids):
        lb = s.execute(P["lb"], (run_id, lb_id)).one()
        if lb is None or lb.integrated_luminosity is None:
            raise RuntimeError(f"lumi block {lb_id} is not complete")
        lumi, quality = lb.integrated_luminosity, lb.luminosity_quality
        ids = [(e,) for e in event_ids]
        ev_res = execute_concurrent_with_args(s, P["ev"], ids, concurrency=32)
        tr_res = execute_concurrent_with_args(s, P["trg"], ids, concurrency=32)
        for (e,), (ok1, r1), (ok2, r2) in zip(ids, ev_res, tr_res):
            if not ok1:
                raise r1
            if not ok2:
                raise r2
            ev = r1.one()
            if ev is None:
                continue
            base = {"event_id": e, "station_id": st, "run_id": run_id, "lb_id": lb_id,
                    "event_timestamp": T.to_ms(ev.event_timestamp), "luminosity_quality": quality}
            send("events", e, base)
            for t in r2:
                send("trigger_records", e, {**base, "trigger_record_id": t.triggers_by_event_id,
                                            "integrated_luminosity": lumi, "trigger_id": t.trigger_id,
                                            "input_value": t.input_value,
                                            "input_unit": unit.get(t.trigger_id, "")})
        send("luminosity_blocks", lb_id, {
            "lb_id": lb_id, "station_id": st, "run_id": run_id, "integrated_luminosity": lumi,
            "luminosity_quality": quality, "start_time": T.to_ms(lb.start_time), "end_time": T.to_ms(lb.end_time)})

    def export_run(st, run_id):
        r = s.execute(P["run"], (run_id,)).one()
        if r is None:
            return
        send("runs", run_id, {"run_id": run_id, "station_id": r.station_id,
                              "start_time": T.to_ms(r.start_time), "end_time": T.to_ms(r.end_time)})

    log.info(f"started: stations={stations}, checkpoints={ {k: (str(v)[:8] if v else None) for k, v in checkpoint.items()} }")
    last_hb = last_summary = 0.0
    try:
        while not stop.requested():
            did = 0
            for st in stations:
                if stop.requested():
                    break
                last = checkpoint[st]
                try:
                    rows = list(s.execute(P["q_next"], (st, last)) if last else s.execute(P["q_first"], (st,)))
                    if not rows:
                        continue
                    for r in rows:
                        if r.kind == "lb":
                            export_lb(st, r.run_id, r.lb_id, list(r.event_ids or []))
                        elif r.kind == "run":
                            export_run(st, r.run_id)
                    producer.flush(30)
                    if errors:
                        raise RuntimeError(f"kafka delivery errors: {errors[:2]}")
                    s.execute(P["cp_set"], (CONSUMER, st, rows[-1].queued_at))
                    checkpoint[st] = rows[-1].queued_at
                    did += len(rows)
                except Exception as e:
                    errors.clear()
                    log.error(f"station {st}: {str(e)[:300]} (will retry)")
                    time.sleep(2)
            now = time.time()
            if now - last_hb >= 2:
                log.status("running", counts["events"],
                           f"lbs={counts['luminosity_blocks']} events={counts['events']} "
                           f"trigger_records={counts['trigger_records']} runs={counts['runs']}")
                last_hb = now
            if now - last_summary >= 30:
                log.info(f"published: {counts}")
                last_summary = now
            if not did:
                time.sleep(0.5)
    finally:
        producer.flush(15)
        log.status("stopped", counts["events"], str(counts))
        log.info(f"stopped, published: {counts}")
        cluster.shutdown()


if __name__ == "__main__":
    main()