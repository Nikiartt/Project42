"""Event generator: 3 stations write run -> luminosity blocks -> events -> trigger values (Cassandra ONLY).
Timestamps come from Cassandra (toTimestamp(now())), ids from Cassandra-backed sequences.
When a lumi block / run is complete a marker row is added to export_queue (read by the Cassandra->Kafka loader).
Stop = finish the current run of every station, then exit."""
from __future__ import annotations

import argparse
import random
import threading
import time

from cassandra.query import BatchStatement, BatchType

from . import common as C

LB_PER_RUN = 3
EVENTS_PER_LB = 3


def lumi_quality(lumi: float) -> int:
    return 1 if lumi >= 0.9 else 2 if lumi >= 0.5 else 3


class Stats:
    def __init__(self):
        self.lock = threading.Lock()
        self.runs = self.lbs = self.events = 0

    def add(self, **kw):
        with self.lock:
            for k, v in kw.items():
                setattr(self, k, getattr(self, k) + v)

    def text(self) -> str:
        return f"runs={self.runs} lbs={self.lbs} events={self.events}"


def load_triggers(s) -> dict[int, list]:
    stations = sorted(r.station_id for r in s.execute("SELECT station_id FROM stations_by_id"))
    if not stations:
        raise RuntimeError("no stations found - run the setup first")
    cfg: dict[int, list] = {st: [] for st in stations}
    for r in s.execute(
        "SELECT trigger_id, station_id, trigger_position, trigger_name, threshold_min_value, "
        "threshold_max_value, end_time FROM trigger_configs_by_id"
    ):
        if r.end_time is None and r.station_id in cfg:
            cfg[r.station_id].append(r)
    for st, rows in cfg.items():
        if not rows:
            raise RuntimeError(f"station {st} has no trigger configs")
        for r in rows:
            if not r.threshold_min_value < r.threshold_max_value:
                raise RuntimeError(f"bad thresholds for trigger {r.trigger_id}")
        rows.sort(key=lambda r: r.trigger_position)
    return cfg


def station_loop(st, trigs, P, ids, s, rate, stop, stats, errors):
    interval = 1.0 / rate
    next_t = time.monotonic()
    try:
        while not stop.requested():  # a started run is ALWAYS completed
            run_id = ids.next("run")
            s.execute(P["ins_run"], (run_id, st))
            stats.add(runs=1)
            for _ in range(LB_PER_RUN):
                lb_id = ids.next("lb")
                s.execute(P["ins_lb"], (run_id, lb_id))
                stats.add(lbs=1)
                event_ids = []
                for _ in range(EVENTS_PER_LB):
                    delay = next_t - time.monotonic()
                    if delay > 0:
                        time.sleep(delay)
                    next_t = max(next_t + interval, time.monotonic() - 1.0)
                    event_id = ids.next("event")
                    s.execute(P["ins_ev"], (event_id, lb_id))
                    # 1..3 triggers fire (max value), the others stay at min value (0)
                    k = random.choices((1, 2, 3), (5, 3, 2))[0]
                    fired = set(random.sample(range(len(trigs)), k))
                    batch = BatchStatement(batch_type=BatchType.UNLOGGED)
                    for i, t in enumerate(trigs):
                        v = float(t.threshold_max_value if i in fired else t.threshold_min_value)
                        batch.add(P["ins_trg"], (event_id, t.trigger_id, ids.next("trigger_row"), v))
                    s.execute(batch)
                    event_ids.append(event_id)
                    stats.add(events=1)
                lumi = round(random.random(), 4)  # 0..1
                s.execute(P["end_lb"], (lumi, lumi_quality(lumi), run_id, lb_id))
                s.execute(P["queue"], (st, "lb", run_id, lb_id, event_ids))  # lumi block is complete
            s.execute(P["end_run"], (run_id,))
            s.execute(P["queue"], (st, "run", run_id, 0, None))  # run is complete
    except Exception as e:
        errors.append(f"station {st}: {e}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=float, default=3.0, help="events per second per station")
    args = ap.parse_args()

    stop = C.StopFlag("generator")
    cluster, s = C.cassandra_session()
    log = C.PipelineLog(s, "generator")
    try:
        cfg = load_triggers(s)
    except Exception as e:
        log.error(f"cannot start: {e}")
        raise

    ids = C.IdAllocator(s)
    P = {
        "ins_run": s.prepare("INSERT INTO runs_by_id (run_id, station_id, start_time) VALUES (?, ?, toTimestamp(now()))"),
        "end_run": s.prepare("UPDATE runs_by_id SET end_time = toTimestamp(now()) WHERE run_id = ?"),
        "ins_lb": s.prepare(
            "INSERT INTO luminosity_blocks_by_run (run_id, lb_id, start_time) VALUES (?, ?, toTimestamp(now()))"
        ),
        "end_lb": s.prepare(
            "UPDATE luminosity_blocks_by_run SET integrated_luminosity = ?, luminosity_quality = ?, "
            "end_time = toTimestamp(now()) WHERE run_id = ? AND lb_id = ?"
        ),
        "ins_ev": s.prepare("INSERT INTO events_by_id (event_id, lb_id, event_timestamp) VALUES (?, ?, toTimestamp(now()))"),
        "ins_trg": s.prepare(
            "INSERT INTO triggers_by_event (event_id, trigger_id, triggers_by_event_id, input_value) VALUES (?, ?, ?, ?)"
        ),
        "queue": s.prepare(
            "INSERT INTO export_queue (station_id, queued_at, kind, run_id, lb_id, event_ids) "
            "VALUES (?, now(), ?, ?, ?, ?)"
        ),
    }

    stats, errors = Stats(), []
    log.info(f"started: stations={sorted(cfg)} rate={args.rate} events/s per station (Cassandra only)")
    threads = [
        threading.Thread(target=station_loop, args=(st, trigs, P, ids, s, args.rate, stop, stats, errors), daemon=True)
        for st, trigs in cfg.items()
    ]
    for t in threads:
        t.start()

    last_hb = last_summary = 0.0
    while any(t.is_alive() for t in threads):
        time.sleep(0.5)
        now = time.time()
        if now - last_hb >= 2:
            state = "stopping" if stop.requested() else "running"
            log.status(state, stats.events, stats.text())
            last_hb = now
        if now - last_summary >= 15:
            log.info(f"progress: {stats.text()}")
            last_summary = now

    for e in errors:
        log.error(e)
    log.status("stopped", stats.events, stats.text())
    log.info(f"stopped (all runs completed): {stats.text()}")
    cluster.shutdown()


if __name__ == "__main__":
    main()