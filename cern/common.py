"""Shared config + helpers for every local Python process (workers and Streamlit)."""
from __future__ import annotations

import datetime as dt
import json
import os
import signal
import sys
import time
from pathlib import Path

from . import tables as T

ROOT = Path(__file__).resolve().parent.parent
RUNTIME = ROOT / "runtime"
for _d in ("pids", "ctl", "logs"):
    (RUNTIME / _d).mkdir(parents=True, exist_ok=True)

# ---------------- endpoints as seen from the host ----------------
CASSANDRA_HOSTS = os.getenv("CASSANDRA_HOSTS", "127.0.0.1").split(",")
CASSANDRA_PORT = int(os.getenv("CASSANDRA_PORT", "9042"))
KEYSPACE = "cern_internal_data"

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9094")

CH_HOST = os.getenv("CH_HOST", "localhost")
CH_PORT = int(os.getenv("CH_PORT", "8123"))
CH_USER = os.getenv("CH_USER", "cern")
CH_PASSWORD = os.getenv("CH_PASSWORD", "cern")

KAFKA_CONTAINER = "cern-kafka"
CASSANDRA_CONTAINER = "cern-cassandra"
CLICKHOUSE_CONTAINER = "cern-clickhouse"


def utcnow() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)


# ---------------- stop control for worker processes ----------------
def stop_file(name: str) -> Path:
    return RUNTIME / "ctl" / f"{name}.stop"


class StopFlag:
    """True when the Streamlit app asked for a stop (file) or Ctrl+C / SIGTERM arrived."""

    def __init__(self, name: str):
        self.name = name
        self._sig = False
        for s in (signal.SIGINT, signal.SIGTERM):
            try:
                signal.signal(s, self._handler)
            except Exception:
                pass

    def _handler(self, *_):
        self._sig = True

    def requested(self) -> bool:
        return self._sig or stop_file(self.name).exists()


# ---------------- Cassandra ----------------
def cassandra_session(keyspace: str | None = KEYSPACE, timeout: float = 10):
    from cassandra.cluster import Cluster

    kwargs = {}
    if sys.version_info >= (3, 12):  # asyncore was removed in Python 3.12
        from cassandra.io.asyncioreactor import AsyncioConnection

        kwargs["connection_class"] = AsyncioConnection
    cluster = Cluster(
        CASSANDRA_HOSTS, port=CASSANDRA_PORT, protocol_version=4, connect_timeout=timeout, **kwargs
    )
    session = cluster.connect(keyspace) if keyspace else cluster.connect()
    return cluster, session


class PipelineLog:
    """Writes minimal trace logs + heartbeat/status into Cassandra (and stdout)."""

    def __init__(self, session, component: str):
        self.component = component
        self.s = session
        self._log = session.prepare(
            "INSERT INTO pipeline_logs (log_date, log_ts, log_id, component, level, message) "
            "VALUES (toDate(now()), toTimestamp(now()), now(), ?, ?, ?)"
        )
        self._status = session.prepare(
            "INSERT INTO pipeline_status (component, state, heartbeat, processed, details) "
            "VALUES (?, ?, toTimestamp(now()), ?, ?)"
        )

    def log(self, level: str, msg: str):
        print(f"{utcnow():%H:%M:%S} [{self.component}] {level}: {msg}", flush=True)
        try:
            self.s.execute(self._log, (self.component, level, msg[:1000]))
        except Exception as e:  # logging must never kill a worker
            print(f"(log write failed: {e})", flush=True)

    def info(self, msg):
        self.log("INFO", msg)

    def warn(self, msg):
        self.log("WARN", msg)

    def error(self, msg):
        self.log("ERROR", msg)

    def status(self, state: str, processed: int = 0, details: str = ""):
        try:
            self.s.execute(self._status, (self.component, state, int(processed), details[:300]))
        except Exception as e:
            print(f"(status write failed: {e})", flush=True)


class IdAllocator:
    """Ids are owned by Cassandra: blocks are reserved with a lightweight transaction (CAS).
    prefix: "" when the session is bound to the keyspace, or "cern_internal_data." otherwise."""

    def __init__(self, session, block: int = 1000, prefix: str = ""):
        import threading

        self.s = session
        self.block = block
        self.cur: dict[str, list[int]] = {}  # name -> [next_id, last_id_of_block]
        self.lock = threading.Lock()
        t = f"{prefix}id_sequences"
        self._seed = session.prepare(f"INSERT INTO {t} (seq_name, last_id) VALUES (?, 0) IF NOT EXISTS")
        self._read = session.prepare(f"SELECT last_id FROM {t} WHERE seq_name = ?")
        self._cas = session.prepare(f"UPDATE {t} SET last_id = ? WHERE seq_name = ? IF last_id = ?")

    def _reserve(self, name: str):
        self.s.execute(self._seed, (name,))
        for _ in range(100):
            last = self.s.execute(self._read, (name,)).one().last_id
            res = self.s.execute(self._cas, (last + self.block, name, last))
            if res.was_applied:
                return last + 1, last + self.block
        raise RuntimeError(f"could not reserve ids for {name}")

    def next(self, name: str) -> int:
        with self.lock:
            cur = self.cur.get(name)
            if cur is None or cur[0] > cur[1]:
                start, end = self._reserve(name)
                cur = self.cur[name] = [start, end]
            val = cur[0]
            cur[0] += 1
            return val


# ---------------- Kafka ----------------
def kafka_consumer(group: str, topics: list[str]):
    from confluent_kafka import Consumer

    c = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "session.timeout.ms": 15000,
        }
    )
    c.subscribe(topics)
    return c


def kafka_producer():
    from confluent_kafka import Producer

    return Producer(
        {"bootstrap.servers": KAFKA_BOOTSTRAP, "acks": "all", "enable.idempotence": True, "linger.ms": 20}
    )


def send_json(producer, topic: str, key, obj: dict, on_delivery=None):
    value = json.dumps(obj)
    while True:
        try:
            producer.produce(topic, key=str(key), value=value, on_delivery=on_delivery)
            return
        except BufferError:
            producer.poll(0.2)


# ---------------- ClickHouse ----------------
def ch_client(db: str | None = None):
    import clickhouse_connect

    return clickhouse_connect.get_client(
        host=CH_HOST, port=CH_PORT, username=CH_USER, password=CH_PASSWORD,
        database=db or "default", connect_timeout=3, send_receive_timeout=120,
    )


def make_ch_writer(db: str, kind: str):
    """Returns write(batch) for run_sink; batch = [(topic, payload_dict)]. kind: 'internal' | 'open'."""
    state = {"c": None}

    def write(batch):
        by_entity: dict[str, list] = {}
        for topic, payload in batch:
            ent = T.TOPIC_TO_ENTITY.get(topic)
            if ent:
                by_entity.setdefault(ent, []).append(payload)
        try:
            if state["c"] is None:
                state["c"] = ch_client(db)
            for ent, items in by_entity.items():
                cols = T.ENTITIES[ent][kind]
                state["c"].insert(ent, [T.row_for(p, cols) for p in items], column_names=cols)
        except Exception:
            state["c"] = None  # reconnect on retry
            raise

    return write


# ---------------- generic Kafka -> sink loop ----------------
def run_sink(component: str, group: str, topics: list[str], write_batch, max_batch: int = 2000, max_wait: float = 1.0):
    """Kafka -> sink loop: batch of (topic, payload), write (retry until OK), then commit offsets."""
    from confluent_kafka import KafkaError

    stop = StopFlag(component)
    cluster, s = cassandra_session()
    log = PipelineLog(s, component)
    consumer = kafka_consumer(group, topics)
    log.info(f"started (group={group}, topics={len(topics)})")
    batch: list = []
    total = 0
    t_batch = time.time()
    last_hb = last_summary = last_err = 0.0

    def flush() -> bool:
        nonlocal batch, total, last_err
        while True:
            try:
                write_batch(batch)
                break
            except Exception as e:
                if time.time() - last_err > 30:
                    log.error(f"write failed, retrying: {str(e)[:300]}")
                    last_err = time.time()
                if stop.requested():
                    return False
                time.sleep(3)
        consumer.commit(asynchronous=False)
        total += len(batch)
        batch = []
        return True

    try:
        while not stop.requested():
            msg = consumer.poll(0.3)
            if msg is not None:
                if msg.error():
                    if msg.error().code() not in (KafkaError._PARTITION_EOF, KafkaError.UNKNOWN_TOPIC_OR_PART):
                        log.warn(str(msg.error()))
                elif msg.value():
                    try:
                        batch.append((msg.topic(), json.loads(msg.value())))
                    except ValueError:
                        log.warn("bad json skipped")
            now = time.time()
            if batch and (len(batch) >= max_batch or now - t_batch >= max_wait):
                flush()
                t_batch = time.time()
            elif not batch:
                t_batch = now
            if now - last_hb >= 2:
                log.status("running", total, f"pending={len(batch)}")
                last_hb = now
            if now - last_summary >= 30:
                log.info(f"written so far: {total}")
                last_summary = now
        if batch:
            flush()
    finally:
        log.status("stopped", total)
        log.info(f"stopped, total written {total}")
        consumer.close()
        cluster.shutdown()