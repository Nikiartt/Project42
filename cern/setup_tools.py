"""Setup, validation and connection checks used by the Streamlit app."""
from __future__ import annotations

from . import common as C
from . import procs
from . import tables as T

EXPECTED_TABLES = {
    "stations_by_id", "runs_by_id", "luminosity_blocks_by_run", "events_by_id", "trigger_configs_by_id",
    "triggers_by_event", "particles_by_event", "id_sequences", "export_queue", "export_checkpoint",
    "migration_jobs", "pipeline_logs", "pipeline_status",
}
KS = C.KEYSPACE


def kafka_admin():
    from confluent_kafka.admin import AdminClient

    return AdminClient({"bootstrap.servers": C.KAFKA_BOOTSTRAP, "socket.timeout.ms": 3000})


def kafka_topics() -> list[str]:
    return sorted(kafka_admin().list_topics(timeout=3).topics)


# ---------------- setup ----------------
def split_cql(text: str) -> list[str]:
    lines = [l for l in text.splitlines() if not l.strip().startswith("--")]
    return [x.strip() for x in "\n".join(lines).split(";") if x.strip()]


def apply_cql(session, path) -> str:
    if session is None:
        raise RuntimeError("Cassandra not reachable")
    stmts = split_cql(path.read_text(encoding="utf-8"))
    if not stmts:
        raise RuntimeError(f"{path.name} contains no statements (empty file?)")
    for st in stmts:
        session.execute(st)
    return f"{len(stmts)} statements"


def create_topics() -> str:
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import NewTopic

    admin = kafka_admin()
    existing = set(admin.list_topics(timeout=5).topics)
    todo = [t for t in T.ALL_TOPICS if t not in existing]
    if not todo:
        return "all topics already exist"
    for t, f in admin.create_topics([NewTopic(t, num_partitions=1, replication_factor=1) for t in todo]).items():
        try:
            f.result()
        except KafkaException as e:
            if e.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
    return f"{len(todo)} created, {len(T.ALL_TOPICS) - len(todo)} already existed"


def init_clickhouse() -> str:
    text = (C.ROOT / "clickhouse" / "init.sql").read_text(encoding="utf-8")
    stmts = split_cql(text)
    if not stmts:
        raise RuntimeError("init.sql contains no statements (empty file?)")
    client = C.ch_client()
    for st in stmts:
        client.command(st)
    return f"{len(stmts)} statements"


def run_setup(session):
    out = []

    def step(name, fn):
        try:
            out.append((True, name, fn() or "ok"))
        except Exception as e:
            out.append((False, name, str(e)[:250]))

    step("Cassandra schema", lambda: apply_cql(session, C.ROOT / "cql" / "schema.cql"))
    step("Cassandra seed (3 stations, 24 triggers)", lambda: apply_cql(session, C.ROOT / "cql" / "seed.cql"))
    step("Kafka topics", create_topics)
    step("ClickHouse databases + tables", init_clickhouse)
    return out


# ---------------- validation ----------------
def validate(session):
    res = []

    def add(name, ok, detail=""):
        res.append((bool(ok), name, str(detail)))

    if session is None:
        add("Cassandra connection", False, "not reachable")
        return res
    try:
        rows = session.execute("SELECT table_name FROM system_schema.tables WHERE keyspace_name = %s", (KS,))
        missing = EXPECTED_TABLES - {r.table_name for r in rows}
        add("Cassandra tables", not missing, "all present" if not missing else f"missing: {sorted(missing)}")

        stations = [r.station_id for r in session.execute(f"SELECT station_id FROM {KS}.stations_by_id")]
        add("3 stations", len(stations) == 3, sorted(stations))
        per, bad = {}, 0
        for r in session.execute(
            f"SELECT station_id, threshold_min_value, threshold_max_value FROM {KS}.trigger_configs_by_id"):
            per[r.station_id] = per.get(r.station_id, 0) + 1
            if (r.threshold_min_value, r.threshold_max_value) != (0.0, 10.0):
                bad += 1
        add("8 triggers per station (thresholds 0..10)",
            sorted(per.items()) == [(x, 8) for x in sorted(stations)] and not bad, dict(sorted(per.items())))

        evs = [r.event_id for r in session.execute(f"SELECT event_id FROM {KS}.events_by_id LIMIT 5")]
        if evs:
            ok = True
            for e in evs:
                vals = [r.input_value for r in session.execute(
                    f"SELECT input_value FROM {KS}.triggers_by_event WHERE event_id = %s", (e,))]
                ok &= len(vals) == 8 and set(vals) <= {0.0, 10.0} and 1 <= sum(v > 0 for v in vals) <= 3
            add("Sample events: 8 triggers each, values 0/10, 1-3 fired", ok, f"checked {len(evs)} events")
    except Exception as e:
        add("Cassandra validation", False, str(e)[:200])

    try:
        topics = set(kafka_topics())
        miss = [t for t in T.ALL_TOPICS if t not in topics]
        add("Kafka topics (14)", not miss, "all present" if not miss else f"missing: {len(miss)}")
    except Exception as e:
        add("Kafka topics", False, str(e)[:120])
    try:
        ch = C.ch_client()
        for db in (T.INTERNAL_DB, T.OPEN_DB):
            n = int(ch.command(f"SELECT count() FROM system.tables WHERE database = '{db}'"))
            add(f"ClickHouse {db}: {len(T.ENTITIES)} tables", n == len(T.ENTITIES), f"found {n}")
    except Exception as e:
        add("ClickHouse databases", False, str(e)[:120])
    return res


# ---------------- connection report ----------------
def connection_report(session):
    rep = {}
    states = procs.container_states()

    def cstate(name):
        return states.get(name, "not created")

    if session is not None:
        try:
            v = session.execute("SELECT release_version FROM system.local").one()[0]
            rep["Cassandra"] = (True, f"v{v} · {cstate(C.CASSANDRA_CONTAINER)}")
        except Exception as e:
            rep["Cassandra"] = (False, str(e)[:60])
    else:
        rep["Cassandra"] = (False, cstate(C.CASSANDRA_CONTAINER))
    try:
        rep["Kafka"] = (True, f"{len(kafka_topics())} topics · {cstate(C.KAFKA_CONTAINER)}")
    except Exception:
        rep["Kafka"] = (False, cstate(C.KAFKA_CONTAINER))
    try:
        v = C.ch_client().command("SELECT version()")
        rep["ClickHouse"] = (True, f"v{v} · {cstate(C.CLICKHOUSE_CONTAINER)}")
    except Exception:
        rep["ClickHouse"] = (False, cstate(C.CLICKHOUSE_CONTAINER))
    return rep