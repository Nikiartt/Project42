"""CERN simulation - Streamlit control panel.   Run:  streamlit run app.py"""
import json

import pandas as pd
import streamlit as st

from cern import common as C
from cern import procs
from cern import setup_tools as T
from cern import tables as TB

st.set_page_config(page_title="CERN simulation", page_icon="⚛️", layout="wide")
st.markdown("<style>.block-container{padding-top:1.5rem;padding-bottom:1rem}</style>", unsafe_allow_html=True)
st.title("⚛️ CERN simulation – control panel")
KS = C.KEYSPACE


@st.cache_resource(show_spinner=False)
def _cass():
    return C.cassandra_session(keyspace=None, timeout=4)


def cass_session():
    try:
        _, s = _cass()
        s.execute("SELECT release_version FROM system.local")
        return s
    except Exception:
        return None


def age(ts):
    if ts is None:
        return "-"
    return f"{int((C.utcnow() - ts).total_seconds())}s ago"


# ------------------------------------------------------------------ 1. connections
@st.fragment(run_every=5)
def section_connections():
    st.subheader("1 · Connections")
    rep = T.connection_report(cass_session())
    cols = st.columns(len(rep))
    for col, (name, (ok, detail)) in zip(cols, rep.items()):
        col.markdown(f"**{'🟢' if ok else '🔴'} {name}**")
        col.caption(detail)


# ------------------------------------------------------------------ 2. setup & validation
def section_setup():
    st.subheader("2 · Setup & validation")
    c1, c2, c3 = st.columns([1.2, 1, 4])
    if c1.button("⚙️ Run setup", help="Cassandra schema + seed, Kafka topics, ClickHouse databases (idempotent)"):
        with st.spinner("Running setup..."):
            st.session_state["setup_res"] = T.run_setup(cass_session())
    if c2.button("✅ Validate"):
        with st.spinner("Validating..."):
            st.session_state["val_res"] = T.validate(cass_session())
    if c3.button("🐳 docker compose up -d", help="Starts the stack (first start pulls images)"):
        with st.spinner("docker compose up ..."):
            st.session_state["compose_msg"] = procs.compose_up()
    if st.session_state.get("compose_msg"):
        st.caption(st.session_state["compose_msg"])
    for key in ("setup_res", "val_res"):
        for ok, name, detail in st.session_state.get(key, []):
            st.markdown(f"{'✅' if ok else '❌'} **{name}** – {detail}")


# ------------------------------------------------------------------ 3. processes
@st.fragment(run_every=3)
def section_processes():
    st.subheader("3 · Processes (start / stop)")
    states = procs.container_states()
    s = cass_session()
    pstat = {}
    if s:
        try:
            for r in s.execute(f"SELECT component, state, heartbeat, processed, details FROM {KS}.pipeline_status"):
                pstat[r.component] = r
        except Exception:
            pass

    def act(fn, *a):
        try:
            msg = fn(*a)
            if msg:
                st.toast(str(msg)[:200])
        except Exception as e:
            st.toast(f"Error: {e}")
        st.rerun(scope="fragment")

    def row(key, label, status, info, on_start, on_stop):
        c = st.columns([3.2, 2.2, 5, 1, 1])
        c[0].write(label)
        c[1].write(status)
        c[2].caption(info)
        if c[3].button("▶ Start", key=f"start_{key}"):
            act(*on_start)
        if c[4].button("■ Stop", key=f"stop_{key}"):
            act(*on_stop)

    st.caption("Docker services")
    for label, cname in [("Kafka", C.KAFKA_CONTAINER), ("Cassandra", C.CASSANDRA_CONTAINER),
                         ("ClickHouse", C.CLICKHOUSE_CONTAINER)]:
        stt = states.get(cname)
        status = ("🟢 " + stt) if stt and stt.startswith("Up") else ("⚪ " + (stt or "not created"))
        row(cname, f"🐳 {label}", status, cname, (procs.container_start, cname), (procs.container_stop, cname))

    st.caption("Local python processes (pipeline order)")
    rate = st.number_input("Generator speed: events/s per station", 0.5, 200.0, 3.0, 0.5, key="rate")
    workers = [
        ("1 · Event generator → Cassandra", "generator"),
        ("2 · Cassandra → Kafka loader", "cassandra_to_kafka"),
        ("3 · Reconstructor (Kafka → Kafka)", "reconstructor"),
        ("4 · Particles → Cassandra sink", "cassandra_sink"),
        ("5 · Kafka → ClickHouse internal sink", "clickhouse_sink"),
        ("6 · Kafka → ClickHouse open-data sink", "open_sink"),
    ]
    for label, name in workers:
        p = procs.worker_proc(name)
        if p and procs.stop_requested(name):
            status = "🟡 stopping"
        else:
            status = "🟢 running" if p else "⚪ stopped"
        r = pstat.get(name)
        info = f"{r.state} · processed={r.processed} · {r.details} · {age(r.heartbeat)}" if r else "no heartbeat yet"
        start = (procs.start_worker, name, "--rate", rate) if name == "generator" else (procs.start_worker, name)
        row(name, f"🐍 {label}", status, info, start, (procs.stop_worker, name))
    st.caption("Generator Stop finishes the current run of every station before exiting. "
               "Stop the generator first, wait ~5 s, then the rest.")


# ------------------------------------------------------------------ 4. open-data migration
@st.fragment(run_every=5)
def section_migration():
    st.subheader("4 · Open-data migration (cern_internal → Kafka → cern_open_data)")
    s = cass_session()
    try:
        ch = C.ch_client(TB.INTERNAL_DB)
        lo, hi, n = ch.query("SELECT min(run_id), max(run_id), uniqExact(run_id) FROM runs").first_row
    except Exception as e:
        st.info(f"Internal ClickHouse not ready: {str(e)[:120]}")
        return
    st.caption(f"Internal analytics holds {n} runs" + (f" (ids {lo}..{hi})" if n else ""))

    c1, c2, c3, c4 = st.columns([1.2, 1.2, 1, 1.4])
    a = c1.number_input("First run id", min_value=1, value=int(lo) if n else 1, step=1, key="mig_a")
    b = c2.number_input("Last run id", min_value=1, value=int(hi) if n else 1, step=1, key="mig_b")
    if c3.button("🔎 Preview"):
        try:
            q = ("SELECT (SELECT uniqExact(run_id) FROM runs WHERE run_id BETWEEN {a:UInt64} AND {b:UInt64}),"
                 "(SELECT uniqExact(lb_id) FROM luminosity_blocks WHERE run_id BETWEEN {a:UInt64} AND {b:UInt64}),"
                 "(SELECT uniqExact(event_id) FROM events WHERE run_id BETWEEN {a:UInt64} AND {b:UInt64}),"
                 "(SELECT uniqExact(trigger_record_id) FROM trigger_records WHERE run_id BETWEEN {a:UInt64} AND {b:UInt64}),"
                 "(SELECT uniqExact(particle_id) FROM particles WHERE run_id BETWEEN {a:UInt64} AND {b:UInt64})")
            r = ch.query(q, parameters={"a": int(a), "b": int(b)}).first_row
            st.session_state["mig_preview"] = (f"runs={r[0]} lumi blocks={r[1]} events={r[2]} "
                                               f"trigger records={r[3]} particles={r[4]}")
        except Exception as e:
            st.session_state["mig_preview"] = f"preview failed: {e}"
    if c4.button("💾 Save selection"):
        if not s:
            st.toast("Cassandra not reachable")
        elif a > b:
            st.toast("First run id must be <= last run id")
        else:
            jid = C.IdAllocator(s, block=1, prefix=f"{KS}.").next("migration_job")
            s.execute(f"INSERT INTO {KS}.migration_jobs (job_id, run_from, run_to, state, created_at, counts, message) "
                      f"VALUES (%s, %s, %s, 'ready', toTimestamp(now()), '', '')", (jid, int(a), int(b)))
            st.toast(f"Selection saved as job {jid}")
    if st.session_state.get("mig_preview"):
        st.caption(st.session_state["mig_preview"])

    jobs = []
    if s:
        try:
            jobs = sorted(s.execute(
                f"SELECT job_id, run_from, run_to, state, started_at, finished_at, counts, message "
                f"FROM {KS}.migration_jobs"), key=lambda r: r.job_id, reverse=True)[:6]
        except Exception:
            pass
    if jobs:
        df = pd.DataFrame([{"job": j.job_id, "runs": f"{j.run_from}..{j.run_to}", "state": j.state,
                            "counts": j.counts, "message": j.message} for j in jobs])
        st.dataframe(df, hide_index=True, height=190, use_container_width=True)
        d1, d2, d3 = st.columns([1.5, 1.3, 1.3])
        sel = d1.selectbox("Job", [j.job_id for j in jobs], key="mig_job", label_visibility="collapsed")
        mig_running = procs.worker_proc("open_migrator") is not None
        if d2.button("▶ Activate migration", disabled=mig_running):
            st.toast(procs.start_worker("open_migrator", "--job-id", sel))
            st.rerun(scope="fragment")
        if d3.button("■ Stop migration"):
            st.toast(procs.stop_worker("open_migrator", 30))
            st.rerun(scope="fragment")
        st.caption("Migrator: " + ("🟢 running" if mig_running else "⚪ idle")
                   + "  ·  the open-data sink (process 6) must be running to load the topics into cern_open_data")
    else:
        st.caption("No saved selections yet.")

    try:
        och = C.ch_client(TB.OPEN_DB)
        r = och.query("SELECT (SELECT uniqExact(run_id) FROM runs), (SELECT uniqExact(lb_id) FROM luminosity_blocks),"
                      "(SELECT uniqExact(event_id) FROM events), (SELECT uniqExact(trigger_record_id) FROM trigger_records),"
                      "(SELECT uniqExact(particle_id) FROM particles)").first_row
        st.caption(f"cern_open_data now holds: runs={r[0]} · lumi blocks={r[1]} · events={r[2]} · "
                   f"trigger records={r[3]} · particles={r[4]}")
    except Exception as e:
        st.caption(f"cern_open_data not ready: {str(e)[:100]}")


# ------------------------------------------------------------------ 5. analytics
@st.fragment(run_every=10)
def section_analytics():
    st.subheader("5 · Analytics (ClickHouse cern_internal)")
    try:
        ch = C.ch_client(TB.INTERNAL_DB)
        r = ch.query("SELECT (SELECT uniqExact(run_id) FROM runs), (SELECT uniqExact(lb_id) FROM luminosity_blocks),"
                     "(SELECT uniqExact(event_id) FROM events), (SELECT uniqExact(trigger_record_id) FROM trigger_records),"
                     "(SELECT uniqExact(particle_id) FROM particles)").first_row
        by_type = ch.query_df("SELECT particle_type, uniqExact(particle_id) AS particles, round(avg(pt), 2) AS avg_pt "
                              "FROM particles GROUP BY particle_type ORDER BY particles DESC")
        by_q = ch.query_df("SELECT luminosity_quality AS quality, uniqExact(event_id) AS events FROM events "
                           "GROUP BY quality ORDER BY quality")
        by_st = ch.query_df("SELECT station_id, uniqExact(event_id) AS events FROM events "
                            "GROUP BY station_id ORDER BY station_id")
    except Exception as e:
        st.info(f"ClickHouse not ready yet: {str(e)[:150]}")
        return
    m = st.columns(5)
    for col, label, val in zip(m, ["Runs", "Lumi blocks", "Events", "Trigger records", "Particles"], r):
        col.metric(label, f"{val:,}")
    c1, c2, c3 = st.columns(3)
    c1.caption("particles by type")
    c1.dataframe(by_type, hide_index=True, height=200)
    c2.caption("events by luminosity quality (1 best)")
    c2.dataframe(by_q, hide_index=True, height=200)
    c3.caption("events by station")
    c3.dataframe(by_st, hide_index=True, height=200)
    if not by_type.empty:
        st.bar_chart(by_type.set_index("particle_type")["particles"], height=160)


# ------------------------------------------------------------------ 6. logs
@st.fragment(run_every=4)
def section_logs():
    st.subheader("6 · Pipeline log (last 12, stored in Cassandra)")
    s = cass_session()
    if not s:
        st.info("Cassandra not reachable")
        return
    comp = st.selectbox("Component", ["all", "generator", "cassandra_to_kafka", "reconstructor", "cassandra_sink",
                                      "clickhouse_sink", "open_sink", "open_migrator"],
                        key="logcomp", label_visibility="collapsed")
    rows = []
    today = C.utcnow().date()
    try:
        for d in (today, today - pd.Timedelta(days=1)):
            for r in s.execute(
                f"SELECT log_ts, component, level, message FROM {KS}.pipeline_logs WHERE log_date = %s LIMIT 300",
                (d,)):
                if comp == "all" or r.component == comp:
                    rows.append((r.log_ts, r.component, r.level, r.message))
            if len(rows) >= 12:
                break
    except Exception as e:
        st.info(f"No logs yet ({str(e)[:80]})")
        return
    rows.sort(key=lambda x: x[0], reverse=True)
    df = pd.DataFrame(rows[:12], columns=["time (UTC)", "component", "level", "message"])
    if not df.empty:
        df["time (UTC)"] = pd.to_datetime(df["time (UTC)"]).dt.strftime("%H:%M:%S")
    st.dataframe(df, hide_index=True, height=300, use_container_width=True)
    with st.expander("Container log tail"):
        which = st.selectbox("Container", [C.CASSANDRA_CONTAINER, C.KAFKA_CONTAINER, C.CLICKHOUSE_CONTAINER],
                             key="clog")
        st.code(procs.container_logs(which, 30) or "(empty)")


section_connections()
section_setup()
section_processes()
section_migration()
section_analytics()
section_logs()