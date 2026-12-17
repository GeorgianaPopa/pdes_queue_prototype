"""
cmb_parallel_sim.py
Parallel Discrete-Event Simulation (PDES) prototype implementing the
localized Chandy-Misra-Bryant (CMB) Null-Message conservative synchronization
protocol using Python's `multiprocessing` (OS processes + FIFO Queue channels).

Architecture (3 Logical Processes):
  LP1 (Web Front-End)  --->  LP2 (Application Server)  <--->  LP3 (Database Engine)

Because LP2 and LP3 form a feedback cycle, naive conservative waiting deadlocks.
Each LP advertises a mathematically valid lookahead lower bound:
    L = min_service + link_delay
using null messages whenever its guaranteed outgoing lower bound advances.
"""

import multiprocessing as mp
import queue
import time
from collections import deque
from typing import Dict, List, Optional, Tuple
from src.workload import Job

# Message types on FIFO point-to-point channels
MSG_EVENT = "EVENT"
MSG_NULL = "NULL"
MSG_DONE = "DONE"

# Tie-breaking priorities (identical to sequential_sim.py)
PRIO_DB_RETURN = 0
PRIO_WEB_TO_APP = 1
PRIO_APP_TO_DB = 2


def _do_cpu_work(work_loops: int) -> None:
    if work_loops > 0:
        acc = 0
        for k in range(work_loops):
            acc += (k * 3) & 255


def lp1_web_worker(
    jobs: List[Job],
    out_to_app: mp.Queue,
    stats_out: mp.Queue,
    min_service: float,
    link_delay: float,
    work_loops: int,
) -> None:
    """
    LP1: Web Front-End Server.
    Processes pre-generated external arrivals in timestamp order and forwards
    all jobs to LP2 over a FIFO channel. No incoming feedback cycle exists here.
    """
    server_free = 0.0
    busy_time = 0.0
    events_processed = 0
    real_sent = 0
    null_sent = 0

    for job in jobs:
        _do_cpu_work(work_loops)
        ts = job.arrival_time
        start = ts if ts > server_free else server_free
        finish = start + job.web_service
        server_free = finish
        busy_time += job.web_service
        events_processed += 1

        dest_ts = finish + link_delay
        out_to_app.put((MSG_EVENT, dest_ts, PRIO_WEB_TO_APP, job.job_id, job))
        real_sent += 1

    # Signal end of external stream to LP2
    out_to_app.put((MSG_DONE, float("inf"), 99, -1, None))
    stats_out.put({
        "lp": "LP1_Web",
        "events_processed": events_processed,
        "real_sent": real_sent,
        "null_sent": null_sent,
        "busy_time": busy_time,
    })


def lp2_app_worker(
    in_from_web: mp.Queue,
    in_from_db: mp.Queue,
    out_to_db: mp.Queue,
    results_out: mp.Queue,
    stats_out: mp.Queue,
    min_service: float,
    link_delay: float,
    work_loops: int,
) -> None:
    """
    LP2: Application Server.
    Has two FIFO input channels:
      - 'web': incoming jobs from LP1 (priority 1)
      - 'db' : returning query results from LP3 (priority 0)
    Forms a feedback cycle with LP3; uses CMB channel clocks and null messages
    to prevent deadlock while strictly obeying the Local Causality Constraint.
    """
    lookahead = min_service + link_delay
    server_free = 0.0
    busy_time = 0.0
    events_processed = 0
    real_sent = 0
    null_sent = 0
    in_flight_db = 0

    # Local buffers of unread REAL events per channel, and channel clocks (safe lower bounds)
    buf = {"web": deque(), "db": deque()}
    ch_clock = {"web": 0.0, "db": 0.0}
    ch_done = {"web": False, "db": False}
    last_sent_bound = 0.0
    completed: Dict[int, Dict] = {}

    def drain_channel(name: str, q: mp.Queue, block: bool = False) -> bool:
        """Read available messages from a FIFO channel; return True if anything arrived."""
        got_any = False
        if ch_done[name]:
            return False
        while True:
            try:
                msg = q.get(block=block, timeout=0.001) if (block and not got_any) else q.get_nowait()
            except queue.Empty:
                break
            got_any = True
            mtype, ts, prio, jid, payload = msg
            if mtype == MSG_EVENT:
                buf[name].append((ts, prio, jid, payload))
                # Since channel is FIFO, channel clock is at least the head event's timestamp
                ch_clock[name] = buf[name][0][0]
            elif mtype == MSG_NULL:
                if not buf[name] and ts > ch_clock[name]:
                    ch_clock[name] = ts
            elif mtype == MSG_DONE:
                ch_done[name] = True
                if not buf[name]:
                    ch_clock[name] = float("inf")
                break
        return got_any

    def maybe_send_null() -> None:
        nonlocal last_sent_bound, null_sent
        if ch_done["db"]:
            return
        safe_input = min(ch_clock["web"], ch_clock["db"])
        if safe_input == float("inf"):
            return
        new_bound = max(safe_input, server_free) + lookahead
        if new_bound > last_sent_bound + 1e-12:
            out_to_db.put((MSG_NULL, new_bound, 99, -1, None))
            last_sent_bound = new_bound
            null_sent += 1

    # Initial lookahead advertisement to break startup cycle wait with LP3
    maybe_send_null()

    while True:
        drain_channel("web", in_from_web, block=False)
        drain_channel("db", in_from_db, block=False)

        # Clean termination condition: LP1 finished, no buffered web/db events, no jobs at DB
        if ch_done["web"] and not buf["web"] and not buf["db"] and in_flight_db == 0:
            out_to_db.put((MSG_DONE, float("inf"), 99, -1, None))
            # Drain until LP3 confirms DONE
            while not ch_done["db"]:
                drain_channel("db", in_from_db, block=True)
            break

        # Update channel clocks from head of real buffers if present
        for name in ("web", "db"):
            if buf[name]:
                ch_clock[name] = buf[name][0][0]
            elif ch_done[name]:
                ch_clock[name] = float("inf")

        # Determine if an event is strictly safe under the Local Causality Constraint
        candidates = []
        for name in ("web", "db"):
            if buf[name]:
                ts, prio, jid, job = buf[name][0]
                other = "db" if name == "web" else "web"
                # Safe if other channel cannot deliver an earlier event (or smaller tie-break key)
                if ch_done[other] and not buf[other]:
                    is_safe = True
                elif buf[other]:
                    o_ts, o_prio, o_jid, _ = buf[other][0]
                    is_safe = (ts, prio, jid) < (o_ts, o_prio, o_jid)
                else:
                    # Other buffer empty: safe strictly if other channel clock > ts
                    is_safe = ch_clock[other] > ts
                if is_safe:
                    candidates.append((ts, prio, jid, name, job))

        if candidates:
            candidates.sort()
            ts, prio, jid, src_name, job = candidates[0]
            buf[src_name].popleft()
            if buf[src_name]:
                ch_clock[src_name] = buf[src_name][0][0]
            elif ch_done[src_name]:
                ch_clock[src_name] = float("inf")
            else:
                ch_clock[src_name] = max(ch_clock[src_name], ts)

            _do_cpu_work(work_loops)
            events_processed += 1

            if src_name == "web":
                start = ts if ts > server_free else server_free
                finish = start + job.app_service_1
                server_free = finish
                busy_time += job.app_service_1

                if job.needs_db:
                    dest_ts = finish + link_delay
                    out_to_db.put((MSG_EVENT, dest_ts, PRIO_APP_TO_DB, job.job_id, job))
                    last_sent_bound = max(last_sent_bound, dest_ts)
                    real_sent += 1
                    in_flight_db += 1
                else:
                    completed[job.job_id] = {
                        "job_id": job.job_id,
                        "req_class": job.req_class,
                        "arrival_time": job.arrival_time,
                        "completion_time": finish,
                        "response_time": finish - job.arrival_time,
                        "used_db": False,
                    }
                    maybe_send_null()
            else:  # returning from DB
                in_flight_db -= 1
                start = ts if ts > server_free else server_free
                finish = start + job.app_service_2
                server_free = finish
                busy_time += job.app_service_2
                completed[job.job_id] = {
                    "job_id": job.job_id,
                    "req_class": job.req_class,
                    "arrival_time": job.arrival_time,
                    "completion_time": finish,
                    "response_time": finish - job.arrival_time,
                    "used_db": True,
                }
                maybe_send_null()
        else:
            # No safe event yet: advertise updated lower bound and wait briefly for messages
            maybe_send_null()
            got_web = drain_channel("web", in_from_web, block=False)
            got_db = drain_channel("db", in_from_db, block=False)
            if not got_web and not got_db:
                # Block briefly on whichever channel is holding back the minimum clock
                if ch_clock["db"] <= ch_clock["web"] and not ch_done["db"]:
                    drain_channel("db", in_from_db, block=True)
                elif not ch_done["web"]:
                    drain_channel("web", in_from_web, block=True)
                else:
                    drain_channel("db", in_from_db, block=True)

    results_out.put(completed)
    stats_out.put({
        "lp": "LP2_App",
        "events_processed": events_processed,
        "real_sent": real_sent,
        "null_sent": null_sent,
        "busy_time": busy_time,
    })


def lp3_db_worker(
    in_from_app: mp.Queue,
    out_to_app: mp.Queue,
    stats_out: mp.Queue,
    min_service: float,
    link_delay: float,
    work_loops: int,
) -> None:
    """
    LP3: Database Engine.
    Single FIFO input from LP2 and single FIFO return channel to LP2.
    Because it has only one input channel, every arriving real message is
    immediately safe, and every incoming null message allows LP3 to advance
    its lookahead promise back to LP2, breaking the cycle deadlock.
    """
    lookahead = min_service + link_delay
    server_free = 0.0
    busy_time = 0.0
    events_processed = 0
    real_sent = 0
    null_sent = 0
    last_sent_bound = 0.0

    # Advertise initial lookahead promise
    init_bound = lookahead
    out_to_app.put((MSG_NULL, init_bound, 99, -1, None))
    last_sent_bound = init_bound
    null_sent += 1

    while True:
        mtype, ts, prio, jid, job = in_from_app.get()

        if mtype == MSG_DONE:
            out_to_app.put((MSG_DONE, float("inf"), 99, -1, None))
            break

        elif mtype == MSG_EVENT:
            _do_cpu_work(work_loops)
            start = ts if ts > server_free else server_free
            finish = start + job.db_service
            server_free = finish
            busy_time += job.db_service
            events_processed += 1

            dest_ts = finish + link_delay
            out_to_app.put((MSG_EVENT, dest_ts, PRIO_DB_RETURN, job.job_id, job))
            last_sent_bound = max(last_sent_bound, dest_ts)
            real_sent += 1

        elif mtype == MSG_NULL:
            # Propagate updated conservative lower bound back to LP2
            new_bound = max(ts, server_free) + lookahead
            if new_bound > last_sent_bound + 1e-12:
                out_to_app.put((MSG_NULL, new_bound, 99, -1, None))
                last_sent_bound = new_bound
                null_sent += 1

    stats_out.put({
        "lp": "LP3_DB",
        "events_processed": events_processed,
        "real_sent": real_sent,
        "null_sent": null_sent,
        "busy_time": busy_time,
    })


def run_cmb_parallel(
    jobs: List[Job],
    min_service: float = 0.25,
    link_delay: float = 0.15,
    work_loops: int = 0,
) -> Dict:
    """Launch the 3-LP parallel simulation using OS multiprocessing."""
    ctx = mp.get_context("spawn")  # Cross-platform safe (Windows/macOS/Linux)
    q_web_to_app = ctx.Queue()
    q_app_to_db = ctx.Queue()
    q_db_to_app = ctx.Queue()
    q_results = ctx.Queue()
    q_stats = ctx.Queue()

    p1 = ctx.Process(
        target=lp1_web_worker,
        args=(jobs, q_web_to_app, q_stats, min_service, link_delay, work_loops),
    )
    p2 = ctx.Process(
        target=lp2_app_worker,
        args=(q_web_to_app, q_db_to_app, q_app_to_db, q_results, q_stats, min_service, link_delay, work_loops),
    )
    p3 = ctx.Process(
        target=lp3_db_worker,
        args=(q_app_to_db, q_db_to_app, q_stats, min_service, link_delay, work_loops),
    )

    t0 = time.perf_counter()
    p1.start()
    p2.start()
    p3.start()

    completed = q_results.get()
    lp_stats = [q_stats.get() for _ in range(3)]

    p1.join()
    p2.join()
    p3.join()
    wall_time = time.perf_counter() - t0

    sim_horizon = max(c["completion_time"] for c in completed.values()) if completed else 0.0
    avg_resp = sum(c["response_time"] for c in completed.values()) / len(completed) if completed else 0.0
    total_real = sum(s["real_sent"] for s in lp_stats)
    total_null = sum(s["null_sent"] for s in lp_stats)
    total_events = sum(s["events_processed"] for s in lp_stats)
    stats_by_lp = {s["lp"]: s for s in lp_stats}

    return {
        "mode": "cmb_parallel",
        "wall_time_sec": wall_time,
        "sim_horizon": sim_horizon,
        "events_processed": total_events,
        "real_messages": total_real,
        "null_messages": total_null,
        "null_to_real_ratio": total_null / total_real if total_real > 0 else 0.0,
        "completed_jobs": completed,
        "avg_response_time": avg_resp,
        "throughput": len(completed) / sim_horizon if sim_horizon > 0 else 0.0,
        "util_web": stats_by_lp["LP1_Web"]["busy_time"] / sim_horizon if sim_horizon > 0 else 0.0,
        "util_app": stats_by_lp["LP2_App"]["busy_time"] / sim_horizon if sim_horizon > 0 else 0.0,
        "util_db": stats_by_lp["LP3_DB"]["busy_time"] / sim_horizon if sim_horizon > 0 else 0.0,
        "lp_stats": stats_by_lp,
    }
