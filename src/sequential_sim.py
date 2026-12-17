"""
sequential_sim.py
Validated sequential Discrete-Event Simulation (DES) baseline using a single
global future-event list (heapq) for the 3-tier e-business queuing network.
"""

import heapq
import time
from typing import Dict, List, Tuple
from src.workload import Job


# Deterministic tie-breaking priorities when two events share an exact timestamp
PRIO_DB_RETURN = 0
PRIO_WEB_TO_APP = 1
PRIO_APP_TO_DB = 2
PRIO_EXT_ARRIVAL = 3


def run_sequential(
    jobs: List[Job],
    link_delay: float = 0.15,
    work_loops: int = 0,
) -> Dict:
    """
    Execute the 3-tier queuing network sequentially.
    Optional `work_loops` simulates per-event computational workload
    (e.g., request parsing/logging/statistical updates) for performance studies.
    """
    t0 = time.perf_counter()

    # Future Event List: (timestamp, priority, job_id, event_type, job)
    fel: List[Tuple[float, int, int, str, Job]] = []
    for job in jobs:
        heapq.heappush(fel, (job.arrival_time, PRIO_EXT_ARRIVAL, job.job_id, "WEB_ARRIVAL", job))

    # Single-server FCFS free times for each tier
    free_web = 0.0
    free_app = 0.0
    free_db = 0.0

    # Per-tier utilization and queue stats
    busy_web = 0.0
    busy_app = 0.0
    busy_db = 0.0
    events_processed = 0

    completed: Dict[int, Dict] = {}

    while fel:
        ts, prio, jid, ev_type, job = heapq.heappop(fel)
        events_processed += 1

        # Optional synthetic CPU work per event
        if work_loops > 0:
            acc = 0
            for k in range(work_loops):
                acc += (k * 3) & 255

        if ev_type == "WEB_ARRIVAL":
            start = ts if ts > free_web else free_web
            finish = start + job.web_service
            free_web = finish
            busy_web += job.web_service
            heapq.heappush(
                fel,
                (finish + link_delay, PRIO_WEB_TO_APP, job.job_id, "APP_ARRIVAL", job),
            )

        elif ev_type == "APP_ARRIVAL":
            start = ts if ts > free_app else free_app
            finish = start + job.app_service_1
            free_app = finish
            busy_app += job.app_service_1
            if job.needs_db:
                heapq.heappush(
                    fel,
                    (finish + link_delay, PRIO_APP_TO_DB, job.job_id, "DB_ARRIVAL", job),
                )
            else:
                completed[job.job_id] = {
                    "job_id": job.job_id,
                    "req_class": job.req_class,
                    "arrival_time": job.arrival_time,
                    "completion_time": finish,
                    "response_time": finish - job.arrival_time,
                    "used_db": False,
                }

        elif ev_type == "DB_ARRIVAL":
            start = ts if ts > free_db else free_db
            finish = start + job.db_service
            free_db = finish
            busy_db += job.db_service
            heapq.heappush(
                fel,
                (finish + link_delay, PRIO_DB_RETURN, job.job_id, "DB_RETURN", job),
            )

        elif ev_type == "DB_RETURN":
            start = ts if ts > free_app else free_app
            finish = start + job.app_service_2
            free_app = finish
            busy_app += job.app_service_2
            completed[job.job_id] = {
                "job_id": job.job_id,
                "req_class": job.req_class,
                "arrival_time": job.arrival_time,
                "completion_time": finish,
                "response_time": finish - job.arrival_time,
                "used_db": True,
            }

    wall_time = time.perf_counter() - t0
    sim_horizon = max(c["completion_time"] for c in completed.values()) if completed else 0.0
    avg_resp = sum(c["response_time"] for c in completed.values()) / len(completed) if completed else 0.0

    return {
        "mode": "sequential",
        "wall_time_sec": wall_time,
        "sim_horizon": sim_horizon,
        "events_processed": events_processed,
        "completed_jobs": completed,
        "avg_response_time": avg_resp,
        "throughput": len(completed) / sim_horizon if sim_horizon > 0 else 0.0,
        "util_web": busy_web / sim_horizon if sim_horizon > 0 else 0.0,
        "util_app": busy_app / sim_horizon if sim_horizon > 0 else 0.0,
        "util_db": busy_db / sim_horizon if sim_horizon > 0 else 0.0,
    }
