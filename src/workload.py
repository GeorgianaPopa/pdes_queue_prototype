"""
workload.py
Synthetic e-business workload generator for the 3-tier queuing network
(Web Front-End -> Application Server <-> Database Engine).

Using a fixed seed, every job is assigned deterministic attributes
(arrival time, request class, per-tier service times, and DB routing flag)
so that the sequential baseline and parallel CMB prototype execute the
exact same workload for strict correctness verification.
"""

from dataclasses import dataclass
import random
from typing import List


@dataclass(frozen=True)
class Job:
    job_id: int
    req_class: str          # "browse", "search", or "purchase"
    arrival_time: float     # External arrival timestamp at Web Front-End (LP1)
    web_service: float      # Service time at LP1 (Web Front-End)
    app_service_1: float    # Initial service time at LP2 (Application Server)
    needs_db: bool          # Whether the request queries LP3 (Database Engine)
    db_service: float       # Service time at LP3 (Database Engine)
    app_service_2: float    # Post-DB assembly service time at LP2


def generate_workload(
    num_jobs: int = 1000,
    arrival_rate: float = 0.8,
    min_service: float = 0.25,
    seed: int = 42,
) -> List[Job]:
    """
    Generate a reproducible synthetic e-business workload.
    Every service time is lower-bounded by `min_service` (> 0) to reflect
    minimum non-zero processing overhead and provide mathematically valid
    conservative lookahead.
    """
    rng = random.Random(seed)
    jobs: List[Job] = []
    current_time = 0.0

    # Request classes inspired by e-business workload profiles (Menascé et al., 2004; Ferrari et al., 2006)
    # (class_name, probability, mean_extra_web, mean_extra_app1, prob_db, mean_extra_db, mean_extra_app2)
    profiles = [
        ("browse",   0.50, 0.20, 0.25, 0.35, 0.30, 0.15),
        ("search",   0.35, 0.25, 0.40, 0.85, 0.55, 0.20),
        ("purchase", 0.15, 0.30, 0.55, 1.00, 0.75, 0.30),
    ]
    cumulative = [0.50, 0.85, 1.00]

    for jid in range(num_jobs):
        # Poisson arrivals -> exponential inter-arrival times
        inter_arrival = rng.expovariate(arrival_rate)
        current_time += inter_arrival

        u = rng.random()
        if u < cumulative[0]:
            cls, _, w_m, a1_m, p_db, db_m, a2_m = profiles[0]
        elif u < cumulative[1]:
            cls, _, w_m, a1_m, p_db, db_m, a2_m = profiles[1]
        else:
            cls, _, w_m, a1_m, p_db, db_m, a2_m = profiles[2]

        web_s = min_service + rng.expovariate(1.0 / w_m)
        app1_s = min_service + rng.expovariate(1.0 / a1_m)
        needs_db = rng.random() < p_db
        db_s = (min_service + rng.expovariate(1.0 / db_m)) if needs_db else 0.0
        app2_s = (min_service + rng.expovariate(1.0 / a2_m)) if needs_db else 0.0

        jobs.append(
            Job(
                job_id=jid,
                req_class=cls,
                arrival_time=current_time,
                web_service=web_s,
                app_service_1=app1_s,
                needs_db=needs_db,
                db_service=db_s,
                app_service_2=app2_s,
            )
        )
    return jobs
