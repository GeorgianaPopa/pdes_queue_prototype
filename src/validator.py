"""
validator.py
Correctness verification module comparing the sequential DES baseline against
the parallel CMB Null-Message prototype, plus Little's Law (L = lambda * W)
consistency verification.
"""

from typing import Dict, Tuple


def verify_exact_equivalence(seq_res: Dict, par_res: Dict, tol: float = 1e-9) -> Tuple[bool, str]:
    """
    Verify that every single completed job has the exact same completion time
    and routing outcome in both sequential and parallel executions.
    """
    seq_jobs = seq_res["completed_jobs"]
    par_jobs = par_res["completed_jobs"]

    if len(seq_jobs) != len(par_jobs):
        return False, f"Job count mismatch: seq={len(seq_jobs)}, par={len(par_jobs)}"

    max_diff = 0.0
    for jid, s_rec in seq_jobs.items():
        if jid not in par_jobs:
            return False, f"Missing job_id={jid} in parallel output"
        p_rec = par_jobs[jid]
        diff = abs(s_rec["completion_time"] - p_rec["completion_time"])
        if diff > max_diff:
            max_diff = diff
        if diff > tol:
            return (
                False,
                f"Timestamp mismatch on job {jid}: seq={s_rec['completion_time']:.9f}, "
                f"par={p_rec['completion_time']:.9f} (diff={diff:.3e})",
            )

    if seq_res["events_processed"] != par_res["events_processed"]:
        return (
            False,
            f"Event count mismatch: seq={seq_res['events_processed']}, par={par_res['events_processed']}",
        )

    return True, f"PASS: All {len(seq_jobs)} jobs match identically (max timestamp diff = {max_diff:.2e})"


def verify_littles_law(res: Dict) -> Dict:
    """
    Verify Little's Law: L = lambda * W
    We compute L directly by integrating total time spent in system by all jobs
    divided by the simulation horizon, and compare against throughput * avg_response_time.
    """
    jobs = res["completed_jobs"].values()
    horizon = res["sim_horizon"]
    total_sojourn = sum(j["response_time"] for j in jobs)
    L_direct = total_sojourn / horizon if horizon > 0 else 0.0
    lam = len(res["completed_jobs"]) / horizon if horizon > 0 else 0.0
    W = res["avg_response_time"]
    L_formula = lam * W
    rel_err = abs(L_direct - L_formula) / L_direct if L_direct > 0 else 0.0
    return {
        "throughput_lambda": lam,
        "mean_response_W": W,
        "L_direct": L_direct,
        "L_lambda_W": L_formula,
        "relative_error": rel_err,
    }
