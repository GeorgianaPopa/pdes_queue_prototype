"""
run_prototype.py
Entry point for the Intermediary Report (1) system prototype.
Runs:
  1. Strict correctness check (Sequential DES vs. Parallel CMB Null-Message)
  2. Little's Law (L = lambda * W) check
  3. Lookahead sensitivity experiment (measuring null-message overhead)
  4. Event-granularity experiment (communication vs. computation trade-off)
Saves CSV results and summary plots into `results/`.
"""

import csv
import os
import sys
from src.workload import generate_workload
from src.sequential_sim import run_sequential
from src.cmb_parallel_sim import run_cmb_parallel
from src.validator import verify_exact_equivalence, verify_littles_law


def main() -> None:
    os.makedirs("results", exist_ok=True)
    print("=" * 72)
    print("  PDES PROTOTYPE: 3-Tier E-Business Queuing Network (Sequential vs CMB)")
    print("=" * 72)

    # 1. Baseline Validation Run (N = 2000 jobs)
    num_jobs = 2000
    min_service = 0.25
    link_delay = 0.15
    jobs = generate_workload(num_jobs=num_jobs, arrival_rate=0.65, min_service=min_service, seed=42)

    seq_res = run_sequential(jobs, link_delay=link_delay, work_loops=0)
    par_res = run_cmb_parallel(jobs, min_service=min_service, link_delay=link_delay, work_loops=0)

    ok, msg = verify_exact_equivalence(seq_res, par_res)
    little = verify_littles_law(par_res)

    print(f"\n[1] Correctness Verification (N={num_jobs} jobs, Lookahead L={min_service + link_delay:.2f}):")
    print(f"    {msg}")
    print(f"    Events processed   : {par_res['events_processed']}")
    print(f"    Real messages sent : {par_res['real_messages']}")
    print(f"    Null messages sent : {par_res['null_messages']} (ratio = {par_res['null_to_real_ratio']:.2f})")
    print(f"    Mean response W    : {par_res['avg_response_time']:.4f} sim-time units")
    print(f"    Utilizations       : Web={par_res['util_web']*100:.1f}%, App={par_res['util_app']*100:.1f}%, DB={par_res['util_db']*100:.1f}%")
    print(f"    Little's Law check : L_direct={little['L_direct']:.4f}, lambda*W={little['L_lambda_W']:.4f} (rel err={little['relative_error']:.2e})")

    if not ok:
        print("CRITICAL ERROR: Validation failed!")
        sys.exit(1)

    # 2. Lookahead Sensitivity Experiment (fixing workload, varying link_delay -> lookahead)
    print("\n[2] Lookahead Sensitivity Study (N=1500 jobs, varying link_delay):")
    lookahead_rows = []
    for ld in [0.02, 0.05, 0.15, 0.35, 0.75, 1.50]:
        ms = 0.05
        test_jobs = generate_workload(num_jobs=1500, arrival_rate=0.60, min_service=ms, seed=101)
        s_r = run_sequential(test_jobs, link_delay=ld, work_loops=0)
        p_r = run_cmb_parallel(test_jobs, min_service=ms, link_delay=ld, work_loops=0)
        v_ok, _ = verify_exact_equivalence(s_r, p_r)
        assert v_ok, f"Mismatch at link_delay={ld}"
        L_val = ms + ld
        row = {
            "lookahead": round(L_val, 3),
            "link_delay": ld,
            "real_messages": p_r["real_messages"],
            "null_messages": p_r["null_messages"],
            "null_to_real_ratio": round(p_r["null_to_real_ratio"], 3),
            "seq_wall_sec": round(s_r["wall_time_sec"], 4),
            "par_wall_sec": round(p_r["wall_time_sec"], 4),
        }
        lookahead_rows.append(row)
        print(
            f"    L={L_val:5.2f} | Real={row['real_messages']:4d} | Null={row['null_messages']:5d} "
            f"| Null/Real={row['null_to_real_ratio']:6.3f} | Seq={row['seq_wall_sec']:.4f}s | CMB={row['par_wall_sec']:.4f}s"
        )

    with open("results/lookahead_experiment.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=lookahead_rows[0].keys())
        writer.writeheader()
        writer.writerows(lookahead_rows)

    # 3. Event Granularity Study (Computation vs. IPC Communication Overhead)
    print("\n[3] Event Granularity Study (N=2000 jobs, varying per-event CPU work):")
    gran_rows = []
    gran_jobs = generate_workload(num_jobs=2000, arrival_rate=0.65, min_service=0.25, seed=42)
    for wl in [0, 1000, 5000, 10000, 20000]:
        s_r = run_sequential(gran_jobs, link_delay=0.25, work_loops=wl)
        p_r = run_cmb_parallel(gran_jobs, min_service=0.25, link_delay=0.25, work_loops=wl)
        v_ok, _ = verify_exact_equivalence(s_r, p_r)
        assert v_ok, f"Mismatch at work_loops={wl}"
        speedup = s_r["wall_time_sec"] / p_r["wall_time_sec"] if p_r["wall_time_sec"] > 0 else 0.0
        row = {
            "work_loops": wl,
            "seq_wall_sec": round(s_r["wall_time_sec"], 4),
            "par_wall_sec": round(p_r["wall_time_sec"], 4),
            "speedup": round(speedup, 3),
            "efficiency_3lp": round(speedup / 3.0, 3),
        }
        gran_rows.append(row)
        print(
            f"    work_loops={wl:5d} | Seq={row['seq_wall_sec']:.4f}s | CMB={row['par_wall_sec']:.4f}s "
            f"| Speedup={row['speedup']:.3f}x | Eff(3 LPs)={row['efficiency_3lp']*100:.1f}%"
        )

    with open("results/granularity_experiment.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=gran_rows[0].keys())
        writer.writeheader()
        writer.writerows(gran_rows)

    print("\nAll experiments passed and CSV logs saved to ./results/")


if __name__ == "__main__":
    main()
