"""
test_equivalence.py
Automated unit tests verifying that the CMB parallel prototype produces
exact timestamp-for-timestamp equivalence with the sequential DES baseline
and satisfies Little's Law (L = lambda * W).
"""

import unittest
from src.workload import generate_workload
from src.sequential_sim import run_sequential
from src.cmb_parallel_sim import run_cmb_parallel
from src.validator import verify_exact_equivalence, verify_littles_law


class TestCMBEquivalence(unittest.TestCase):
    def test_deterministic_equivalence_standard(self):
        jobs = generate_workload(num_jobs=300, arrival_rate=0.7, min_service=0.20, seed=7)
        seq_res = run_sequential(jobs, link_delay=0.10)
        par_res = run_cmb_parallel(jobs, min_service=0.20, link_delay=0.10)
        ok, msg = verify_exact_equivalence(seq_res, par_res)
        self.assertTrue(ok, msg)

    def test_deterministic_equivalence_tight_lookahead(self):
        jobs = generate_workload(num_jobs=200, arrival_rate=0.75, min_service=0.05, seed=99)
        seq_res = run_sequential(jobs, link_delay=0.02)
        par_res = run_cmb_parallel(jobs, min_service=0.05, link_delay=0.02)
        ok, msg = verify_exact_equivalence(seq_res, par_res)
        self.assertTrue(ok, msg)
        little = verify_littles_law(par_res)
        self.assertLess(little["relative_error"], 1e-9)


if __name__ == "__main__":
    unittest.main()
