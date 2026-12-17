# Parallel and Distributed Modeling and Simulation - Prototype (Intermediary Report 1)

Minimal working prototype of a **3-tier e-business queuing network** synchronized via the **localized Chandy–Misra–Bryant (CMB) Null-Message protocol** using Python `multiprocessing`, validated against a sequential Discrete-Event Simulation (DES) baseline.

## Quick Start (VS Code Terminal)

python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python run_prototype.py
python -m src.plot_results
pytest -v
