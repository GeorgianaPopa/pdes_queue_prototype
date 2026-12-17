"""
plot_results.py
Generates publication-ready figures from the prototype CSV benchmark logs
and draws the 3-LP CMB architecture diagram.
"""

import csv
import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.patches as patches


def draw_architecture_diagram(out_path: str) -> None:
    fig, ax = plt.subplots(figsize=(11.8, 4.8), dpi=220)
    ax.set_xlim(0, 11.8)
    ax.set_ylim(0, 4.8)
    ax.axis("off")

    navy = "#1B365D"
    slate = "#335C67"
    teal = "#2A6F97"
    amber = "#B5651D"
    light_bg = "#F4F7FA"
    cycle_bg = "#FFF7EE"

    # Dashed box around Feedback Cycle (LP2 <-> LP3)
    cycle_box = patches.FancyBboxPatch(
        (4.15, 0.72), 7.35, 3.40,
        boxstyle="round,pad=0.10,rounding_size=0.18",
        linewidth=1.5, edgecolor=amber, facecolor=cycle_bg, linestyle="--"
    )
    ax.add_patch(cycle_box)
    ax.text(
        7.82, 3.92,
        "Feedback Cycle (Requires CMB Null Messages to Prevent Deadlock)",
        ha="center", va="center", fontsize=9.6, fontweight="bold", color=amber
    )

    def draw_node(x, y, w, h, title, subtitle, color, fill="#FFFFFF"):
        box = patches.FancyBboxPatch(
            (x, y), w, h,
            boxstyle="round,pad=0.06,rounding_size=0.14",
            linewidth=1.8, edgecolor=color, facecolor=fill
        )
        ax.add_patch(box)
        hdr = patches.FancyBboxPatch(
            (x, y + h - 0.46), w, 0.46,
            boxstyle="round,pad=0.03,rounding_size=0.10",
            linewidth=0, facecolor=color
        )
        ax.add_patch(hdr)
        ax.text(x + w / 2, y + h - 0.23, title, ha="center", va="center",
                fontsize=9.6, fontweight="bold", color="white")
        ax.text(x + w / 2, y + (h - 0.46) / 2, subtitle, ha="center", va="center",
                fontsize=8.3, color="#222222", linespacing=1.38)

    # LP1 (0.30..2.75), gap = 1.65, LP2 (4.40..7.05), gap = 1.80, LP3 (8.85..11.25)
    draw_node(0.30, 1.50, 2.45, 1.95,
              "LP1: Web Front-End",
              "OS Process 1 (FCFS)\nInput: Synthetic Workload\nLVT1, Server Free Clock\nLookahead L1 = s_min + d",
              navy, light_bg)

    draw_node(4.40, 1.50, 2.65, 1.95,
              "LP2: Application Server",
              "OS Process 2 (FCFS)\nInputs: Ch(Web), Ch(DB)\nSafe Time = min(C_web, C_db)\nLookahead L2 = s_min + d",
              teal, "#FFFFFF")

    draw_node(8.85, 1.50, 2.40, 1.95,
              "LP3: Database Engine",
              "OS Process 3 (FCFS)\nInput: Ch(App)\nQuery Execution + Return\nLookahead L3 = s_min + d",
              slate, "#FFFFFF")

    # Arrow LP1 -> LP2
    ax.annotate(
        "", xy=(4.32, 2.45), xytext=(2.83, 2.45),
        arrowprops=dict(arrowstyle="-|>", lw=2.0, color=navy, mutation_scale=15)
    )
    ax.text(3.57, 2.82, "FIFO Queue\nEVENT + DONE", ha="center", va="center",
            fontsize=8.2, color=navy, fontweight="bold")

    # Arrow LP2 -> LP3 (upper)
    ax.annotate(
        "", xy=(8.77, 2.75), xytext=(7.13, 2.75),
        arrowprops=dict(arrowstyle="-|>", lw=2.0, color=teal, mutation_scale=15)
    )
    ax.text(7.95, 3.12, "DB Query\n(EVENT / NULL)", ha="center", va="center",
            fontsize=8.2, color=teal, fontweight="bold")

    # Arrow LP3 -> LP2 (lower)
    ax.annotate(
        "", xy=(7.13, 2.02), xytext=(8.77, 2.02),
        arrowprops=dict(arrowstyle="-|>", lw=2.0, color=amber, mutation_scale=15)
    )
    ax.text(7.95, 1.62, "DB Result\n(EVENT / NULL)", ha="center", va="center",
            fontsize=8.2, color=amber, fontweight="bold")

    # Completed Jobs Output from LP2
    ax.annotate(
        "", xy=(5.72, 0.34), xytext=(5.72, 1.42),
        arrowprops=dict(arrowstyle="-|>", lw=1.9, color="#2D6A4F", mutation_scale=14)
    )
    ax.text(5.72, 0.16, "Completed Jobs  ->  Validator & Metrics Sink (Exact Equivalence & Little's Law Check)",
            ha="center", va="center", fontsize=8.8, fontweight="bold", color="#2D6A4F")

    ax.set_title(
        "Minimal Prototype Architecture: 3-Tier E-Business Queuing Network Mapped to CMB Logical Processes",
        fontsize=11.2, fontweight="bold", color=navy, pad=8
    )
    plt.tight_layout()
    plt.savefig(out_path, dpi=220, bbox_inches="tight")
    plt.close()


def plot_benchmarks(lookahead_csv: str, gran_csv: str, out_path: str) -> None:
    la_L, la_ratio, la_wall = [], [], []
    with open(lookahead_csv, "r") as f:
        for r in csv.DictReader(f):
            la_L.append(float(r["lookahead"]))
            la_ratio.append(float(r["null_to_real_ratio"]))
            la_wall.append(float(r["par_wall_sec"]))

    gr_wl, gr_sp = [], []
    with open(gran_csv, "r") as f:
        for r in csv.DictReader(f):
            gr_wl.append(int(r["work_loops"]))
            gr_sp.append(float(r["speedup"]))

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.4, 4.4), dpi=220)

    color_ratio = "#1B365D"
    color_time = "#B5651D"
    l1 = ax1.plot(la_L, la_ratio, marker="o", linewidth=2.2, color=color_ratio, label="Null / Real Msg Ratio")
    ax1.set_xlabel("Guaranteed Lookahead L = s_min + link_delay (sim-time)", fontsize=9.2)
    ax1.set_ylabel("Null-to-Real Message Ratio", fontsize=9.2, color=color_ratio)
    ax1.tick_params(axis="y", labelcolor=color_ratio)
    ax1.grid(True, linestyle=":", alpha=0.6)
    ax1.set_title("(a) Lookahead Impact on CMB Control Traffic", fontsize=10.2, fontweight="bold", color="#1B365D")

    ax1b = ax1.twinx()
    l2 = ax1b.plot(la_L, la_wall, marker="s", linestyle="--", linewidth=2.0, color=color_time, label="CMB Wall Time (s)")
    ax1b.set_ylabel("Parallel Wall-Clock Time (s)", fontsize=9.2, color=color_time)
    ax1b.tick_params(axis="y", labelcolor=color_time)

    lines = l1 + l2
    labels = [l.get_label() for l in lines]
    ax1.legend(lines, labels, loc="upper right", fontsize=8.3, frameon=True)

    ax2.plot(gr_wl, gr_sp, marker="D", linewidth=2.3, color="#2A6F97", label="Measured Speedup (3 LPs)")
    ax2.axhline(1.0, color="#C1121F", linestyle="--", linewidth=1.4, label="Break-Even Threshold (1.0x)")
    for x, y in zip(gr_wl, gr_sp):
        ax2.annotate(f"{y:.2f}x", (x, y), textcoords="offset points", xytext=(0, 8),
                     ha="center", fontsize=8.4, fontweight="bold", color="#1B365D")
    ax2.set_xlabel("Synthetic Per-Event CPU Work (loop iterations)", fontsize=9.2)
    ax2.set_ylabel("Speedup (T_seq / T_cmb)", fontsize=9.2)
    ax2.set_ylim(0, max(gr_sp) * 1.25 + 0.15)
    ax2.grid(True, linestyle=":", alpha=0.6)
    ax2.set_title("(b) Event Granularity vs. Parallel Speedup", fontsize=10.2, fontweight="bold", color="#1B365D")
    ax2.legend(loc="lower right", fontsize=8.3, frameon=True)

    plt.tight_layout()
    plt.savefig(out_path, dpi=220, bbox_inches="tight")
    plt.close()


if __name__ == "__main__":
    os.makedirs("results", exist_ok=True)
    draw_architecture_diagram("results/fig1_architecture.png")
    if os.path.exists("results/lookahead_experiment.csv") and os.path.exists("results/granularity_experiment.csv"):
        plot_benchmarks(
            "results/lookahead_experiment.csv",
            "results/granularity_experiment.csv",
            "results/fig2_prototype_benchmarks.png",
        )
    print("Figures saved cleanly to ./results/")
