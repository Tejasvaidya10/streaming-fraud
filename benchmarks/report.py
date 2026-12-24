"""Turn the load test files into the results table and the replica chart.

    uv run python -m benchmarks.report

Prints a Markdown table of medians, and writes benchmarks/scaling.png.
"""

import json
from pathlib import Path
from statistics import median

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = Path(__file__).parent
TARGET_MS = 50
INK, SOFT, GRID, AXIS, LINE = "#191919", "#666666", "#e7e7e7", "#c2c2c2", "#257de0"


def ms(value: float) -> str:
    return f"{value:,.1f} ms" if value < 100 else f"{value:,.0f} ms"


def table(runs: list[dict]) -> str:
    lines = ["| Rate per second | Replicas | p50 | p95 | p95 range | p99 | p95, last 20 s | Max lag |", "|---|---|---|---|---|---|---|---|"]
    for rate in sorted({r["rate"] for r in runs}):
        for mode in ("fixed", "autoscaled"):
            group = [r for r in runs if r["rate"] == rate and r["mode"] == mode]
            if not group:
                continue
            top = sorted({r["max_ready"] for r in group})
            peak = str(top[0]) if len(top) == 1 else f"{top[0]} to {top[-1]}"
            name = f"{peak}, fixed" if mode == "fixed" else f"Autoscaled from 1, peak {peak}"
            p50, p95, p99 = (median(r["latency_ms"][i] for r in group) for i in range(3))
            spread = " to ".join(ms(f(r["latency_ms"][1] for r in group)) for f in (min, max))
            last = median(r["last_p95_ms"] for r in group)
            lag = median(r["max_waiting"] for r in group)
            lines.append(f"| {rate:,} | {name} | {ms(p50)} | {ms(p95)} | {spread} | {ms(p99)} | {ms(last)} | {lag:,.0f} |")
    return "\n".join(lines)


def chart(trace: dict, path: Path) -> None:
    plt.rcParams.update({"font.family": "sans-serif", "font.size": 10, "text.color": INK,
                         "axes.edgecolor": AXIS, "xtick.color": SOFT, "ytick.color": SOFT})
    fig, (rate, pods, late) = plt.subplots(3, 1, figsize=(9, 7), sharex=True, layout="constrained",
                                           height_ratios=[1, 1.5, 1.5])
    zero = trace["stages"][0]["start"]
    style = {"color": LINE, "linewidth": 2, "solid_joinstyle": "round", "solid_capstyle": "round"}

    xs, ys = [], []
    for stage in trace["stages"]:
        # Nothing is sent in the few seconds between stages.
        xs += [stage["start"] - zero] * 2 + [stage["end"] - zero] * 2
        ys += [0, stage["rate"], stage["rate"], 0]
    rate.plot(xs, ys, **style)
    rate.set_ylim(0, 6000)
    rate.set_yticks([0, 2500, 5000], ["0", "2,500", "5,000"])
    rate.set_title("Transactions sent per second", loc="left", fontsize=11)

    samples = [(t - zero, ready) for t, _, ready in trace["replicas"]]
    pods.step(*zip(*samples, strict=True), where="post", **style)
    pods.set_ylim(0, 9)
    pods.set_yticks([0, 2, 4, 6, 8])
    pods.set_title("Scorers ready", loc="left", fontsize=11)

    late.plot([t - zero for t, _ in trace["p95_ms"]], [v for _, v in trace["p95_ms"]], **style)
    late.axhline(TARGET_MS, color=SOFT, linewidth=1.5, linestyle=(0, (4, 2.7)), zorder=1)
    late.set_yscale("log")
    late.set_ylim(1, 100_000)
    late.set_yticks([1, 10, 100, 1000, 10_000, 100_000], ["1 ms", "10 ms", "100 ms", "1 s", "10 s", "100 s"])
    late.minorticks_off()
    late.set_title("p95 latency in each 5 seconds (log scale)", loc="left", fontsize=11)
    late.set_xlabel("Seconds since the start", color=SOFT)
    end = samples[-1][0]
    late.text(end / 2, TARGET_MS * 1.25, f"Target {TARGET_MS} ms", color=SOFT, ha="center", va="bottom")

    for ax in (rate, pods, late):
        ax.set_xlim(0, end)
        ax.grid(axis="y", color=GRID, linewidth=0.8)
        ax.set_axisbelow(True)
        ax.spines[["top", "right", "left"]].set_visible(False)
        ax.tick_params(length=0)
    fig.savefig(path, dpi=160, facecolor="white")


if __name__ == "__main__":
    print(table(json.loads((HERE / "load_runs.json").read_text())))
    chart(json.loads((HERE / "trace.json").read_text()), HERE / "scaling.png")
