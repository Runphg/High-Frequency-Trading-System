"""results/thread_scaling.csv를 읽어 스레드 수별 계산 시간 그래프를 만든다."""

import csv
from pathlib import Path

import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parent.parent
CSV_PATH = ROOT / "results" / "thread_scaling.csv"
PNG_PATH = ROOT / "results" / "thread_scaling.png"

NAVY = "#2c5e82"
INK = "#1f2933"
MUTED = "#6b7785"

rows = []
with open(CSV_PATH, newline="") as f:
    for r in csv.DictReader(f):
        rows.append((int(r["threads"]), float(r["avg_compute_ms"]), float(r["avg_db_ms"])))
rows.sort()

threads = [r[0] for r in rows]
compute = [r[1] for r in rows]
base = compute[0]

print(f"{'threads':>8} {'compute_ms':>12} {'speedup':>8} {'db_ms':>8}")
for t, c, d in rows:
    print(f"{t:>8} {c:>12.1f} {base / c:>7.2f}x {d:>8.1f}")

fig, ax = plt.subplots(figsize=(8, 4.5), dpi=200)
ax.plot(threads, compute, color=NAVY, linewidth=2, marker="o", markersize=8,
        markeredgecolor="white", markeredgewidth=2)

# 처음과 마지막 값만 표시한다. 전체 값은 README 표에 있다.
for i in (0, len(threads) - 1):
    ax.annotate(f"{compute[i]:,.0f} ms", (threads[i], compute[i]),
                textcoords="offset points", xytext=(0, 10), ha="center",
                fontsize=10, color=INK)

ax.set_title("VaR compute time per batch (5,000 ticks x 100,000 scenarios)",
             fontsize=12, color=INK, loc="left")
ax.set_xlabel("Threads", color=MUTED)
ax.set_ylabel("Average time per batch (ms)", color=MUTED)
ax.set_xticks(threads)
ax.set_ylim(0, max(compute) * 1.15)
ax.yaxis.set_major_formatter(lambda v, _: f"{v:,.0f}")
ax.grid(axis="y", color="#e3e8ee", linewidth=0.8)
for side in ("top", "right"):
    ax.spines[side].set_visible(False)
for side in ("left", "bottom"):
    ax.spines[side].set_color("#cfd9e2")
ax.tick_params(colors=MUTED)

fig.tight_layout()
fig.savefig(PNG_PATH)
print(f"저장: {PNG_PATH}")
