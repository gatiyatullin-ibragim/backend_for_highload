"""Графики SIS 4 из scale/results/*/load.csv.  pip install matplotlib && python3 scale/make_charts.py"""
import csv, os
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt

R = os.path.join(os.path.dirname(__file__), "results")
OUT = os.path.join(os.path.dirname(__file__), "charts")
TEXT, MUTED, GRID = "#191919", "#666666", "#e5e5e5"
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac"]  # fixed categorical order
plt.rcParams.update({"font.size": 9, "axes.edgecolor": MUTED, "axes.labelcolor": TEXT,
                     "xtick.color": MUTED, "ytick.color": MUTED, "axes.spines.top": False,
                     "axes.spines.right": False})

def stages(run):
    rows = []
    for line in open(os.path.join(R, run, "load.csv")):
        if line.startswith("# ") and line[2].isdigit():
            f = line[2:].strip().split(",")
            rows.append((int(f[0]), float(f[8])))
    return rows

def per_second(run):
    out = []
    with open(os.path.join(R, run, "load.csv")) as fh:
        for r in csv.DictReader(l for l in fh if not l.startswith("#") and l.strip()):
            out.append((int(r["t"]), int(r["ok"]), int(r["done"])))
    return out

# 1. Capacity: offered vs successful RPS
runs = [("B_hpa_sticky", "B  HPA, sticky gRPC conns"),
        ("C_hpa_balanced", "C  HPA + client-side LB"),
        ("E_one_statement_keda", "E  + one-statement insert"),
        ("F_pg_4cpu", "F  + PostgreSQL 4 CPU"),
        ("G_pool32_repeat", "G  + PgBouncer pool 32")]
fig, ax = plt.subplots(figsize=(8, 4.6))
ax.plot([0, 16000], [0, 16000], color="#bdbdbd", lw=1, ls=(0, (4, 3)))
ax.text(15200, 15400, "ideal", color=MUTED, ha="right", fontsize=8)
for (run, label), col in zip(runs, SERIES):
    pts = stages(run)
    x, y = [p[0] for p in pts], [p[1] for p in pts]
    ax.plot(x, y, color=col, lw=2, marker="o", ms=5, mec="white", mew=1.5, label=label, zorder=3)
    dy = -450 if run.startswith("B") else 0  # B ends where E passes — keep labels apart
    ax.text(x[-1] + 150, y[-1] + dy, run.split("_")[0], color=TEXT, va="center", fontsize=8)
ax.set_xlabel("offered load, RPS (60 s steps)"); ax.set_ylabel("successful responses, RPS")
ax.set_xlim(0, 17000); ax.set_ylim(0, 16500)
ax.grid(color=GRID, lw=0.6); ax.set_axisbelow(True)
ax.set_title("Capacity: successful RPS vs offered RPS (40 % Send / 60 % GetStatus)", loc="left", color=TEXT)
ax.legend(frameon=False, ncol=2, loc="upper center", bbox_to_anchor=(0.5, -0.14), fontsize=8)
fig.tight_layout(); fig.savefig(os.path.join(OUT, "capacity.png"), dpi=150); plt.close(fig)

# 2. Resilience timeline: success rate per 5 s, before and after the fixes
def faults(run):
    ev = []
    p = os.path.join(R, run, "faults.log")
    if os.path.exists(p):
        for line in open(p):
            t, _, *msg = line.split()
            ev.append((int(t[2:]), " ".join(msg)))
    return ev

fig, ax = plt.subplots(figsize=(9, 4.2))
for (run, label), col in zip([("R_resilience", "R   before fixes"), ("R2_resilience_fixed", "R2  after fixes")], SERIES):
    if not os.path.exists(os.path.join(R, run, "load.csv")):
        continue
    ps = per_second(run); xs, ys = [], []
    for i in range(0, len(ps), 5):
        w = ps[i:i + 5]; d = sum(r[2] for r in w)
        if d: xs.append(w[-1][0]); ys.append(100 * sum(r[1] for r in w) / d)
    ax.plot(xs, ys, color=col, lw=2, label=label)
for t, msg in faults("R_resilience"):
    if msg.startswith("end"):
        continue
    ax.axvline(t, color="#bdbdbd", lw=1, ls=(0, (2, 2)), zorder=0)
    ax.text(t + 3, 3, msg.split(" (")[0].split(":")[0], rotation=90, va="bottom", fontsize=7, color=MUTED)
ax.set_ylim(-2, 105); ax.set_xlabel("seconds since start (3 000 RPS constant)"); ax.set_ylabel("successful, % (5 s windows)")
ax.grid(axis="y", color=GRID, lw=0.6); ax.set_axisbelow(True)
ax.set_title("Fault injection: client-visible success rate", loc="left", color=TEXT)
ax.legend(frameon=False, loc="center left", bbox_to_anchor=(0.01, 0.55), fontsize=8)
fig.tight_layout(); fig.savefig(os.path.join(OUT, "resilience.png"), dpi=150); plt.close(fig)
print("charts written to", OUT)
