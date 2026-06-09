import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.ticker as ticker
import numpy as np

# ── Carga y procesamiento ────────────────────────────────────────────────────

df = pd.read_csv("estrella-scalars.csv")

itvars = (
    df[df["type"] == "itervar"][["run", "attrvalue"]]
    .rename(columns={"attrvalue": "gen_interval"})
    .copy()
)
itvars["gen_interval"] = itvars["gen_interval"].astype(float)

scalars = df[df["type"] == "scalar"][["run", "module", "name", "value"]].copy()
scalars = scalars.merge(itvars, on="run")

pivot = (
    scalars.groupby(["gen_interval", "name"])["value"]
    .mean()
    .unstack("name")
    .sort_index()
)

x     = pivot.index.values
delay = pivot["Average delay"].values
drops = pivot["Dropped Packets"].values
hops  = pivot["Promedio de saltos"].values

# Link utilization: tres series
util_all = scalars[scalars["name"] == "Link Utilization"]
util_avg_all = util_all.groupby("gen_interval")["value"].mean().sort_index().values
util_avg_act = util_all[util_all["value"] > 0].groupby("gen_interval")["value"].mean().sort_index().values
util_max     = util_all.groupby("gen_interval")["value"].max().sort_index().values

# ── Estilo ───────────────────────────────────────────────────────────────────

COLORS = {
    "delay":    "#3266ad",
    "util_all": "#b4b2a9",
    "util_act": "#0f6e56",
    "util_max": "#185fa5",
    "drops":    "#e24b4a",
    "hops":     "#854f0b",
}
LW, MS = 2, 6

fig, axes = plt.subplots(2, 2, figsize=(12, 8))
fig.suptitle(
    "Métricas de red estrella — con rerouting nodo a nodo\n"
    "promedio por intervalo de generación",
    fontsize=13, fontweight="bold", y=0.99,
)

# ── 1. Delay ─────────────────────────────────────────────────────────────────

ax = axes[0, 0]
ax.plot(x, delay, color=COLORS["delay"], lw=LW, marker="o", ms=MS)
ax.fill_between(x, delay, alpha=0.12, color=COLORS["delay"])
ax.set_title("Delay promedio", fontweight="bold")
ax.set_xlabel("Intervalo de generación (s)")
ax.set_ylabel("Segundos")
ax.set_xticks(x)
ax.grid(True, linestyle="--", lw=0.5, alpha=0.6)
ax.yaxis.set_minor_locator(ticker.AutoMinorLocator())

# ── 2. Link utilization — tres series ────────────────────────────────────────

ax = axes[0, 1]

ax.fill_between(x, util_avg_all, util_avg_act,
                alpha=0.15, color=COLORS["util_act"],
                label="_nolegend_")

ax.plot(x, util_max,     color=COLORS["util_max"], lw=LW, marker="D",
        ms=MS, linestyle="-",  label="Máximo")
ax.plot(x, util_avg_act, color=COLORS["util_act"], lw=LW, marker="^",
        ms=MS, linestyle="--", label="Promedio (links activos)")
ax.plot(x, util_avg_all, color=COLORS["util_all"], lw=LW, marker="o",
        ms=MS, linestyle=":",  label="Promedio (todos los links)")

ax.set_title("Link utilization", fontweight="bold")
ax.set_xlabel("Intervalo de generación (s)")
ax.set_ylabel("Proporción")
ax.set_xticks(x)
ax.set_ylim(0, 1.05)
ax.yaxis.set_major_formatter(ticker.PercentFormatter(xmax=1, decimals=0))
ax.legend(fontsize=8.5, loc="upper right")
ax.grid(True, linestyle="--", lw=0.5, alpha=0.6)

# Anotación en i=0.5
ax.annotate(
    f"{util_max[0]:.1%}",
    xy=(x[0], util_max[0]), xytext=(x[0] + 0.3, util_max[0] - 0.08),
    fontsize=8, color=COLORS["util_max"],
    arrowprops=dict(arrowstyle="-", color=COLORS["util_max"], lw=0.8),
)

# ── 3. Drops ──────────────────────────────────────────────────────────────────

ax = axes[1, 0]
bar_colors = [COLORS["drops"] if v > 0 else "#b4b2a9" for v in drops]
ax.bar(x, drops, color=bar_colors, width=0.4, edgecolor="white", lw=0.8)
ax.text(
    0.5, 0.55,
    "Sin drops en ningún intervalo\n(rerouting nodo a nodo activo)",
    transform=ax.transAxes,
    ha="center", va="center",
    fontsize=10, color="#5f5e5a",
    bbox=dict(boxstyle="round,pad=0.4", fc="#f1efe8", ec="#b4b2a9", lw=0.8),
)
ax.set_title("Paquetes descartados promedio", fontweight="bold")
ax.set_xlabel("Intervalo de generación (s)")
ax.set_ylabel("Paquetes")
ax.set_xticks(x)
ax.set_ylim(0, 0.045)
ax.grid(True, axis="y", linestyle="--", lw=0.5, alpha=0.6)

# ── 4. Saltos ─────────────────────────────────────────────────────────────────

ax = axes[1, 1]
BASE_HOPS = 13.4
ax.axhline(BASE_HOPS, color=COLORS["hops"], lw=1.0,
           linestyle=":", alpha=0.5, label=f"Base sin congestión ({BASE_HOPS})")
ax.plot(x, hops, color=COLORS["hops"], lw=LW, marker="s", ms=MS,
        linestyle="--", label="Saltos promedio")
ax.fill_between(x, hops, BASE_HOPS,
                where=(hops > BASE_HOPS),
                alpha=0.18, color=COLORS["hops"],
                label="Overhead de rerouting")

for xi, hi in zip(x, hops):
    if abs(hi - BASE_HOPS) > 0.01:
        ax.annotate(
            f"{hi:.2f}",
            xy=(xi, hi), xytext=(xi + 0.15, hi + 0.12),
            fontsize=8.5, color=COLORS["hops"],
            arrowprops=dict(arrowstyle="-", color=COLORS["hops"], lw=0.8),
        )

ax.set_title("Saltos promedio", fontweight="bold")
ax.set_xlabel("Intervalo de generación (s)")
ax.set_ylabel("Saltos")
ax.set_xticks(x)
ax.set_ylim(12.5, 15.0)
ax.legend(fontsize=8.5, loc="upper right")
ax.grid(True, linestyle="--", lw=0.5, alpha=0.6)

# ── Layout ────────────────────────────────────────────────────────────────────

plt.tight_layout(rect=[0, 0, 1, 0.96])
plt.savefig("estrella_metrics_v3.png", dpi=150, bbox_inches="tight")
plt.show()
print("Guardado como estrella_metrics_v3.png")