"""Biểu đồ bổ sung cho báo cáo bản 2: thời gian chạy từng bước, chất lượng dữ liệu theo hãng, kiểm tra Flex Fare (Q6)."""
import matplotlib.pyplot as plt
import pandas as pd

from common import Context
from q0_quality import RULE_VI

STEP_GROUP = {   # nhóm của từng bước trong 06_run_jobs: đọc dữ liệu thô / đọc dữ liệu sạch / chỉ đọc đầu ra nhỏ
    "etl": "Đọc dữ liệu thô (24 tháng)",
    "q6b": "Đọc dữ liệu sạch",
}
SMALL = {"q1b", "q1c", "q2b", "q5b", "q5b2", "q5c", "q6c1", "q6c2"}
COLORS = {"Đọc dữ liệu thô (24 tháng)": "#c0392b", "Đọc dữ liệu sạch": "#2e86c1", "Chỉ đọc đầu ra của job trước": "#95a5a6"}


def timings(ctx: Context) -> None:
    path = ctx.results / "timings.csv"
    if not path.exists():
        return
    t = pd.read_csv(path)
    t["group"] = [STEP_GROUP.get(s, "Chỉ đọc đầu ra của job trước" if s in SMALL else "Đọc dữ liệu sạch")
                  for s in t.step]
    fig, ax = plt.subplots(figsize=(9, 6))
    y = range(len(t))[::-1]
    ax.barh(list(y), t.seconds, color=[COLORS[g] for g in t.group])
    ax.set_yticks(list(y), t.step)
    for yi, s in zip(y, t.seconds):
        ax.text(s + 2, yi, f"{s}", va="center", fontsize=8)
    from matplotlib.patches import Patch
    ax.legend(handles=[Patch(color=c, label=g) for g, c in COLORS.items()], loc="lower right", fontsize=9)
    ax.set_xlabel("Thời gian (giây)")
    ax.set_title(f"Thời gian chạy từng bước của chuỗi job (tổng {t.seconds.sum():,} s)".replace(",", ".") + "")
    ax.margins(x=0.08)
    ctx.save(fig, "x_timings")


def vendor_quality(ctx: Context) -> None:
    if not ctx.has("q0_quality"):
        return
    q = ctx.load("q0_quality")
    v = q.pivot_table(index="vendor", columns="status", values="count", aggfunc="sum", fill_value=0)
    v = v[v.sum(axis=1) >= 10_000]
    pct = v.drop(columns="VALID").div(v.sum(axis=1), axis=0) * 100
    pct = pct[[c for c in RULE_VI if c in pct.columns]].rename(columns=RULE_VI)
    pct.index = [f"Hãng {i}\n({n / 1e6:.2f} tr. bản ghi)" for i, n in zip(v.index, v.sum(axis=1))]
    fig, ax = plt.subplots(figsize=(9, 4.2))
    pct.plot(kind="barh", stacked=True, ax=ax, colormap="tab10", width=0.7)
    for i, total in enumerate(pct.sum(axis=1)):
        ax.text(total + 1, i, f"{total:.2f}%", va="center", fontsize=9)
    ax.invert_yaxis()
    ax.set_xlim(0, 112)
    ax.set_xlabel("% bản ghi của hãng bị loại")
    ax.set_title("Tỷ lệ bản ghi bị loại theo hãng thiết bị và quy tắc")
    ax.legend(ncol=6, fontsize=8, loc="upper center", bbox_to_anchor=(0.5, -0.16), frameon=False)
    ctx.save(fig, "x_q0_vendor")


def flex_check(ctx: Context) -> None:
    path = ctx.results / "q6_flex_check.csv"
    if not path.exists():
        return
    d = pd.read_csv(path)
    p = d.pivot(index="period", columns="grp", values=["n", "n_noflex"])
    rows = []
    for a, b in [("2024H1", "2025H1"), ("2025H1", "2026H1")]:
        for col, label in [("n", "Mọi chuyến"), ("n_noflex", "Bỏ chuyến Flex Fare")]:
            for g, gl in [("CBD", "Liên quan CBD"), ("NON_CBD", "Ngoài CBD")]:
                rows.append({"cmp": f"H1-{a[:4]} → H1-{b[:4]}\n{label}", "grp": gl,
                             "chg": 100 * (p.loc[b, (col, g)] / p.loc[a, (col, g)] - 1)})
    r = pd.DataFrame(rows).pivot(index="cmp", columns="grp", values="chg")
    r = r.loc[[x for x in dict.fromkeys(pd.DataFrame(rows).cmp)]]
    fig, ax = plt.subplots(figsize=(10, 4.5))
    r.plot(kind="bar", ax=ax, color=["#c0392b", "#2e86c1"], width=0.75, rot=0)
    for cont in ax.containers:
        ax.bar_label(cont, fmt="%+.1f%%", fontsize=8, padding=2)
    ax.axhline(0, color="black", linewidth=0.8)
    ax.set_xlabel("")
    ax.set_ylabel("% thay đổi số chuyến")
    ax.set_title("Thay đổi số chuyến khi tính và khi bỏ chuyến Flex Fare")
    ax.margins(y=0.15)
    ax.legend(title="")
    ctx.save(fig, "x_q6_flex")


def run(ctx: Context) -> None:
    timings(ctx)
    vendor_quality(ctx)
    flex_check(ctx)
