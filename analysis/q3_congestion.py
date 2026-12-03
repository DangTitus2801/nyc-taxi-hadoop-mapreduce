"""Q3 — Tắc nghẽn: tốc độ theo giờ/borough, chỉ số tắc nghẽn, độ tin cậy thời gian di chuyển."""
import matplotlib.pyplot as plt
import seaborn as sns

from common import BAND_ORDER, BAND_VI, BOROUGH_ORDER, Context

SHORT_BAND = {"NIGHT": "Đêm\n0–4h", "EARLY": "Sáng sớm\n5–6h", "AM_PEAK": "CĐ sáng\n7–9h",
              "MIDDAY": "Giữa ngày\n10–15h", "PM_PEAK": "CĐ chiều\n16–19h", "EVENING": "Tối\n20–23h"}

FREE_FLOW_HOURS = [3, 4, 5]   # giờ thông thoáng làm mốc


def run(ctx: Context) -> None:
    if not ctx.has("q3a_speed_profile"):
        return
    s = ctx.load("q3a_speed_profile")
    min_n = 2000 if ctx.mode == "full" else 15
    s = s[s.n >= min_n]
    boroughs = [b for b in BOROUGH_ORDER if b in set(s.borough)]

    # --- Tốc độ trung vị theo giờ, ngày thường ---
    wd = s[s.day_type == "WEEKDAY"]
    fig, ax = plt.subplots(figsize=(11, 4.5))
    for b in boroughs:
        sub = wd[wd.borough == b].sort_values("hour")
        ax.plot(sub.hour, sub.p50, marker="o", ms=3, label=b)
        if b == "Manhattan":
            ax.fill_between(sub.hour, sub.p25, sub.p75, alpha=0.15, label="Manhattan p25–p75")
    ax.set_title("Tốc độ trung vị theo giờ đón khách (ngày thường)")
    ax.set_xlabel("Giờ")
    ax.set_ylabel("mph")
    ax.legend(fontsize=8, ncol=3)
    ctx.save(fig, "q3_speed_by_hour")

    # --- Chỉ số tắc nghẽn = tốc độ thông thoáng / tốc độ giờ h ---
    free = s[s.hour.isin(FREE_FLOW_HOURS)].groupby(["day_type", "borough"])["p50"].mean().rename("free")
    s = s.join(free, on=["day_type", "borough"])
    s["congestion"] = s.free / s.p50
    grid = s[s.day_type == "WEEKDAY"].pivot(index="borough", columns="hour", values="congestion")
    grid = grid.reindex([b for b in boroughs if b in grid.index])
    fig, ax = plt.subplots(figsize=(13, 3.6))
    sns.heatmap(grid, cmap="Reds", ax=ax, annot=False, cbar_kws={"label": "lần chậm hơn lúc 3–5h sáng"})
    ax.set_title("Chỉ số tắc nghẽn theo giờ (ngày thường): tốc độ lúc 3–5h / tốc độ giờ đó")
    ax.set_xlabel("Giờ")
    ax.set_ylabel("")
    ctx.save(fig, "q3_congestion_index")

    m = s[(s.day_type == "WEEKDAY") & (s.borough == "Manhattan")].set_index("hour")
    if len(m):
        midday = m.loc[10:15, "p50"].mean()
        ctx.note("Q3", f"Manhattan ngày thường: tốc độ trung vị 10–15h {midday:.1f} mph, lúc 3–5h "
                       f"{m.loc[FREE_FLOW_HOURS, 'p50'].mean():.1f} mph")
        ctx.note("Q3", f"Manhattan tắc nhất lúc {m.congestion.idxmax()}h (chậm gấp {m.congestion.max():.2f} lần lúc thông thoáng)")
    allb = s[(s.day_type == "WEEKDAY") & (s.borough == "ALL")].set_index("hour")
    if len(allb):
        am = allb.loc[7:9, "congestion"].mean()
        pm = allb.loc[16:19, "congestion"].mean()
        ctx.note("Q3", f"Toàn thành phố: chỉ số tắc nghẽn cao điểm sáng {am:.2f}, cao điểm chiều {pm:.2f}")

    # --- Độ tin cậy thời gian di chuyển (p90/p50) ---
    if ctx.has("q3b_travel_time"):
        t = ctx.load("q3b_travel_time")
        t = t[(t.n >= min_n // 2) & (t.p50 > 0)]
        t["ratio"] = t.p90 / t.p50
        sub = t[(t.day_type == "WEEKDAY") & (t.band == "PM_PEAK") & (t.dist == "2-5")]
        grid = sub.pivot(index="pu_borough", columns="do_borough", values="ratio")
        order = [b for b in BOROUGH_ORDER if b in grid.index]
        grid = grid.reindex(index=order, columns=[b for b in BOROUGH_ORDER if b in grid.columns])
        fig, axes = plt.subplots(1, 2, figsize=(14, 4.5))
        sns.heatmap(grid, annot=True, fmt=".2f", cmap="OrRd", ax=axes[0], cbar_kws={"label": "p90 / p50"})
        axes[0].set_title("Độ khó đoán thời gian, chuyến 2–5 dặm,\ncao điểm chiều ngày thường")
        axes[0].set_xlabel("Borough trả khách")
        axes[0].set_ylabel("Borough đón khách")
        mm = t[(t.pu_borough == "Manhattan") & (t.do_borough == "Manhattan") & (t.dist == "2-5")]
        for dt, g in mm.groupby("day_type"):
            g = g.set_index("band").reindex(BAND_ORDER)
            axes[1].plot([SHORT_BAND[b] for b in BAND_ORDER],
                         g.p50, marker="o", label=f"p50 – {dt}")
            axes[1].plot([SHORT_BAND[b] for b in BAND_ORDER],
                         g.p90, marker="x", ls="--", label=f"p90 – {dt}")
        axes[1].set_title("Manhattan → Manhattan, 2–5 dặm: thời gian chuyến (phút)")
        axes[1].legend(fontsize=8)
        axes[1].tick_params(axis="x", labelsize=8)
        ctx.save(fig, "q3_travel_time_reliability")
        if grid.notna().any().any():
            worst = grid.stack().idxmax()
            ctx.note("Q3", f"Cặp borough khó đoán nhất (2–5 dặm, cao điểm chiều): {worst[0]} → {worst[1]}, "
                           f"p90/p50 = {grid.stack().max():.2f}")
