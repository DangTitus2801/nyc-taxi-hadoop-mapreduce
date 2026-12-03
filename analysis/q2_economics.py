"""Q2 — Hiệu quả kinh tế theo khu vực và khung giờ; mức tập trung doanh thu."""
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import seaborn as sns

from common import BAND_ORDER, BAND_VI, BOROUGH_ORDER, Context, choropleth, zone_lookup

AIRPORTS = {1: "EWR", 132: "JFK", 138: "LGA"}


def run(ctx: Context) -> None:
    if not ctx.has("q2a_zone_economics"):
        return
    q = ctx.load("q2a_zone_economics").merge(zone_lookup(), on="zone", how="left")
    q["rev_per_trip"] = q.revenue / q.trips
    q["rev_per_min"] = q.revenue / q.minutes
    q["rev_per_mile"] = q.revenue / q.miles
    min_trips = 1000 if ctx.mode == "full" else 20

    allz = q[(q.band == "ALL") & (q.trips >= min_trips)].copy()
    allz.to_csv(ctx.results / "q2_zone_economics.csv", index=False, encoding="utf-8-sig")

    # --- Bản đồ doanh thu mỗi phút ---
    fig, axes = plt.subplots(1, 2, figsize=(14, 7))
    choropleth(axes[0], allz, "rev_per_trip", "Doanh thu trung bình mỗi chuyến (USD)", cmap="Blues",
               legend_label="USD/chuyến")
    choropleth(axes[1], allz, "rev_per_min", "Doanh thu mỗi phút chở khách (USD/phút)", cmap="viridis",
               legend_label="USD/phút")
    ctx.save(fig, "q2_map_revenue")

    # --- Doanh thu/chuyến vs doanh thu/phút ---
    fig, ax = plt.subplots(figsize=(9, 6))
    sizes = allz.trips / allz.trips.max() * 600
    palette = dict(zip(BOROUGH_ORDER, sns.color_palette("tab10", len(BOROUGH_ORDER))))
    for bor in [b for b in BOROUGH_ORDER if b in set(allz.borough)]:
        g = allz[allz.borough == bor]
        ax.scatter(g.rev_per_trip, g.rev_per_min, s=sizes[g.index], alpha=0.5, color=palette[bor], label=bor)
    ax.legend(title="Borough đón", fontsize=8, title_fontsize=8, loc="lower right", markerscale=0.4)
    # Chỉ ghi tên vài khu tiêu biểu: các khu đông nhất ở Manhattan nằm sát nhau nên chỉ ghi một đại diện
    label = pd.concat([allz.nlargest(1, "trips"), allz[allz.zone.isin(AIRPORTS)], allz.nlargest(3, "rev_per_min")])
    for i, (_, r) in enumerate(label.drop_duplicates("zone").iterrows()):
        ax.annotate(AIRPORTS.get(r.zone, r.zone_name)[:34], (r.rev_per_trip, r.rev_per_min), fontsize=8,
                    xytext=(6, 6 if i % 2 else -10), textcoords="offset points",
                    ha="right" if r.rev_per_min == allz.rev_per_min.max() else "left")
    ax.set_xlabel("Doanh thu mỗi chuyến (USD)")
    ax.set_ylabel("Doanh thu mỗi phút chở khách (USD/phút)")
    ax.set_title("Chuyến dài ≠ hiệu quả hơn: doanh thu/chuyến so với doanh thu/phút (kích thước = số chuyến)")
    ctx.save(fig, "q2_trip_vs_minute")

    rank = allz.sort_values("rev_per_min", ascending=False).reset_index(drop=True)
    for z, name in AIRPORTS.items():
        if z in set(rank.zone):
            r = rank[rank.zone == z].iloc[0]
            ctx.note("Q2", f"{name}: {r.rev_per_trip:.2f} USD/chuyến (hạng {int((allz.rev_per_trip > r.rev_per_trip).sum()) + 1}), "
                           f"{r.rev_per_min:.2f} USD/phút (hạng {rank.index[rank.zone == z][0] + 1}/{len(rank)})")
    top = rank.head(5)
    ctx.note("Q2", "Top 5 zone doanh thu/phút: " + "; ".join(f"{n} ({v:.2f})" for n, v in zip(top.zone_name, top.rev_per_min)))

    # --- Borough × khung giờ ---
    bb = q[q.band != "ALL"].groupby(["borough", "band"])[["revenue", "minutes"]].sum().reset_index()
    bb["rev_per_min"] = bb.revenue / bb.minutes
    grid = bb.pivot(index="borough", columns="band", values="rev_per_min")
    grid = grid.reindex(index=[b for b in BOROUGH_ORDER if b in grid.index], columns=BAND_ORDER)
    grid = grid.drop(index=["EWR", "Staten Island"], errors="ignore")   # quá ít chuyến, làm bẹt thang màu
    fig, ax = plt.subplots(figsize=(10, 3.8))
    sns.heatmap(grid.rename(columns=BAND_VI), annot=True, fmt=".2f", cmap="viridis", ax=ax,
                cbar_kws={"label": "USD/phút"})
    ax.set_title("Doanh thu mỗi phút chở khách theo borough đón khách và khung giờ")
    ax.set_xlabel("")
    ax.set_ylabel("")
    ctx.save(fig, "q2_borough_band")
    mh = grid.loc["Manhattan"] if "Manhattan" in grid.index else None
    if mh is not None:
        ctx.note("Q2", f"Manhattan: cao nhất {BAND_VI[mh.idxmax()]} ({mh.max():.2f} USD/phút), "
                       f"thấp nhất {BAND_VI[mh.idxmin()]} ({mh.min():.2f} USD/phút)")

    # --- Lorenz + Gini (từ Q2b) ---
    if ctx.has("q2b_concentration"):
        c = ctx.load("q2b_concentration")
        zones = c[c.type == "ZONE"].copy()
        zones["share"] = zones.c5.astype(float)
        summ = c[c.type == "SUMMARY"].iloc[0]
        n_zones, gini, top10, z80 = int(summ.c1), float(summ.c2), float(summ.c3), int(summ.c4)
        s = np.sort(zones.share.values)
        lorenz = np.insert(np.cumsum(s) / s.sum(), 0, 0)
        x = np.linspace(0, 1, len(lorenz))
        fig, ax = plt.subplots(figsize=(5.5, 5.5))
        ax.plot(x * 100, lorenz * 100, label=f"Đường Lorenz (Gini = {gini:.2f})")
        ax.plot([0, 100], [0, 100], "--", color="gray", label="Phân bố đều")
        ax.fill_between(x * 100, lorenz * 100, x * 100, alpha=0.15)
        ax.set_xlabel("% khu vực (xếp tăng dần theo doanh thu)")
        ax.set_ylabel("% doanh thu tích lũy")
        ax.set_title("Mức tập trung doanh thu giữa các khu vực")
        ax.legend()
        ctx.save(fig, "q2_lorenz")
        ctx.note("Q2", f"Gini = {gini:.3f}; 10% khu vực đứng đầu tạo {top10:.1f}% doanh thu; "
                       f"{z80}/{n_zones} khu vực ({z80 / n_zones:.0%}) tạo 80% doanh thu")
