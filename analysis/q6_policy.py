"""Q6 — Phí tắc nghẽn vùng CBD (từ 05/01/2025): so sánh trước/sau và theo năm, kiểu difference-in-differences."""
import matplotlib.pyplot as plt
import pandas as pd

from common import Context, choropleth, zone_lookup


def read_cbd(ctx: Context) -> list[int]:
    p = ctx.results / "cbd_zones.txt"
    if not p.exists():
        return []
    lines = p.read_text(encoding="utf-8").splitlines()
    return [int(x) for x in lines if x.strip().isdigit()]  # bỏ dòng chú thích bắt đầu bằng #


def run(ctx: Context) -> None:
    if not ctx.has("q6b_period_stats"):
        return
    zl = zone_lookup()
    cbd = read_cbd(ctx)
    ctx.note("Q6", f"Suy ra {len(cbd)} khu vực CBD từ dữ liệu phí 2025: "
                   + ", ".join(zl.set_index("zone").zone_name.get(z, str(z)) for z in cbd[:8])
                   + (" ..." if len(cbd) > 8 else ""))

    p = ctx.load("q6b_period_stats")
    p["speed"] = p.miles / (p.minutes / 60)
    p["avg_total"] = p.total / p.trips
    p["avg_fee"] = p.cbd_fee / p.trips

    # --- Chuỗi theo tháng ---
    mon = p[p.type == "MONTH"].rename(columns={"a": "month", "b": "group"})
    piv = mon.pivot(index="month", columns="group", values=["trips", "speed", "avg_total", "avg_fee"]).sort_index()
    fig, axes = plt.subplots(1, 3, figsize=(16, 4.2))
    share = piv["trips"]["CBD"] / piv["trips"].sum(axis=1) * 100
    axes[0].plot(share.index, share.values, marker="o", ms=3)
    axes[0].set_title("Tỷ trọng chuyến liên quan CBD (%)")
    for g, c in [("CBD", "#C44E52"), ("NON_CBD", "#4C72B0")]:
        axes[1].plot(piv.index, piv["speed"][g], marker="o", ms=3, color=c, label=g)
        axes[2].plot(piv.index, piv["avg_total"][g], marker="o", ms=3, color=c, label=g)
    axes[1].set_title("Tốc độ trung bình (mph)")
    axes[2].set_title("Tổng tiền khách trả trung bình (USD)")
    for ax in axes:
        ax.tick_params(axis="x", rotation=90, labelsize=7)
        if "2025-01" in list(piv.index):
            ax.axvline("2025-01", color="gray", ls="--", lw=0.8)
    axes[1].legend()
    fig.suptitle("Chuyến đi liên quan vùng CBD và ngoài CBD theo tháng (vạch đứng: bắt đầu thu phí 01/2025)",
                 fontweight="bold")
    fig.tight_layout()
    ctx.save(fig, "q6_monthly_cbd")

    # --- Difference-in-differences giữa các nửa đầu năm ---
    grp = p[p.type == "GROUP"].rename(columns={"a": "period", "b": "group"}).set_index(["period", "group"])
    rows = []
    for base, cmp in [("2024H1", "2025H1"), ("2025H1", "2026H1")]:
        if (base, "CBD") not in grp.index or (cmp, "CBD") not in grp.index:
            continue
        b_c, c_c = grp.loc[(base, "CBD")], grp.loc[(cmp, "CBD")]
        b_n, c_n = grp.loc[(base, "NON_CBD")], grp.loc[(cmp, "NON_CBD")]
        trips_cbd = (c_c.trips / b_c.trips - 1) * 100
        trips_non = (c_n.trips / b_n.trips - 1) * 100
        speed_cbd = c_c.speed - b_c.speed
        speed_non = c_n.speed - b_n.speed
        rows.append({"so_sanh": f"{base} → {cmp}",
                     "chuyen_CBD_%": round(trips_cbd, 2), "chuyen_ngoai_CBD_%": round(trips_non, 2),
                     "DiD_chuyen_diem_%": round(trips_cbd - trips_non, 2),
                     "toc_do_CBD_mph": round(speed_cbd, 2), "toc_do_ngoai_CBD_mph": round(speed_non, 2),
                     "DiD_toc_do_mph": round(speed_cbd - speed_non, 2),
                     "tien_TB_CBD_USD": round(c_c.avg_total - b_c.avg_total, 2),
                     "tien_TB_ngoai_CBD_USD": round(c_n.avg_total - b_n.avg_total, 2)})
        ctx.note("Q6", f"{base} → {cmp}: chuyến CBD {trips_cbd:+.1f}%, ngoài CBD {trips_non:+.1f}% "
                       f"(DiD {trips_cbd - trips_non:+.1f} điểm %); tốc độ CBD {speed_cbd:+.2f} mph, "
                       f"ngoài CBD {speed_non:+.2f} mph (DiD {speed_cbd - speed_non:+.2f} mph)")
    if rows:
        pd.DataFrame(rows).to_csv(ctx.results / "q6_did.csv", index=False, encoding="utf-8-sig")

    # --- Bản đồ thay đổi số chuyến theo zone ---
    maps = [(n, t) for n, t in [("q6c_change_2024H1_2025H1", "H1-2024 → H1-2025 (trước/sau thu phí)"),
                                ("q6c_change_2025H1_2026H1", "H1-2025 → H1-2026")] if ctx.has(n)]
    if maps:
        fig, axes = plt.subplots(1, len(maps), figsize=(7 * len(maps), 7), squeeze=False)
        min_trips = 500 if ctx.mode == "full" else 10
        for ax, (name, title) in zip(axes[0], maps):
            c = ctx.load(name)
            c = c[(c.base_trips >= min_trips)].copy()
            c["trip_change_pct"] = pd.to_numeric(c.trip_change_pct, errors="coerce").clip(-60, 60)
            choropleth(ax, c, "trip_change_pct", f"Thay đổi số chuyến đón khách\n{title}", cmap="RdBu",
                       center_zero=True, legend_label="% thay đổi")
            in_cbd = c[c.is_cbd == 1]
            if len(in_cbd):
                w = (in_cbd.cmp_trips.sum() / in_cbd.base_trips.sum() - 1) * 100
                o = c[c.is_cbd == 0]
                wo = (o.cmp_trips.sum() / o.base_trips.sum() - 1) * 100
                ctx.note("Q6", f"{title}: số chuyến đón trong CBD {w:+.1f}%, ngoài CBD {wo:+.1f}%")
        ctx.save(fig, "q6_zone_change_map")
