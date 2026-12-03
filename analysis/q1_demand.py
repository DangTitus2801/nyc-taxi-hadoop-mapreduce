"""Q1 — Nhịp nhu cầu theo thời gian, độ ổn định giữa các tuần và ngày bất thường."""
import holidays
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import seaborn as sns

from common import DOW_VI, Context

ANOMALY_THRESHOLD = 25.0  # |độ lệch so với mức nền| > 25% thì coi là bất thường


def run(ctx: Context) -> None:
    if not ctx.has("q1b_weekly_profile"):
        return
    prof = ctx.load("q1b_weekly_profile")

    # --- Heatmap thứ × giờ, chuẩn hóa theo trung bình chung (100 = mức trung bình) ---
    grid = prof.pivot(index="dow", columns="hour", values="mean").sort_index()
    index = grid / grid.values.mean() * 100
    fig, ax = plt.subplots(figsize=(13, 4))
    sns.heatmap(index, cmap="YlOrRd", ax=ax, cbar_kws={"label": "Chỉ số nhu cầu (100 = trung bình)"},
                yticklabels=[DOW_VI[d] for d in index.index])
    ax.set_title("Nhu cầu taxi theo thứ và giờ (số chuyến trung bình mỗi giờ, chuẩn hóa)")
    ax.set_xlabel("Giờ trong ngày")
    ax.set_ylabel("")
    ctx.save(fig, "q1_heatmap_dow_hour")

    # --- Hồ sơ ngày thường vs cuối tuần, kèm hệ số biến thiên ---
    prof["day_type"] = np.where(prof.dow >= 6, "Cuối tuần", "Ngày thường")
    g = prof.groupby(["day_type", "hour"]).agg(mean=("mean", "mean"), cv=("cv", "mean")).reset_index()
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(13, 4))
    for dt, sub in g.groupby("day_type"):
        a1.plot(sub.hour, sub["mean"], marker="o", ms=3, label=dt)
        a2.plot(sub.hour, sub.cv * 100, marker="o", ms=3, label=dt)
    a1.set_title("Số chuyến trung bình mỗi giờ")
    a1.set_xlabel("Giờ")
    a1.legend()
    a2.set_title("Độ biến động giữa các tuần (CV, %)")
    a2.set_xlabel("Giờ")
    a2.set_ylabel("CV = độ lệch chuẩn / trung bình (%)")
    a2.legend()
    ctx.save(fig, "q1_weekday_vs_weekend")

    wd = g[g.day_type == "Ngày thường"].set_index("hour")
    we = g[g.day_type == "Cuối tuần"].set_index("hour")
    ctx.note("Q1", f"Ngày thường cao điểm lúc {wd['mean'].idxmax()}h, thấp nhất lúc {wd['mean'].idxmin()}h, "
                   f"tỷ lệ đỉnh/đáy {wd['mean'].max() / wd['mean'].min():.1f} lần")
    ctx.note("Q1", f"Cuối tuần cao điểm lúc {we['mean'].idxmax()}h; số chuyến lúc 0–3h cuối tuần gấp "
                   f"{we.loc[0:3, 'mean'].sum() / wd.loc[0:3, 'mean'].sum():.1f} lần ngày thường")
    ctx.note("Q1", f"Giờ ổn định nhất (CV thấp nhất) ngày thường: {wd.cv.idxmin()}h (CV {wd.cv.min():.1%}); "
                   f"biến động nhất: {wd.cv.idxmax()}h (CV {wd.cv.max():.1%})")

    # --- Mùa vụ theo tháng ---
    if ctx.has("q1a_hourly"):
        h = ctx.load("q1a_hourly")
        h["month"] = h.date.str[:7]
        daily = h.groupby("date")["trips"].sum()
        monthly = h.groupby("month").agg(trips=("trips", "sum"), days=("date", "nunique"))
        monthly["per_day"] = monthly.trips / monthly.days
        fig, ax = plt.subplots(figsize=(12, 3.8))
        ax.bar(monthly.index, monthly.per_day, color="#4C72B0")
        ax.set_title("Số chuyến trung bình mỗi ngày theo tháng (mùa vụ)")
        ax.tick_params(axis="x", rotation=60)
        ctx.save(fig, "q1_monthly_seasonality")
        ctx.note("Q1", f"Tháng đông nhất {monthly.per_day.idxmax()} ({monthly.per_day.max():,.0f} chuyến/ngày), "
                       f"vắng nhất {monthly.per_day.idxmin()} ({monthly.per_day.min():,.0f} chuyến/ngày)")

    # --- Ngày bất thường ---
    if ctx.has("q1c_daily_anomaly"):
        a = ctx.load("q1c_daily_anomaly")
        a["date"] = pd.to_datetime(a.date)
        a = a.sort_values("date")  # reducer xuất theo thứ trong tuần, cần sắp lại theo ngày để vẽ đường
        years = sorted(a.date.dt.year.unique())
        hol = holidays.country_holidays("US", subdiv="NY", years=years)
        a["holiday"] = a.date.map(lambda d: hol.get(d.date(), ""))
        a["is_anomaly"] = a.deviation_pct.abs() > ANOMALY_THRESHOLD
        anomalies = a[a.is_anomaly].sort_values("deviation_pct")
        anomalies.to_csv(ctx.results / "q1_anomalies.csv", index=False, encoding="utf-8-sig")

        fig, ax = plt.subplots(figsize=(13, 4.2))
        ax.plot(a.date, a.deviation_pct, lw=0.7, color="#888")
        ax.axhspan(-ANOMALY_THRESHOLD, ANOMALY_THRESHOLD, color="#cde", alpha=0.4, label=f"±{ANOMALY_THRESHOLD:.0f}%")
        hol_pts = anomalies[anomalies.holiday != ""]
        oth_pts = anomalies[anomalies.holiday == ""]
        ax.scatter(hol_pts.date, hol_pts.deviation_pct, color="#C44E52", s=18, zorder=3, label="Bất thường – ngày lễ")
        ax.scatter(oth_pts.date, oth_pts.deviation_pct, color="#DD8452", s=18, zorder=3, label="Bất thường – không phải lễ")
        # Nhãn cho 4 ngày giảm mạnh nhất; vị trí so le để hai ngày lễ đứng gần nhau không đè chữ
        offsets = [(-115, -2), (-20, -38), (10, -14), (10, -6)]
        for (dx, dy), (_, r) in zip(offsets, anomalies.nsmallest(4, "deviation_pct").sort_values("date").iterrows()):
            text = r.date.strftime("%d/%m/%Y") + (f"\n{r.holiday}" if r.holiday else "")
            ax.annotate(text, (r.date, r.deviation_pct), fontsize=7, xytext=(dx, dy), textcoords="offset points",
                        arrowprops={"arrowstyle": "-", "color": "#999", "lw": 0.6})
        ax.set_title("Độ lệch số chuyến mỗi ngày so với mức nền (trung vị cùng thứ ±4 tuần)")
        ax.set_ylabel("% lệch")
        ax.legend(fontsize=8, loc="lower left")
        ctx.save(fig, "q1_daily_anomalies")
        n_hol = (anomalies.holiday != "").sum()
        ctx.note("Q1", f"{len(anomalies)} ngày bất thường (|lệch| > {ANOMALY_THRESHOLD:.0f}%), {n_hol} ngày trùng ngày lễ; "
                       f"danh sách: results/{ctx.mode}/q1_anomalies.csv")
