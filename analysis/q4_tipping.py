"""Q4 — Hành vi tip: sai lệch đo lường theo phương thức thanh toán, hiệu ứng neo, các yếu tố ảnh hưởng."""
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from common import BOROUGH_ORDER, Context

SUGGESTED = [20.0, 25.0, 30.0]
FACTOR_VI = {
    "distance": "Quãng đường (dặm)", "fare": "Tiền cước (USD)", "pu_borough": "Borough đón",
    "airport": "Liên quan sân bay", "passengers": "Số khách", "source": "Nguồn đặt chuyến (request_source)",
    "day_type": "Loại ngày", "vendor": "Hãng", "period": "Giai đoạn",
}
ORDER = {
    "distance": ["0-1", "1-2", "2-5", "5-10", "10-20", "20+"],
    "fare": ["<10", "10-20", "20-40", "40-70", "70+"],
    "passengers": ["1", "2", "3", "4+", "UNKNOWN"],
    "pu_borough": BOROUGH_ORDER,
}


def with_ci(df: pd.DataFrame) -> pd.DataFrame:
    """Trung bình tip% và khoảng tin cậy 95% từ thống kê đủ (n, Σx, Σx²)."""
    df = df.copy()
    df["mean"] = df.tip_pct / df.trips
    var = (df.tip_pct_sq - df.trips * df["mean"] ** 2) / (df.trips - 1).clip(lower=1)
    df["ci95"] = 1.96 * np.sqrt(var.clip(lower=0) / df.trips)
    df["zero_rate"] = df.zero_tip / df.trips * 100
    return df


def run(ctx: Context) -> None:
    if ctx.has("q4b_tip_factors"):
        f = with_ci(ctx.load("q4b_tip_factors"))
        f["value"] = f["value"].astype(str)

        # --- Sai lệch đo lường: tip theo phương thức thanh toán ---
        pay = f[f.factor == "payment"].copy()
        pay["avg_tip"] = pay.tip / pay.trips
        pay["share"] = pay.trips / pay.trips.sum() * 100
        pay.sort_values("value")[["value", "trips", "share", "avg_tip", "zero_rate"]] \
           .to_csv(ctx.results / "q4_tip_by_payment.csv", index=False, encoding="utf-8-sig")
        for _, r in pay.sort_values("trips", ascending=False).head(4).iterrows():
            ctx.note("Q4", f"Thanh toán {r.value}: {r.share:.1f}% chuyến, tip TB {r.avg_tip:.2f} USD, "
                           f"{r.zero_rate:.1f}% không tip")

        alls = f[f.factor == "ALL"]
        if len(alls):
            a = alls.iloc[0]
            ctx.note("Q4", f"Chuyến trả thẻ: tip TB {a['mean']:.1f}% tiền cước (±{a.ci95:.2f}), {a.zero_rate:.1f}% không tip")

        # --- Theo giờ ---
        hr = f[f.factor == "hour"].assign(h=lambda d: d.value.astype(int)).sort_values("h")
        fig, ax = plt.subplots(figsize=(10, 3.8))
        ax.errorbar(hr.h, hr["mean"], yerr=hr.ci95, marker="o", ms=3, capsize=2)
        ax2 = ax.twinx()
        ax2.bar(hr.h, hr.zero_rate, alpha=0.2, color="gray")
        ax2.set_ylabel("% chuyến không tip (cột xám)")
        ax.set_title("Tip trung bình (% tiền cước) theo giờ đón, chuyến trả thẻ")
        ax.set_xlabel("Giờ")
        ax.set_ylabel("Tip TB (%)")
        ctx.save(fig, "q4_tip_by_hour")

        # --- Các yếu tố khác ---
        # Không vẽ request_source: mọi chuyến trả thẻ đều có giá trị NONE (các mã khác nằm ở source_all)
        factors = ["distance", "fare", "pu_borough", "airport", "passengers", "vendor"]
        fig, axes = plt.subplots(2, 3, figsize=(15, 8))
        for ax, fac in zip(axes.ravel(), factors):
            sub = f[f.factor == fac].set_index("value")
            min_n = 1000 if ctx.mode == "full" else 10
            sub = sub[sub.trips >= min_n]
            order = [v for v in ORDER.get(fac, sub.sort_values("trips", ascending=False).index) if v in sub.index]
            sub = sub.loc[order]
            ax.bar(range(len(sub)), sub["mean"], yerr=sub.ci95, capsize=3, color="#55A868")
            ax.set_xticks(range(len(sub)))
            ax.set_xticklabels(sub.index, rotation=30, ha="right", fontsize=8)
            ax.set_title(FACTOR_VI.get(fac, fac))
            ax.set_ylabel("Tip TB (% tiền cước)")
        fig.suptitle("Các yếu tố ảnh hưởng tới tỷ lệ tip (chuyến trả thẻ, thanh sai số = KTC 95%)", fontweight="bold")
        fig.tight_layout()
        ctx.save(fig, "q4_tip_factors")

        for fac in ["distance", "airport", "source"]:
            sub = f[(f.factor == fac) & (f.trips >= 100)]
            if len(sub) >= 2:
                hi, lo = sub.loc[sub["mean"].idxmax()], sub.loc[sub["mean"].idxmin()]
                ctx.note("Q4", f"{FACTOR_VI[fac]}: cao nhất {hi.value} ({hi['mean']:.1f}%), "
                               f"thấp nhất {lo.value} ({lo['mean']:.1f}%)")

    # --- Hiệu ứng neo: đỉnh tại 20/25/30% ---
    if ctx.has("q4a_tip_distribution"):
        d = ctx.load("q4a_tip_distribution")
        d["pct"] = d["bin"] / 10
        fig, axes = plt.subplots(1, 2, figsize=(14, 4.2), sharey=False)
        for ax, base, title in zip(axes, ["FARE", "PRETIP"], ["Tip / tiền cước", "Tip / (tổng tiền − tip)"]):
            sub = d[(d.base == base)].set_index("pct")["count"]
            total = sub.sum()
            view = sub[(sub.index > 0) & (sub.index <= 40)] / total * 100
            # Bin rộng 0,1% nên vẽ bằng vạch đứng (cột quá mảnh sẽ bị lưới che mất)
            ax.vlines(view.index, 0, view.values, color="#4C72B0", lw=1.2)
            ax.grid(axis="x", visible=False)
            for s in SUGGESTED:
                share = sub.get(s, 0) / total * 100
                ax.axvline(s, color="#C44E52", ls="--", lw=0.6, alpha=0.6)
                ax.annotate(f"{share:.1f}%", (s, share), xytext=(3, 3), textcoords="offset points",
                            fontsize=8, color="#C44E52")
            ax.set_title(f"Phân phối tỷ lệ tip — cơ sở: {title}")
            ax.set_xlabel("Tỷ lệ tip (%), bin 0,1%")
            ax.set_ylabel("% chuyến trả thẻ")
            exact = sum(sub.get(s, 0) for s in SUGGESTED) / total * 100
            zero = sub.get(0.0, 0) / total * 100
            ctx.note("Q4", f"Cơ sở {title}: {exact:.1f}% chuyến thẻ có tip ĐÚNG bằng 20/25/30% "
                           f"(3 bin trong 1.000 bin), {zero:.1f}% tip 0%")
        fig.tight_layout()
        ctx.save(fig, "q4_tip_anchoring")
