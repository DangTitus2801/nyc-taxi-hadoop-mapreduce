"""Job 0 — Chất lượng dữ liệu: tỷ lệ bản ghi bị loại theo quy tắc, theo tháng và theo hãng."""
import matplotlib.pyplot as plt
import pandas as pd

from common import Context

RULE_VI = {
    "OUT_OF_MONTH": "R1 Ngoài tháng", "BAD_DURATION": "R2 Thời gian", "BAD_DISTANCE": "R3 Quãng đường",
    "BAD_SPEED": "R4 Tốc độ", "BAD_AMOUNT": "R5 Số tiền", "BAD_ZONE": "R6 Mã khu vực", "PARSE_ERROR": "R7 Lỗi đọc",
}


def run(ctx: Context) -> None:
    if not ctx.has("q0_quality"):
        return
    q = ctx.load("q0_quality")
    total = q["count"].sum()
    valid = q.loc[q.status == "VALID", "count"].sum()
    ctx.note("Q0", f"{total:,} bản ghi thô, {valid:,} hợp lệ ({valid / total:.2%}); loại {total - valid:,} "
                   f"({1 - valid / total:.2%})")

    rej = q[q.status != "VALID"].groupby("status")["count"].sum().sort_values(ascending=False)
    for status, n in rej.items():
        ctx.note("Q0", f"{RULE_VI.get(status, status)}: {n:,} bản ghi ({n / total:.2%} tổng)")

    # Tỷ lệ loại theo tháng × quy tắc
    by_month = q.pivot_table(index="year_month", columns="status", values="count", aggfunc="sum", fill_value=0)
    pct = by_month.drop(columns="VALID").div(by_month.sum(axis=1), axis=0) * 100
    pct = pct[[c for c in RULE_VI if c in pct.columns]].rename(columns=RULE_VI)
    fig, ax = plt.subplots(figsize=(11, 4.5))
    pct.plot(kind="bar", stacked=True, ax=ax, colormap="tab10", width=0.8)
    ax.set_title("Tỷ lệ bản ghi bị loại theo tháng và quy tắc làm sạch")
    ax.set_xlabel("")
    ax.set_ylabel("% bản ghi của tháng")
    ax.legend(ncol=4, fontsize=8, loc="upper left")
    ctx.save(fig, "q0_reject_rate_by_month")

    # Theo hãng (vendor)
    by_vendor = q.pivot_table(index="vendor", columns="status", values="count", aggfunc="sum", fill_value=0)
    vendor_rate = (1 - by_vendor["VALID"] / by_vendor.sum(axis=1)) * 100
    vendor_rate = vendor_rate[by_vendor.sum(axis=1) >= 10_000]   # giữ cả hãng nhỏ (hãng 6 có ~70 nghìn bản ghi)
    for v, r in vendor_rate.sort_values(ascending=False).items():
        reasons = by_vendor.loc[v].drop("VALID")
        main = reasons.idxmax()
        ctx.note("Q0", f"Vendor {v}: tỷ lệ loại {r:.2f}% trên {by_vendor.loc[v].sum():,} bản ghi; "
                       f"lý do chính {RULE_VI.get(main, main)} ({reasons.max() / reasons.sum():.0%} số bị loại)")
    pd.DataFrame({"reject_pct": vendor_rate}).to_csv(ctx.results / "q0_reject_by_vendor.csv")
