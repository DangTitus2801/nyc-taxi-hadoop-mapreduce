"""Chương 5 — Biểu đồ hiệu năng từ results/benchmark/benchmark.csv (thí nghiệm E1..E6)."""
import matplotlib.pyplot as plt
import pandas as pd

from common import RESULTS, Context

JOB_VI = {"etl": "Job 0 ETL (nặng I/O)", "q2a": "Q2a (tổng hợp nhẹ)", "q5a": "Q5a (shuffle lớn)"}

# Thứ tự và nhãn hiển thị của các biến thể (mặc định pandas xếp theo chữ cái: 128MB, 256MB, 64MB)
VARIANT_VI = {
    "combiner_on": "Bật combiner", "combiner_off": "Tắt combiner",
    "1reducer": "1 reducer", "2reducer": "2 reducer", "4reducer": "4 reducer", "8reducer": "8 reducer",
    "no_compress": "Không nén", "snappy": "Snappy",
    "64MB": "64 MB", "128MB": "128 MB", "256MB": "256 MB",
}
VARIANT_ORDER = list(VARIANT_VI)


def summarize(df: pd.DataFrame) -> pd.DataFrame:
    ok = df[df.status == "OK"]
    return ok.groupby(["experiment", "variant", "job"]).agg(
        seconds=("seconds", "mean"), std=("seconds", "std"), runs=("seconds", "size"),
        maps=("launched_maps", "mean"), reduces=("launched_reduces", "mean"),
        map_out_mb=("map_output_bytes", lambda s: s.mean() / 2**20),
        shuffle_mb=("shuffle_bytes", lambda s: s.mean() / 2**20),
        cpu_s=("cpu_ms", lambda s: s.mean() / 1000), gc_s=("gc_ms", lambda s: s.mean() / 1000),
        read_gb=("hdfs_bytes_read", lambda s: s.mean() / 2**30),
    ).reset_index()


def run(ctx: Context) -> None:
    path = RESULTS / "benchmark" / "benchmark.csv"
    if not path.exists():
        print("  (chưa có results/benchmark/benchmark.csv — chạy scripts/08_benchmark.ps1)")
        return
    s = summarize(pd.read_csv(path))
    s.to_csv(RESULTS / "benchmark" / "benchmark_summary.csv", index=False, encoding="utf-8-sig")

    def line(ax, d, x, xlabel, title):
        for job, g in d.groupby("job"):
            g = g.sort_values(x)
            ax.errorbar(g[x], g.seconds, yerr=g["std"].fillna(0), marker="o", capsize=3, label=JOB_VI.get(job, job))
        ax.set_xlabel(xlabel)
        ax.set_ylabel("Thời gian (giây)")
        ax.set_title(title)
        ax.legend(fontsize=8)

    e1 = s[s.experiment == "E1"].copy()
    if len(e1):
        e1["months"] = e1.variant.str.rstrip("m").astype(int)
        months = sorted(e1.months.unique())
        fig, axes = plt.subplots(1, 2, figsize=(13, 4.6))
        line(axes[0], e1, "months", "Số tháng dữ liệu", "Thời gian chạy")
        for job, g in e1.groupby("job"):
            g = g.sort_values("months")
            axes[1].plot(g.months, g.seconds / g.months, marker="o", label=JOB_VI.get(job, job))
        axes[1].set_xlabel("Số tháng dữ liệu")
        axes[1].set_ylabel("Giây cho mỗi tháng dữ liệu")
        axes[1].set_title("Chi phí trên mỗi tháng dữ liệu\n(giảm dần = chi phí cố định được chia đều)")
        axes[1].legend(fontsize=8)
        for ax in axes:
            ax.set_xticks(months)
        fig.suptitle("E1 – Khả năng mở rộng theo kích thước dữ liệu (3 worker)", fontweight="bold")
        fig.tight_layout()
        ctx.save(fig, "e1_scalability")
        for job, g in e1.groupby("job"):
            g = g.set_index("months")
            lo, hi = months[0], months[-1]
            ctx.note("E1", f"{JOB_VI.get(job, job)}: {lo} tháng {g.seconds[lo]:.0f} s → {hi} tháng "
                           f"{g.seconds[hi]:.0f} s (dữ liệu ×{hi / lo:.0f}, thời gian ×{g.seconds[hi] / g.seconds[lo]:.1f})")

    e2 = s[s.experiment == "E2"].copy()
    if len(e2):
        e2["nodes"] = e2.variant.str.replace("node", "").astype(int)
        base = e2[e2.nodes == 1].set_index("job").seconds
        e2["speedup"] = e2.apply(lambda r: base.get(r.job, float("nan")) / r.seconds, axis=1)
        e2["efficiency"] = e2.speedup / e2.nodes
        fig, axes = plt.subplots(1, 2, figsize=(13, 4.2))
        for job, g in e2.groupby("job"):
            g = g.sort_values("nodes")
            axes[0].plot(g.nodes, g.speedup, marker="o", label=JOB_VI.get(job, job))
            axes[1].plot(g.nodes, g.efficiency, marker="o", label=JOB_VI.get(job, job))
        axes[0].plot([1, 3], [1, 3], "--", color="gray", label="Lý tưởng (tuyến tính)")
        axes[0].set_title("E2 – Speedup S(n) = T(1) / T(n)")
        axes[1].set_title("E2 – Hiệu suất E(n) = S(n) / n")
        for ax in axes:
            ax.set_xlabel("Số NodeManager")
            ax.set_xticks([1, 2, 3])
            ax.legend(fontsize=8)
        ctx.save(fig, "e2_speedup")
        for job, g in e2.groupby("job"):
            r = g[g.nodes == 3]
            if len(r):
                ctx.note("E2", f"{JOB_VI.get(job, job)}: speedup 3 node = {r.speedup.iloc[0]:.2f}, "
                               f"hiệu suất {r.efficiency.iloc[0]:.0%}")

    def bars(exp, metric_cols, title, name):
        d = s[s.experiment == exp]
        if not len(d):
            return
        order = [v for v in VARIANT_ORDER if v in set(d.variant)]
        order += [v for v in d.variant.unique() if v not in order]
        fig, axes = plt.subplots(1, len(metric_cols), figsize=(5 * len(metric_cols), 4))
        axes = [axes] if len(metric_cols) == 1 else axes
        for ax, (col, label) in zip(axes, metric_cols):
            p = d.pivot(index="variant", columns="job", values=col).reindex(order)
            err = d.pivot(index="variant", columns="job", values="std").reindex(order) if col == "seconds" else None
            p.index = [VARIANT_VI.get(v, v) for v in p.index]
            if err is not None:
                err.index = p.index
            p.columns = [JOB_VI.get(c, c) for c in p.columns]
            p.plot(kind="bar", ax=ax, rot=0, yerr=err, capsize=3, legend=p.shape[1] > 1)
            for cont in ax.containers:
                if hasattr(cont, "datavalues"):
                    ax.bar_label(cont, fmt="%.0f" if col != "cpu_s" else "%.1f", fontsize=8, padding=2)
            ax.margins(y=0.12)
            if p.shape[1] > 1:
                ax.legend(fontsize=8)
            ax.set_title(label)
            ax.set_xlabel("")
        fig.suptitle(title, fontweight="bold")
        fig.tight_layout()
        ctx.save(fig, name)
        return d

    def note_pair(exp, a, b, what):
        d = s[s.experiment == exp]
        for job, g in d.groupby("job"):
            g = g.set_index("variant")
            if {a, b} <= set(g.index):
                ctx.note(exp, f"{job}: {VARIANT_VI[a]} {g.seconds[a]:.1f} s, {VARIANT_VI[b]} {g.seconds[b]:.1f} s "
                              f"({(g.seconds[b] / g.seconds[a] - 1):+.0%}){what(g)}")

    d = bars("E3", [("seconds", "Thời gian (giây)"), ("shuffle_mb", "Dữ liệu shuffle (MB)")],
             "E3 – Ảnh hưởng của Combiner", "e3_combiner")
    if d is not None:
        for job, g in d.groupby("job"):
            g = g.set_index("variant")
            if {"combiner_on", "combiner_off"} <= set(g.index):
                ctx.note("E3", f"{job}: combiner giảm shuffle {g.shuffle_mb['combiner_off']:.0f} → "
                               f"{g.shuffle_mb['combiner_on']:.1f} MB, thời gian {g.seconds['combiner_off']:.0f} → "
                               f"{g.seconds['combiner_on']:.0f} s")
    bars("E4", [("seconds", "Thời gian (giây)")], "E4 – Số reducer (Q5a, 6 tháng)", "e4_reducers")
    note_pair("E4", "1reducer", "8reducer", lambda g: "")
    bars("E5", [("seconds", "Thời gian (giây)"), ("shuffle_mb", "Dữ liệu shuffle (MB)"), ("cpu_s", "CPU (giây)")],
         "E5 – Nén output của map bằng Snappy (Q5a, không combiner)", "e5_compression")
    note_pair("E5", "no_compress", "snappy",
              lambda g: f"; shuffle {g.shuffle_mb['no_compress']:.0f} → {g.shuffle_mb['snappy']:.0f} MB")
    bars("E6", [("seconds", "Thời gian (giây)"), ("maps", "Số map task")],
         "E6 – Kích thước block HDFS (Q2a, 6 tháng)", "e6_block_size")
    note_pair("E6", "64MB", "256MB",
              lambda g: f"; số map {g.maps['64MB']:.0f} → {g.maps['256MB']:.0f}")
