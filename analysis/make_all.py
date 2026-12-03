"""
Chạy toàn bộ phần phân tích sau khi đã kéo kết quả MapReduce về results/<mode>/:
kiểm chứng bằng DuckDB, vẽ biểu đồ Q0–Q6 và hiệu năng, ghi tóm tắt phát hiện ra results/<mode>/findings.md.

  .venv\\Scripts\\python analysis\\make_all.py --mode full
  .venv\\Scripts\\python analysis\\make_all.py --mode sample --skip-validate
"""
import argparse
import traceback

import benchmark_plots
import extra_plots
import q0_quality
import q1_demand
import q2_economics
import q3_congestion
import q4_tipping
import q5_flows
import q6_policy
import validate_duckdb
from common import Context, setup_style

STEPS = [
    ("Q0 Chất lượng dữ liệu", q0_quality.run),
    ("Q1 Nhịp nhu cầu", q1_demand.run),
    ("Q2 Hiệu quả kinh tế", q2_economics.run),
    ("Q3 Tắc nghẽn", q3_congestion.run),
    ("Q4 Hành vi tip", q4_tipping.run),
    ("Q5 Luồng di chuyển", q5_flows.run),
    ("Q6 Phí tắc nghẽn CBD", q6_policy.run),
    ("Biểu đồ bổ sung (bản 2)", extra_plots.run),
]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", default="full", choices=["full", "sample"])
    ap.add_argument("--skip-validate", action="store_true", help="bỏ qua bước kiểm chứng DuckDB")
    ap.add_argument("--skip-benchmark", action="store_true")
    args = ap.parse_args()

    ctx = Context(args.mode)
    if not ctx.results.exists():
        raise SystemExit(f"Chưa có {ctx.results}. Chạy scripts/07_fetch_results.ps1 trước.")
    setup_style()

    failed = []
    if not args.skip_validate:
        print("\n== Kiểm chứng bằng DuckDB ==")
        if not validate_duckdb.run(ctx):
            failed.append("Kiểm chứng")
    for title, fn in STEPS:
        print(f"\n== {title} ==")
        try:
            fn(ctx)
        except Exception:
            traceback.print_exc()
            failed.append(title)
    if args.mode == "full" and not args.skip_benchmark:
        print("\n== Hiệu năng ==")
        try:
            benchmark_plots.run(ctx)
        except Exception:
            traceback.print_exc()
            failed.append("Hiệu năng")

    out = ctx.results / "findings.md"
    out.write_text(f"# Tóm tắt phát hiện ({args.mode})\n\n" + "\n".join(ctx.findings) + "\n", encoding="utf-8")
    print(f"\nTóm tắt: {out}")
    print(f"Biểu đồ: {ctx.figures}")
    if failed:
        raise SystemExit("Các bước lỗi: " + ", ".join(failed))


if __name__ == "__main__":
    main()
