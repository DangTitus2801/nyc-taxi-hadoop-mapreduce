"""Kiểm tra độ vững của kết quả Q6: tách chuyến Flex Fare (payment_type = 0) khỏi phép so sánh CBD / ngoài CBD.

Chạy độc lập bằng DuckDB trên 18 tệp Parquet gốc của nửa đầu 2024, 2025, 2026 (vài chục giây):
    .venv\\Scripts\\python analysis\\q6_flex_check.py

Quy tắc lọc viết lại bằng SQL theo đúng R2–R6 của Job 0 (R1, R7 gần như không có bản ghi), danh sách CBD lấy từ
results/full/cbd_zones.txt do job q6a sinh ra. Với cột "n", kết quả phải trùng với q6_did.csv của MapReduce;
cột "n_noflex" là phần bổ sung: chỉ đếm chuyến tính theo đồng hồ, bỏ chuyến giá định trước Flex Fare.
Ghi ra results/full/q6_flex_check.csv.
"""
import duckdb
import pandas as pd

from common import DATA, RESULTS


def main() -> None:
    cbd = [x.strip() for x in open(RESULTS / "full" / "cbd_zones.txt", encoding="utf-8")
           if x.strip() and not x.startswith("#")]
    zones = ",".join(cbd)
    src = (DATA / "raw" / "yellow_tripdata_202[456]-0[1-6].parquet").as_posix()
    sql = f"""
    WITH t AS (
        SELECT regexp_extract(filename, '(20[0-9]{{2}})-0[1-6]', 1) || 'H1' AS period,
               payment_type, PULocationID pu, DOLocationID dz, trip_distance d, fare_amount f, total_amount tot,
               date_diff('second', tpep_pickup_datetime, tpep_dropoff_datetime) / 60.0 AS mins
        FROM read_parquet('{src}', filename = true, union_by_name = true)),
    c AS (
        SELECT period, (pu IN ({zones}) OR dz IN ({zones})) AS cbd, payment_type = 0 AS flex
        FROM t
        WHERE pu BETWEEN 1 AND 263 AND dz BETWEEN 1 AND 263 AND f >= 0 AND tot > 0
          AND mins >= 1 AND mins <= 180 AND d > 0 AND d <= 100 AND d / (mins / 60) BETWEEN 0.5 AND 80)
    SELECT period, CASE WHEN cbd THEN 'CBD' ELSE 'NON_CBD' END AS grp,
           count(*) AS n, sum((NOT flex)::INT) AS n_noflex, sum(flex::INT) AS n_flex
    FROM c GROUP BY ALL ORDER BY ALL"""
    df = duckdb.sql(sql).df()
    df["flex_pct"] = 100 * df.n_flex / df.n
    out = RESULTS / "full" / "q6_flex_check.csv"
    df.to_csv(out, index=False)
    print(df.to_string(index=False))

    p = df.pivot(index="period", columns="grp", values=["n", "n_noflex"])
    for a, b in [("2024H1", "2025H1"), ("2025H1", "2026H1")]:
        for col in ["n", "n_noflex"]:
            cbd_chg = 100 * (p.loc[b, (col, "CBD")] / p.loc[a, (col, "CBD")] - 1)
            non_chg = 100 * (p.loc[b, (col, "NON_CBD")] / p.loc[a, (col, "NON_CBD")] - 1)
            print(f"{a} → {b} {col:9s}: CBD {cbd_chg:+.1f}%  ngoài CBD {non_chg:+.1f}%  DiD {cbd_chg - non_chg:+.1f} điểm %")
    print("Đã ghi", out)


if __name__ == "__main__":
    pd.set_option("display.width", 120)
    main()
