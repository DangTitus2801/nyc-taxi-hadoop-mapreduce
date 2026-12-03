"""
Kiểm chứng tính đúng đắn: tính lại một số kết quả bằng DuckDB (SQL) trực tiếp trên CSV rồi so với output MapReduce.

DuckDB là công cụ độc lập với Hadoop, nên nếu hai bên cho cùng kết quả thì logic MapReduce (làm sạch,
khóa, combiner, reducer) đúng. Các quy tắc làm sạch được viết lại bằng SQL đúng như RawTrip.validate().

Kiểm tra:
  V1  Số bản ghi hợp lệ theo tháng            (Job 0)       phải khớp tuyệt đối
  V2  Số chuyến và doanh thu theo zone đón     (Q2a, ALL)    số chuyến khớp tuyệt đối, doanh thu sai số < 1e-6
  V3  Số chuyến theo cặp OD                    (Q5a, ALL)    khớp tuyệt đối
  V4  Số chuyến theo (ngày, giờ)               (Q1a)         khớp tuyệt đối
  V5  Trung vị tốc độ theo (loại ngày, giờ)    (Q3a)         histogram là xấp xỉ: báo cáo sai số tuyệt đối lớn nhất

Chạy: .venv\\Scripts\\python analysis\\validate_duckdb.py --mode sample   (hoặc full: mất vài phút)
"""
from __future__ import annotations

import argparse

import duckdb
import numpy as np
import pandas as pd

from common import DATA, Context

CSV_COLUMNS = {
    "vendor_id": "VARCHAR", "pickup_datetime": "VARCHAR", "dropoff_datetime": "VARCHAR",
    "passenger_count": "VARCHAR", "trip_distance": "DOUBLE", "ratecode_id": "VARCHAR",
    "store_and_fwd_flag": "VARCHAR", "pu_location_id": "INTEGER", "do_location_id": "INTEGER",
    "payment_type": "VARCHAR", "fare_amount": "DOUBLE", "extra": "DOUBLE", "mta_tax": "DOUBLE",
    "tip_amount": "DOUBLE", "tolls_amount": "DOUBLE", "improvement_surcharge": "DOUBLE",
    "total_amount": "DOUBLE", "congestion_surcharge": "DOUBLE", "airport_fee": "DOUBLE",
    "cbd_congestion_fee": "DOUBLE", "request_source": "VARCHAR",
}

# Bảng "clean" trong SQL, áp dụng đúng các quy tắc của Job 0 (thứ tự không quan trọng khi chỉ lọc)
CLEAN_SQL = """
CREATE OR REPLACE VIEW raw AS
SELECT *,
       regexp_extract(filename, '(\\d{{4}}-\\d{{2}})', 1) AS file_month,
       strptime(pickup_datetime, '%Y-%m-%d %H:%M:%S') AS pu_ts,
       strptime(dropoff_datetime, '%Y-%m-%d %H:%M:%S') AS do_ts
FROM read_csv('{pattern}', header=false, columns={columns}, filename=true);

CREATE OR REPLACE VIEW t AS
SELECT *,
       (epoch(do_ts) - epoch(pu_ts)) / 60.0 AS dur_min,
       trip_distance / (((epoch(do_ts) - epoch(pu_ts)) / 60.0) / 60.0) AS speed,
       round(fare_amount + coalesce(extra, 0) + coalesce(tip_amount, 0), 2) AS revenue,
       strftime(pu_ts, '%Y-%m') AS year_month,
       CASE WHEN isodow(pu_ts) >= 6 THEN 'WEEKEND' ELSE 'WEEKDAY' END AS day_type,
       hour(pu_ts) AS hr
FROM raw;

-- VIEW (không phải TABLE): dữ liệu đầy đủ ~92 triệu dòng không vừa RAM, mỗi truy vấn đọc lại CSV
CREATE OR REPLACE VIEW clean AS
SELECT * FROM t
WHERE pu_ts IS NOT NULL AND do_ts IS NOT NULL AND trip_distance IS NOT NULL
  AND fare_amount IS NOT NULL AND total_amount IS NOT NULL
  AND pu_location_id IS NOT NULL AND do_location_id IS NOT NULL
  AND year_month = file_month
  AND pu_location_id BETWEEN 1 AND 263 AND do_location_id BETWEEN 1 AND 263
  AND fare_amount >= 0 AND total_amount > 0
  AND dur_min >= 1 AND dur_min <= 180
  AND trip_distance > 0 AND trip_distance <= 100
  AND speed >= 0.5 AND speed <= 80;
"""


def check(name: str, ok: bool, detail: str, lines: list[str]) -> bool:
    status = "ĐẠT " if ok else "LỖI "
    line = f"[{status}] {name}: {detail}"
    print(line)
    lines.append(line)
    return ok


def run(ctx: Context) -> bool:
    src = DATA / ("sample" if ctx.mode == "sample" else "csv")
    con = duckdb.connect()
    cols = "{" + ", ".join(f"'{k}': '{v}'" for k, v in CSV_COLUMNS.items()) + "}"
    print(f"DuckDB đọc {src} ...")
    con.execute(CLEAN_SQL.format(pattern=(src / "yellow_*.csv").as_posix(), columns=cols))
    main = "year_month >= '2025-01'"
    lines: list[str] = []
    all_ok = True

    # V1: số bản ghi hợp lệ theo tháng
    if ctx.has("q0_quality"):
        q = ctx.load("q0_quality")
        mr = q[q.status == "VALID"].groupby("year_month")["count"].sum().sort_index()
        db = con.execute("SELECT year_month, count(*) FROM clean GROUP BY 1 ORDER BY 1").df() \
                .set_index("year_month").iloc[:, 0]
        diff = (mr - db).abs().max()
        all_ok &= check("V1 bản ghi hợp lệ theo tháng", diff == 0,
                        f"{len(mr)} tháng, tổng {mr.sum():,} (MR) vs {db.sum():,} (DuckDB), lệch lớn nhất {diff}", lines)

    # V2: zone đón — số chuyến và doanh thu
    if ctx.has("q2a_zone_economics"):
        q = ctx.load("q2a_zone_economics")
        mr = q[q.band == "ALL"].set_index("zone")[["trips", "revenue"]].sort_index()
        db = con.execute(f"SELECT pu_location_id AS zone, count(*) trips, sum(revenue) revenue "
                         f"FROM clean WHERE {main} GROUP BY 1").df().set_index("zone").sort_index()
        j = mr.join(db, lsuffix="_mr", rsuffix="_db", how="outer").fillna(0)
        trip_diff = (j.trips_mr - j.trips_db).abs().max()
        rev_rel = ((j.revenue_mr - j.revenue_db).abs() / j.revenue_db.clip(lower=1)).max()
        all_ok &= check("V2 Q2a theo zone", trip_diff == 0 and rev_rel < 1e-6,
                        f"{len(j)} zone, lệch số chuyến {trip_diff}, sai số tương đối doanh thu {rev_rel:.2e}", lines)

    # V3: ma trận OD
    if ctx.has("q5a_od_matrix"):
        q = ctx.load("q5a_od_matrix")
        mr = q[q.band == "ALL"].set_index(["pu", "do"])["trips"]
        db = con.execute(f"SELECT pu_location_id pu, do_location_id \"do\", count(*) trips "
                         f"FROM clean WHERE {main} GROUP BY 1, 2").df().set_index(["pu", "do"])["trips"]
        j = pd.concat([mr.rename("mr"), db.rename("db")], axis=1).fillna(0)
        diff = (j.mr - j.db).abs().max()
        all_ok &= check("V3 Q5a ma trận OD", diff == 0, f"{len(j):,} cặp OD, lệch lớn nhất {diff}", lines)

    # V4: số chuyến theo ngày-giờ
    if ctx.has("q1a_hourly"):
        q = ctx.load("q1a_hourly")
        mr = q.set_index(["date", "hour"])["trips"]
        db = con.execute(f"SELECT strftime(pu_ts, '%Y-%m-%d') AS \"date\", hr AS \"hour\", count(*) trips "
                         f"FROM clean WHERE {main} GROUP BY 1, 2").df().set_index(["date", "hour"])["trips"]
        j = pd.concat([mr.rename("mr"), db.rename("db")], axis=1).fillna(0)
        diff = (j.mr - j.db).abs().max()
        all_ok &= check("V4 Q1a ngày-giờ", diff == 0, f"{len(j):,} ô (ngày, giờ), lệch lớn nhất {diff}", lines)

    # V5: trung vị tốc độ (xấp xỉ bằng histogram bin 1 mph)
    if ctx.has("q3a_speed_profile"):
        q = ctx.load("q3a_speed_profile")
        mr = q[q.borough == "ALL"].set_index(["day_type", "hour"])["p50"]
        db = con.execute(f"SELECT day_type, hr AS \"hour\", quantile_cont(speed, 0.5) p50 "
                         f"FROM clean WHERE {main} GROUP BY 1, 2").df().set_index(["day_type", "hour"])["p50"]
        j = pd.concat([mr.rename("mr"), db.rename("db")], axis=1).dropna()
        err = (j.mr - j.db).abs()
        all_ok &= check("V5 Q3a trung vị tốc độ (xấp xỉ)", err.max() < 1.0,
                        f"{len(j)} nhóm, sai số tuyệt đối TB {err.mean():.3f} mph, lớn nhất {err.max():.3f} mph "
                        f"(giới hạn: 1 bin = 1 mph)", lines)

    out = ctx.results / "validation.txt"
    out.write_text("\n".join(lines) + "\n", encoding="utf-8")
    ctx.note("Kiểm chứng", f"{sum('ĐẠT' in x for x in lines)}/{len(lines)} kiểm tra đạt (xem {out.name})")
    return all_ok


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", default="sample", choices=["sample", "full"])
    a = ap.parse_args()
    ok = run(Context(a.mode))
    raise SystemExit(0 if ok else 1)
