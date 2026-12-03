"""
Bước 2: chuyển các file Parquet của TLC sang CSV (không header) để đưa lên HDFS.

Vì sao cần bước này:
  - Hadoop TextInputFormat đọc file text theo dòng và chia split theo block HDFS.
  - Schema giữa các năm khác nhau: file 2024 không có cbd_congestion_fee và request_source,
    file 2025 không có request_source. Script đưa mọi tháng về CÙNG 21 cột theo thứ tự cố định
    (cột không có thì để rỗng), để Mapper Java chỉ cần một cách đọc duy nhất.

Thứ tự 21 cột trong CSV (khớp với vn.ptit.taxi.common.RawTrip):
   0 vendor_id            7 pu_location_id      14 tolls_amount
   1 pickup_datetime      8 do_location_id      15 improvement_surcharge
   2 dropoff_datetime     9 payment_type        16 total_amount
   3 passenger_count     10 fare_amount         17 congestion_surcharge
   4 trip_distance       11 extra               18 airport_fee
   5 ratecode_id         12 mta_tax             19 cbd_congestion_fee
   6 store_and_fwd_flag  13 tip_amount          20 request_source

Cách chạy:
  .venv\\Scripts\\python analysis\\convert_to_csv.py            # chuyển mọi file còn thiếu
  .venv\\Scripts\\python analysis\\convert_to_csv.py --force    # chuyển lại tất cả
  .venv\\Scripts\\python analysis\\convert_to_csv.py --sample 20000   # tạo thêm data/sample/ để test nhanh
"""
import argparse
import re
import sys
import time
from pathlib import Path

import duckdb

# Console Windows mặc định cp1252, không in được tiếng Việt
sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "data" / "raw"
CSV_DIR = ROOT / "data" / "csv"
SAMPLE_DIR = ROOT / "data" / "sample"

# (tên cột trong CSV, tên cột trong Parquet). DuckDB không phân biệt hoa thường tên cột,
# nên "airport_fee" khớp được cả "Airport_fee" lẫn "airport_fee".
COLUMNS = [
    ("vendor_id", "VendorID"),
    ("pickup_datetime", "tpep_pickup_datetime"),
    ("dropoff_datetime", "tpep_dropoff_datetime"),
    ("passenger_count", "passenger_count"),
    ("trip_distance", "trip_distance"),
    ("ratecode_id", "RatecodeID"),
    ("store_and_fwd_flag", "store_and_fwd_flag"),
    ("pu_location_id", "PULocationID"),
    ("do_location_id", "DOLocationID"),
    ("payment_type", "payment_type"),
    ("fare_amount", "fare_amount"),
    ("extra", "extra"),
    ("mta_tax", "mta_tax"),
    ("tip_amount", "tip_amount"),
    ("tolls_amount", "tolls_amount"),
    ("improvement_surcharge", "improvement_surcharge"),
    ("total_amount", "total_amount"),
    ("congestion_surcharge", "congestion_surcharge"),
    ("airport_fee", "airport_fee"),
    ("cbd_congestion_fee", "cbd_congestion_fee"),
    ("request_source", "request_source"),
]
TIMESTAMP_COLS = {"tpep_pickup_datetime", "tpep_dropoff_datetime"}
INTEGER_COLS = {"VendorID", "passenger_count", "RatecodeID", "PULocationID", "DOLocationID", "payment_type"}


def build_select(con: duckdb.DuckDBPyConnection, parquet: Path) -> str:
    """Tạo câu SELECT đưa file về đúng 21 cột; cột không tồn tại thay bằng NULL."""
    existing = {row[0].lower() for row in con.execute(f"DESCRIBE SELECT * FROM '{parquet.as_posix()}'").fetchall()}
    parts = []
    for csv_name, pq_name in COLUMNS:
        if pq_name.lower() not in existing:
            expr = "NULL"
        elif pq_name in TIMESTAMP_COLS:
            expr = f"strftime({pq_name}, '%Y-%m-%d %H:%M:%S')"
        elif pq_name in INTEGER_COLS:
            # passenger_count/RatecodeID đôi khi là số thực (1.0) ở một số năm: ép về số nguyên
            expr = f"CAST({pq_name} AS BIGINT)"
        else:
            expr = pq_name
        parts.append(f"{expr} AS {csv_name}")
    return f"SELECT {', '.join(parts)} FROM '{parquet.as_posix()}'"


def main() -> None:
    ap = argparse.ArgumentParser(description="Chuyển Parquet TLC sang CSV cho Hadoop")
    ap.add_argument("--force", action="store_true", help="ghi đè cả các file CSV đã có")
    ap.add_argument("--sample", type=int, default=0, help="số dòng mẫu mỗi tháng ghi vào data/sample/ (0 = không tạo)")
    args = ap.parse_args()

    CSV_DIR.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    files = sorted(RAW_DIR.glob("yellow_tripdata_*.parquet"))
    if not files:
        raise SystemExit(f"Không thấy file parquet trong {RAW_DIR}")

    total_rows = 0
    for pq in files:
        month = re.search(r"(\d{4}-\d{2})", pq.name).group(1)
        out = CSV_DIR / f"yellow_{month}.csv"
        select = build_select(con, pq)

        if out.exists() and not args.force:
            print(f"[bỏ qua] {out.name} đã có")
        else:
            t0 = time.time()
            tmp = out.with_suffix(".tmp")
            con.execute(f"COPY ({select}) TO '{tmp.as_posix()}' (FORMAT csv, HEADER false)")
            tmp.replace(out)
            rows = con.execute(f"SELECT count(*) FROM '{pq.as_posix()}'").fetchone()[0]
            total_rows += rows
            print(f"[xong] {out.name}: {rows:,} dòng, {out.stat().st_size / 2**20:,.0f} MB, {time.time() - t0:.1f}s")

        if args.sample > 0:
            SAMPLE_DIR.mkdir(parents=True, exist_ok=True)
            sample_out = SAMPLE_DIR / f"yellow_{month}.csv"
            # Lấy mẫu ngẫu nhiên có seed cố định để chạy lại cho cùng kết quả
            con.execute(
                f"COPY ({select} USING SAMPLE reservoir({args.sample} ROWS) REPEATABLE (42)) "
                f"TO '{sample_out.as_posix()}' (FORMAT csv, HEADER false)"
            )

    size_gb = sum(f.stat().st_size for f in CSV_DIR.glob("*.csv")) / 2**30
    print(f"Tổng dung lượng CSV: {size_gb:.2f} GB ({len(list(CSV_DIR.glob('*.csv')))} file)")
    if total_rows:
        print(f"Số dòng vừa chuyển: {total_rows:,}")


if __name__ == "__main__":
    main()
