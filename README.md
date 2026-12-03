# NYC Taxi Hadoop MapReduce

Phân tích dữ liệu chuyến đi taxi vàng New York (NYC TLC Yellow Taxi) bằng **Hadoop MapReduce viết bằng Java**, chạy trên một **cụm Hadoop 4 nút dựng bằng Docker**, kèm phần kiểm chứng và trực quan hóa bằng Python.

Repo này chứa mã nguồn và các script cần thiết để dựng lại toàn bộ quy trình từ file Parquet gốc đến biểu đồ. Dữ liệu gốc không nằm trong repo; mục [Chuẩn bị dữ liệu](#chuẩn-bị-dữ-liệu) hướng dẫn tải về.

## Tóm tắt

- **Dữ liệu:** 24 tháng (01–06/2024 và 01/2025–06/2026), **91,9 triệu bản ghi**, khoảng 9 GB CSV. Giai đoạn 01/2025–06/2026 dùng cho Q1–Q5; thêm 01–06/2024 làm mốc trước khi thu phí tắc nghẽn cho Q6.
- **Cụm:** Hadoop 3.4.1 (HDFS, YARN, MapReduce), 1 master + 3 worker trong Docker trên một máy.
- **Mã:** 17 job MapReduce (1 job làm sạch và 16 job phân tích), có unit test JUnit.
- **Kiểm chứng:** kết quả MapReduce được so với DuckDB, cả 5 phép so khớp đều đạt (xem `results/full/validation.txt`).
- **Hiệu năng:** toàn chuỗi 17 job chạy khoảng 27 phút trên dữ liệu đầy đủ; 6 thí nghiệm hiệu năng (dữ liệu, số nút, combiner, số reducer, nén, kích thước block) có số liệu ở `results/benchmark/`.

## Các câu hỏi phân tích

| Mã | Câu hỏi | Job |
|---|---|---|
| Q0 | Bao nhiêu bản ghi không dùng được, lỗi tập trung ở đâu (theo tháng, theo hãng thiết bị)? | `etl` |
| Q1 | Nhu cầu có những nhịp nào theo giờ, thứ, mùa; ngày nào bất thường? | `q1a` `q1b` `q1c` |
| Q2 | Khu vực, thời điểm nào sinh lời nhất trên mỗi phút; doanh thu tập trung đến mức nào? | `q2a` `q2b` |
| Q3 | Tắc nghẽn khi nào, ở đâu; thời gian di chuyển có dự đoán được không? | `q3a` `q3b` |
| Q4 | Yếu tố nào quyết định mức tip; có hiệu ứng neo ở 20/25/30% không? | `q4a` `q4b` |
| Q5 | Luồng đi–đến tập trung ra sao; khu nào phát, khu nào hút khách? | `q5a` `q5b` `q5c` `q5d` |
| Q6 | Phí tắc nghẽn khu trung tâm Manhattan (từ 05/01/2025) làm thay đổi số chuyến thế nào? | `q6a` `q6b` `q6c` |

Phát hiện chính nằm ở `results/full/findings.md`.

## Kỹ thuật MapReduce được dùng

| Kỹ thuật | Job |
|---|---|
| Map-only, Counters, MultipleOutputs | `etl` |
| Map-side join (Distributed Cache) | `etl`, `q6b` |
| Combiner | `q1a`, `q2a`, `q3a`, `q3b`, `q4a`, `q4b`, `q5a`, `q5d`, `q6a`, `q6b` |
| In-mapper combining | `etl`, `q1c`, `q3a`, `q3b` |
| Phân vị xấp xỉ bằng histogram | `q3a`, `q3b`, `q4a` |
| Tổng hợp đa chiều (một mapper phát nhiều khóa) | `q4b`, `q6b` |
| Top-N | `q5b` |
| Secondary sort (Partitioner + Grouping Comparator) | `q5c` |
| Reduce-side join (MultipleInputs) | `q6c` |
| Chuỗi job (đầu ra job trước là đầu vào job sau) | Q1, Q2, Q5, Q6 |

Định dạng khóa – giá trị và output của từng job được mô tả trong Javadoc ở đầu mỗi lớp.

## Yêu cầu hệ thống

Quy trình được viết và kiểm thử trên **Windows 11 với Docker Desktop (WSL2)**; các script điều khiển là PowerShell.

- **RAM:** máy 16 GB. Cụm Hadoop dùng khoảng 9 GB, nên WSL2 cần được cấp tối thiểu 10 GB. Có thể đặt trong `%UserProfile%\.wslconfig`:
  ```ini
  [wsl2]
  memory=10GB
  processors=12
  ```
- **Ổ đĩa:** khoảng 60 GB trống (Parquet gốc ~1,5 GB, CSV ~9 GB, HDFS với hệ số sao chép 2 khoảng 40 GB). Docker Desktop lưu ổ đĩa ảo trên ổ hệ thống; có thể chuyển sang ổ khác trong *Settings → Resources → Disk image location*.
- **Docker Desktop** đang chạy (dùng image `apache/hadoop:3.4.1` và `maven:3.9.9-eclipse-temurin-17`).
- **Python** có trong `PATH` (đã kiểm thử với 3.12; bước 1 tạo môi trường ảo). Không cần cài Java hay Maven trên máy: việc build chạy trong container.

## Chuẩn bị dữ liệu

Tải 24 file Parquet của TLC vào thư mục `data/raw/`, tên giữ nguyên dạng `yellow_tripdata_YYYY-MM.parquet`:

- `2024-01` đến `2024-06`
- `2025-01` đến `2026-06`

Mỗi file có tại địa chỉ:

```
https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_YYYY-MM.parquet
```

Ví dụ trên PowerShell:

```powershell
New-Item -ItemType Directory -Force data\raw | Out-Null
$months = (1..6 | % { "2024-{0:D2}" -f $_ }) + (1..12 | % { "2025-{0:D2}" -f $_ }) + (1..6 | % { "2026-{0:D2}" -f $_ })
foreach ($m in $months) {
    Invoke-WebRequest "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_$m.parquet" -OutFile "data\raw\yellow_tripdata_$m.parquet"
}
```

Bảng khu vực taxi (`data/ref/taxi_zone_lookup.csv` và shapefile `data/ref/taxi_zones/`) đã có sẵn trong repo.

## Chạy từng bước

Mở PowerShell tại thư mục gốc của repo. Nếu Windows chặn chạy script, chạy trước lệnh sau (chỉ có hiệu lực trong cửa sổ hiện tại):

```powershell
Set-ExecutionPolicy -Scope Process Bypass
```

| Bước | Lệnh | Việc thực hiện | Thời gian (ước tính) |
|---|---|---|---|
| 1 | `.\scripts\01_setup_python.ps1` | Tạo `.venv`, cài thư viện Python | 2–3 phút |
| 2 | `.\scripts\02_convert_to_csv.ps1` | Parquet → CSV 21 cột cố định, tạo tập mẫu 20.000 dòng/tháng | ~1 phút |
| 3 | `.\scripts\03_cluster_up.ps1` | Khởi động cụm 1 master + 3 worker | ~1 phút |
| 4 | `.\scripts\04_build_jar.ps1` | Build jar bằng Maven trong container, chạy unit test | 1–2 phút |
| 5 | `.\scripts\05_load_hdfs.ps1` | Đưa CSV lên HDFS | vài phút |
| 6 | `.\scripts\06_run_jobs.ps1` | Chạy chuỗi job `etl` → Q1 … Q6 | khoảng 27 phút |
| 7 | `.\scripts\07_fetch_results.ps1` | Gộp kết quả trên HDFS về `results/full/` | vài giây |
| 8 | `.\scripts\08_benchmark.ps1 -Experiments E1` | Thí nghiệm hiệu năng E1–E6 | lâu nhất; chạy từng thí nghiệm |
| 9 | `.\scripts\09_make_charts.ps1` | Kiểm chứng bằng DuckDB và vẽ biểu đồ vào `report/figures/` | 2–5 phút |

**Chạy thử nhanh trên dữ liệu mẫu** (khoảng 6 phút): thêm `-Sample` vào các bước 5, 6, 7 và 9.

**Chạy lại một phần:** `.\scripts\06_run_jobs.ps1 -Steps "q3,q4"` chỉ chạy các bước có tên bắt đầu bằng `q3` hoặc `q4`.

**Tắt cụm:** `.\scripts\cluster_down.ps1` (dữ liệu HDFS được giữ trong volume Docker). Thêm `-Wipe` để xóa sạch HDFS.

Giao diện web khi cụm đang chạy:

- NameNode (HDFS): http://localhost:9870
- YARN (ResourceManager): http://localhost:8088
- JobHistory (counter, log từng task): http://localhost:19888

Một số liên kết trong giao diện YARN (ví dụ ApplicationMaster) trỏ tới tên máy `master`. Nếu trình duyệt không mở được, thay `master` bằng `localhost` trên thanh địa chỉ, hoặc thêm dòng `127.0.0.1 master` vào tệp `hosts` của Windows.

### Chạy một job riêng

```powershell
docker exec -it master bash
```

Trong container:

```bash
hadoop jar /project/mapreduce/target/taxi-analytics.jar            # liệt kê các job
hadoop jar /project/mapreduce/target/taxi-analytics.jar q5b -Dtaxi.topn=20 /taxi/results/q5a_od_matrix /taxi/results/test
```

Tham số chung qua `-D`: `-Dtaxi.combiner=false` (tắt combiner), `-Dmapreduce.job.reduces=4` (số reducer).

## Cấu trúc thư mục

```
.
├── scripts/            Script PowerShell đánh số theo thứ tự các bước (chạy từ đây)
├── cluster/            Cụm Hadoop
│   ├── docker-compose.yml     1 master + 3 worker
│   ├── hadoop.env             Cấu hình HDFS/YARN/MapReduce (RAM, số bản sao, block...)
│   └── scripts/               Script bash chạy bên trong container master
│       ├── start_master.sh, start_worker.sh   Khởi động các tiến trình Hadoop
│       ├── load_hdfs.sh       Đưa CSV lên HDFS
│       ├── run_all.sh         Chạy chuỗi job
│       ├── fetch_results.sh   Gộp kết quả từ HDFS về results/
│       └── benchmark.sh       Thí nghiệm hiệu năng E1–E6
├── mapreduce/          Mã Java (Maven) → target/taxi-analytics.jar
│   └── src/main/java/vn/ptit/taxi/
│       ├── TaxiJobs.java      Điểm vào: hadoop jar taxi-analytics.jar <tên-job> ...
│       ├── common/            Đọc CSV, bản ghi sạch, Writable, reducer chung
│       ├── etl/               Job 0: làm sạch và đo chất lượng dữ liệu
│       └── q1/ … q6/          Mỗi câu hỏi một package
├── analysis/           Python: chuyển dữ liệu, kiểm chứng, vẽ biểu đồ
│   ├── convert_to_csv.py      Parquet → CSV 21 cột cố định
│   ├── validate_duckdb.py     So kết quả MapReduce với DuckDB
│   ├── q0_quality.py … q6_policy.py, q6_flex_check.py, benchmark_plots.py
│   └── make_all.py            Chạy tất cả các bước trên
├── data/ref/           Bảng khu vực taxi (CSV và shapefile)
├── results/            Số liệu đã chọn lọc: benchmark, findings.md, validation.txt, timings.csv
└── report/figures/     Biểu đồ PNG (300 dpi) do analysis/ sinh ra
```

Các thư mục `data/raw/`, `data/csv/`, `data/sample/`, `.venv/` và `mapreduce/target/` được tạo trong lúc chạy và không nằm trong Git.

## Phạm vi dữ liệu trong từng job

- **Q1–Q5:** 18 tháng, 01/2025 → 06/2026 (`/taxi/clean/2025-*,/taxi/clean/2026-*`).
- **Q6:** 24 tháng, thêm 01–06/2024 làm mốc trước khi thu phí tắc nghẽn (05/01/2025).

## Giới hạn

- Cụm chạy trên một máy nên các nút dùng chung CPU, bộ nhớ và ổ đĩa; speedup đo được không phản ánh đầy đủ cụm nhiều máy.
- Dữ liệu lưu dạng dòng (CSV), chưa so sánh với định dạng cột như Parquet.
- Chỉ có dữ liệu taxi vàng, không có xe công nghệ (Uber, Lyft).
- Q6 là phân tích quan sát, không chứng minh được quan hệ nhân quả. Khi bỏ các chuyến Flex Fare (giá định trước, `payment_type = 0`), chênh lệch ở năm đầu sau khi thu phí gần như biến mất (xem `analysis/q6_flex_check.py` và `results/full/q6_flex_check.csv`).

## Nguồn dữ liệu và giấy phép

Dữ liệu chuyến đi do Ủy ban Taxi và Xe Limousine thành phố New York (NYC TLC) công bố; bảng khu vực taxi cũng từ TLC. Mã nguồn trong repo theo giấy phép MIT (xem `LICENSE`); giấy phép này không áp dụng cho dữ liệu của TLC.
