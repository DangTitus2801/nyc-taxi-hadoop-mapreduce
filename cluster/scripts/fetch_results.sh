#!/usr/bin/env bash
# =============================================================================
# Chạy TRONG container master: gộp kết quả các job trên HDFS thành file .tsv trong /project/results/<mode>/
# (tức Project/results/<mode>/ trên Windows) để Python vẽ biểu đồ.
#
#   bash /project/cluster/scripts/fetch_results.sh          # full
#   bash /project/cluster/scripts/fetch_results.sh sample
# =============================================================================
set -euo pipefail

MODE=${1:-full}
if [[ "$MODE" == "sample" ]]; then ROOT=/taxi-sample; else ROOT=/taxi; fi
OUT=/project/results/$MODE
mkdir -p "$OUT"

for dir in $(hdfs dfs -ls -C "$ROOT/results"); do
  name=$(basename "$dir")
  hdfs dfs -getmerge "$dir/part-*" "$OUT/$name.tsv"
  echo "  $name.tsv ($(wc -l < "$OUT/$name.tsv") dòng)"
done

# Thống kê chất lượng dữ liệu của Job 0 và danh sách zone CBD
hdfs dfs -getmerge "$ROOT/clean/_quality/part-*" "$OUT/q0_quality.tsv" && echo "  q0_quality.tsv"
hdfs dfs -get -f "$ROOT/ref/cbd_zones.txt" "$OUT/cbd_zones.txt" 2>/dev/null && echo "  cbd_zones.txt" || true
# Dọn file checksum .crc do getmerge sinh ra
rm -f "$OUT"/.*.crc
echo "Đã lưu vào Project/results/$MODE/"
