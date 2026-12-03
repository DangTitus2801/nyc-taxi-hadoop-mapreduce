#!/usr/bin/env bash
# =============================================================================
# Chạy TRONG container master: đưa CSV và bảng khu vực từ /project/data lên HDFS.
#
#   bash /project/cluster/scripts/load_hdfs.sh            # dữ liệu đầy đủ   -> /taxi
#   bash /project/cluster/scripts/load_hdfs.sh sample     # dữ liệu mẫu nhỏ  -> /taxi-sample
#
# Cấu trúc trên HDFS:
#   <root>/raw/YYYY-MM/yellow_YYYY-MM.csv   dữ liệu thô, mỗi tháng một thư mục
#   <root>/ref/taxi_zone_lookup.csv         bảng khu vực (dùng cho map-side join)
# File đã có trên HDFS với cùng kích thước sẽ được bỏ qua.
# =============================================================================
set -euo pipefail

MODE=${1:-full}
if [[ "$MODE" == "sample" ]]; then
  SRC=/project/data/sample
  ROOT=/taxi-sample
else
  SRC=/project/data/csv
  ROOT=/taxi
fi

echo "Nạp $SRC -> hdfs://$ROOT"
hdfs dfs -mkdir -p "$ROOT/raw" "$ROOT/ref" "$ROOT/results"
hdfs dfs -put -f /project/data/ref/taxi_zone_lookup.csv "$ROOT/ref/"

put_one() {
  local f=$1 root=$2
  local name ym dest local_size hdfs_size
  name=$(basename "$f")
  ym=$(echo "$name" | grep -oE '[0-9]{4}-[0-9]{2}')
  dest="$root/raw/$ym/$name"
  local_size=$(stat -c %s "$f")
  hdfs_size=$(hdfs dfs -stat %b "$dest" 2>/dev/null || echo -1)
  if [[ "$local_size" == "$hdfs_size" ]]; then
    echo "  [bỏ qua] $ym đã có"
    return
  fi
  hdfs dfs -mkdir -p "$root/raw/$ym"
  hdfs dfs -put -f "$f" "$dest"
  echo "  [xong]   $ym ($((local_size / 1048576)) MB)"
}
export -f put_one

START=$(date +%s)
# Nạp 3 file song song
ls "$SRC"/yellow_*.csv | xargs -P 3 -I{} bash -c 'put_one "$@"' _ {} "$ROOT"

echo "Hoàn tất sau $(( $(date +%s) - START )) giây."
hdfs dfs -du -s -h "$ROOT/raw"
