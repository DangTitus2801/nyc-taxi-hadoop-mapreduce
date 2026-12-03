#!/usr/bin/env bash
# =============================================================================
# Chạy TRONG container master: các thí nghiệm hiệu năng E1–E6 (Chương 5).
#
#   bash /project/cluster/scripts/benchmark.sh E1          # một thí nghiệm
#   bash /project/cluster/scripts/benchmark.sh E3,E4       # nhiều thí nghiệm
#   bash /project/cluster/scripts/benchmark.sh all
#   REPEATS=1 bash /project/cluster/scripts/benchmark.sh E1   # chạy thử 1 lần thay vì 3
#
#   E1  Scalability theo kích thước dữ liệu: 1, 3, 6, 12, 18 tháng      (job: etl, q2a, q5a; 3 worker)
#   E2  Speedup theo số node tính toán: 3, 2, 1 NodeManager           (job: etl, q2a, q5a; 6 tháng)
#   E3  Combiner bật / tắt                                              (job: q2a, q5a; 6 tháng)
#   E4  Số reducer 1, 2, 4, 8                                           (job: q5a; 6 tháng)
#   E5  Nén output của map (Snappy) bật / tắt, combiner tắt             (job: q5a; 6 tháng)
#   E6  Kích thước block HDFS 64, 128, 256 MB                           (job: q2a; 6 tháng)
#
# Yêu cầu: đã chạy run_all.sh (bước etl) để có /taxi/clean.
# Kết quả: /project/results/benchmark/benchmark.csv (mỗi lần chạy một dòng, kèm các counter của Hadoop)
#          /project/results/benchmark/logs/        (log đầy đủ của từng lần chạy)
# =============================================================================
set -uo pipefail

EXPS=${1:-all}
REPEATS=${REPEATS:-3}
JAR=/project/mapreduce/target/taxi-analytics.jar
ROOT=/taxi
BENCH=/taxi/bench
OUT=${BENCH_OUT:-/project/results/benchmark}   # đổi được để chạy thử mà không lẫn với số liệu thật
LOGS=$OUT/logs
CSV=$OUT/benchmark.csv
EXCLUDE=/data/yarn-exclude.txt
mkdir -p "$LOGS"
[[ -f "$CSV" ]] || echo "experiment,variant,job,repeat,seconds,status,active_nodes,launched_maps,launched_reduces,map_input_records,map_output_records,map_output_bytes,shuffle_bytes,cpu_ms,gc_ms,hdfs_bytes_read,finished_at" > "$CSV"

MONTHS=(2025-01 2025-02 2025-03 2025-04 2025-05 2025-06 2025-07 2025-08 2025-09 2025-10 2025-11 2025-12
        2026-01 2026-02 2026-03 2026-04 2026-05 2026-06)

# Danh sách đường dẫn của n tháng đầu tiên: paths <n> <raw|clean>
paths() {
  local n=$1 kind=$2 out="" i
  for ((i = 0; i < n; i++)); do out+="$ROOT/$kind/${MONTHS[$i]},"; done
  echo "${out%,}"
}

wanted() { [[ "$EXPS" == "all" || ",$EXPS," == *",$1,"* ]]; }

counter() { grep -m1 -oE "$1=[0-9]+" "$2" | grep -oE '[0-9]+$' || echo ""; }

# Đếm theo TÊN MÁY: sau khi container khởi động lại, ResourceManager còn giữ mục cũ (host:port cũ)
# ở trạng thái RUNNING khoảng 10 phút, nếu đếm từng dòng sẽ bị thừa.
active_nodes() { yarn node -list 2>/dev/null | awk '/RUNNING/ { split($1, a, ":"); print a[1] }' | sort -u | wc -l; }

# measure <experiment> <variant> <job> [-D...] <tham số job...>
# Job được nhận diện qua tên ngắn (etl, q2a, q5a): đầu vào/ra được truyền đầy đủ trong tham số.
measure() {
  local exp=$1 variant=$2 job=$3; shift 3
  local r
  for ((r = 1; r <= REPEATS; r++)); do
    local log="$LOGS/${exp}_${variant}_${job}_r${r}.log"
    hdfs dfs -rm -r -f -skipTrash "$BENCH/out" >/dev/null 2>&1
    local t0 status=OK
    t0=$(date +%s%N)
    hadoop jar "$JAR" "$job" "$@" > "$log" 2>&1 || status=FAILED
    local ms secs
    ms=$(( ($(date +%s%N) - t0) / 1000000 ))
    secs=$(printf '%d.%d' $((ms / 1000)) $(((ms % 1000) / 100)))
    printf '%s,%s,%s,%d,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s\n' \
      "$exp" "$variant" "$job" "$r" "$secs" "$status" "$(active_nodes)" \
      "$(counter 'Launched map tasks' "$log")" "$(counter 'Launched reduce tasks' "$log")" \
      "$(counter 'Map input records' "$log")" "$(counter 'Map output records' "$log")" \
      "$(counter 'Map output bytes' "$log")" "$(counter 'Reduce shuffle bytes' "$log")" \
      "$(counter 'CPU time spent \(ms\)' "$log")" "$(counter 'GC time elapsed \(ms\)' "$log")" \
      "$(counter 'HDFS: Number of bytes read' "$log")" "$(date '+%F %T')" >> "$CSV"
    printf '  %-3s %-10s %-4s lần %d: %6.1f s  %s\n' "$exp" "$variant" "$job" "$r" "$secs" "$status"
  done
}

# Đặt số NodeManager hoạt động bằng cách loại worker khỏi YARN (DataNode vẫn chạy).
set_nodes() {
  local want=$1 i
  : > "$EXCLUDE"
  for ((i = 3; i > want; i--)); do echo "worker$i" >> "$EXCLUDE"; done
  yarn rmadmin -refreshNodes >/dev/null 2>&1
  # Worker được cho phép lại sẽ tự khởi động NodeManager trong ≤ 20 giây (start_worker.sh)
  for ((i = 0; i < 60; i++)); do
    [[ "$(active_nodes)" == "$want" ]] && { echo "  -> $want NodeManager đang hoạt động"; return 0; }
    sleep 5
  done
  echo "  !! Không đạt $want node sau 5 phút (hiện có $(active_nodes))" >&2
  return 1
}

SIX_CLEAN=$(paths 6 clean)
SIX_RAW=$(paths 6 raw)
REF=$ROOT/ref/taxi_zone_lookup.csv
hdfs dfs -mkdir -p "$BENCH"

if wanted E1; then
  echo "== E1: scalability theo kích thước dữ liệu =="
  for n in 1 3 6 12 18; do
    measure E1 "${n}m" etl "$(paths "$n" raw)" "$BENCH/out" "$REF"
    measure E1 "${n}m" q2a "$(paths "$n" clean)" "$BENCH/out"
    measure E1 "${n}m" q5a "$(paths "$n" clean)" "$BENCH/out"
  done
fi

if wanted E2; then
  echo "== E2: speedup theo số node =="
  trap 'set_nodes 3' EXIT
  for nodes in 3 2 1; do
    set_nodes "$nodes" || continue
    measure E2 "${nodes}node" etl "$SIX_RAW" "$BENCH/out" "$REF"
    measure E2 "${nodes}node" q2a "$SIX_CLEAN" "$BENCH/out"
    measure E2 "${nodes}node" q5a "$SIX_CLEAN" "$BENCH/out"
  done
  set_nodes 3
  trap - EXIT
fi

if wanted E3; then
  echo "== E3: combiner bật/tắt =="
  for c in true false; do
    v=$([[ $c == true ]] && echo combiner_on || echo combiner_off)
    measure E3 "$v" q2a -Dtaxi.combiner=$c "$SIX_CLEAN" "$BENCH/out"
    measure E3 "$v" q5a -Dtaxi.combiner=$c "$SIX_CLEAN" "$BENCH/out"
  done
fi

if wanted E4; then
  echo "== E4: số reducer =="
  for r in 1 2 4 8; do
    measure E4 "${r}reducer" q5a -Dmapreduce.job.reduces=$r "$SIX_CLEAN" "$BENCH/out"
  done
fi

if wanted E5; then
  echo "== E5: nén output của map =="
  for z in false true; do
    v=$([[ $z == true ]] && echo snappy || echo no_compress)
    measure E5 "$v" q5a -Dtaxi.combiner=false -Dmapreduce.map.output.compress=$z \
      -Dmapreduce.map.output.compress.codec=org.apache.hadoop.io.compress.SnappyCodec "$SIX_CLEAN" "$BENCH/out"
  done
fi

if wanted E6; then
  echo "== E6: kích thước block HDFS =="
  for mb in 64 128 256; do
    dest=$BENCH/block_${mb}m
    if ! hdfs dfs -test -d "$dest"; then
      echo "  chép 6 tháng dữ liệu sạch với block ${mb} MB..."
      hdfs dfs -mkdir -p "$dest"
      for m in "${MONTHS[@]:0:6}"; do
        hdfs dfs -D dfs.blocksize=$((mb * 1048576)) -cp "$ROOT/clean/$m" "$dest/"
      done
    fi
    measure E6 "${mb}MB" q2a "$dest/*" "$BENCH/out"
    hdfs dfs -rm -r -f -skipTrash "$dest" >/dev/null
  done
fi

hdfs dfs -rm -r -f -skipTrash "$BENCH/out" >/dev/null 2>&1
echo "Xong. Kết quả: Project/results/benchmark/benchmark.csv"
