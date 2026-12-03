#!/usr/bin/env bash
# =============================================================================
# Chạy TRONG container master: chạy toàn bộ chuỗi job MapReduce theo đúng thứ tự phụ thuộc.
#
#   bash /project/cluster/scripts/run_all.sh                 # dữ liệu đầy đủ, mọi bước
#   bash /project/cluster/scripts/run_all.sh sample          # dữ liệu mẫu
#   bash /project/cluster/scripts/run_all.sh full q3,q4      # chỉ chạy các bước bắt đầu bằng q3, q4
#
# Phạm vi dữ liệu:
#   MAIN = 01/2025–06/2026 (18 tháng): dùng cho Q1–Q5
#   ALL  = MAIN + 01–06/2024:           dùng cho Q6 (so sánh trước/sau khi áp phí tắc nghẽn)
#
# Thời gian từng bước được ghi vào /project/results/<full|sample>/timings.csv
# =============================================================================
set -euo pipefail

MODE=${1:-full}
STEPS=${2:-all}
if [[ "$MODE" == "sample" ]]; then ROOT=/taxi-sample; else ROOT=/taxi; fi

JAR=/project/mapreduce/target/taxi-analytics.jar
CLEAN=$ROOT/clean
RES=$ROOT/results
REF=$ROOT/ref
MAIN="$CLEAN/2025-*,$CLEAN/2026-*"
ALL="$CLEAN/20*"
LOCAL_OUT=/project/results/$MODE
mkdir -p "$LOCAL_OUT"
TIMINGS=$LOCAL_OUT/timings.csv
[[ -f "$TIMINGS" ]] || echo "step,seconds,status,finished_at" > "$TIMINGS"

# Có chạy bước này không? (STEPS=all hoặc danh sách tiền tố cách nhau bởi dấu phẩy)
wanted() {
  [[ "$STEPS" == "all" ]] && return 0
  local p
  IFS=',' read -ra parts <<< "$STEPS"
  for p in "${parts[@]}"; do [[ "$1" == "$p"* ]] && return 0; done
  return 1
}

# run <tên bước> <tham số cho hadoop jar ...>
run() {
  local step=$1; shift
  wanted "$step" || return 0
  echo
  echo "================================================================"
  echo " $step : $*"
  echo "================================================================"
  local t0=$(date +%s) status=OK
  hadoop jar "$JAR" "$@" || status=FAILED
  local secs=$(( $(date +%s) - t0 ))
  echo "$step,$secs,$status,$(date '+%F %T')" >> "$TIMINGS"
  echo ">>> $step: $status sau $secs giây"
  [[ "$status" == OK ]] || exit 1
}

# ---- Job 0: làm sạch ----
run etl   etl "$ROOT/raw" "$CLEAN" "$REF/taxi_zone_lookup.csv"

# ---- Q1: nhịp nhu cầu ----
run q1a   q1a "$MAIN" "$RES/q1a_hourly"
run q1b   q1b "$RES/q1a_hourly" "$RES/q1b_weekly_profile"
run q1c   q1c "$RES/q1a_hourly" "$RES/q1c_daily_anomaly"

# ---- Q2: hiệu quả kinh tế ----
run q2a   q2a "$MAIN" "$RES/q2a_zone_economics"
run q2b   q2b "$RES/q2a_zone_economics" "$RES/q2b_concentration"

# ---- Q3: tắc nghẽn ----
run q3a   q3a "$MAIN" "$RES/q3a_speed_profile"
run q3b   q3b "$MAIN" "$RES/q3b_travel_time"

# ---- Q4: hành vi tip ----
run q4a   q4a "$MAIN" "$RES/q4a_tip_distribution"
run q4b   q4b "$MAIN" "$RES/q4b_tip_factors"

# ---- Q5: luồng di chuyển ----
run q5a   q5a "$MAIN" "$RES/q5a_od_matrix"
run q5b   q5b -Dtaxi.topn=50 "$RES/q5a_od_matrix" "$RES/q5b_top_routes"
run q5b2  q5b -Dtaxi.topn=50 -Dtaxi.skipSameZone=true "$RES/q5a_od_matrix" "$RES/q5b_top_routes_inter"
run q5c   q5c -Dtaxi.topn=5 "$RES/q5a_od_matrix" "$RES/q5c_top_destinations"
run q5d   q5d "$MAIN" "$RES/q5d_net_flow"

# ---- Q6: phí tắc nghẽn CBD ----
run q6a   q6a "$MAIN" "$RES/q6a_cbd_fee_share" "$REF/cbd_zones.txt"
run q6b   q6b "$ALL" "$RES/q6b_period_stats" "$REF/cbd_zones.txt"
run q6c1  q6c -Dtaxi.base=2024H1 -Dtaxi.compare=2025H1 \
              "$RES/q6b_period_stats" "$REF/taxi_zone_lookup.csv" "$RES/q6c_change_2024H1_2025H1" "$REF/cbd_zones.txt"
run q6c2  q6c -Dtaxi.base=2025H1 -Dtaxi.compare=2026H1 \
              "$RES/q6b_period_stats" "$REF/taxi_zone_lookup.csv" "$RES/q6c_change_2025H1_2026H1" "$REF/cbd_zones.txt"

echo
echo "Hoàn tất. Thời gian từng bước: $TIMINGS"
echo "Kéo kết quả về máy: bash /project/cluster/scripts/fetch_results.sh $MODE"
