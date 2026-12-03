#!/usr/bin/env bash
# Chạy trong container worker: khởi động DataNode (lưu block HDFS) và NodeManager (chạy task YARN).
#
# Script đóng vai trò "giám sát": cứ 20 giây kiểm tra, tiến trình nào dừng thì khởi động lại.
# Cần cho thí nghiệm E2 (speedup theo số node): khi master loại một NodeManager khỏi cụm
# (yarn rmadmin -refreshNodes), NodeManager đó tự tắt; khi master cho phép lại, vòng lặp này
# khởi động nó và nó đăng ký lại với ResourceManager. DataNode không bị ảnh hưởng nên không mất block HDFS.
set -u
mkdir -p /data/datanode /data/yarn/local /data/yarn/logs
hdfs --daemon start datanode
yarn --daemon start nodemanager
echo "$(hostname) đã sẵn sàng"

# Lưu ý: "yarn --daemon status" trả về mã 0 cả khi tiến trình đã dừng, nên phải kiểm tra
# trực tiếp tiến trình Java (tham số -Dproc_<tên>) thay vì dựa vào mã trả về.
is_running() { pgrep -f -- "-Dproc_$1" >/dev/null 2>&1; }

while true; do
  sleep 20
  if ! is_running datanode; then
    echo "$(date '+%F %T') DataNode dừng, khởi động lại"
    hdfs --daemon start datanode
  fi
  if ! is_running nodemanager; then
    echo "$(date '+%F %T') NodeManager dừng, khởi động lại"
    yarn --daemon start nodemanager >/dev/null 2>&1
  fi
done
