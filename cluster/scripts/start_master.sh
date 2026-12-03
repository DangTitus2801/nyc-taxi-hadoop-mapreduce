#!/usr/bin/env bash
# Chạy trong container master: khởi động NameNode, ResourceManager, JobHistory Server.
# (Image đã sinh file cấu hình từ hadoop.env và format NameNode lần đầu trước khi gọi script này.)
set -u
mkdir -p /data/tmp && touch /data/yarn-exclude.txt
hdfs --daemon start namenode
yarn --daemon start resourcemanager
mapred --daemon start historyserver

# Đợi HDFS thoát safe mode rồi tạo các thư mục làm việc
hdfs dfsadmin -safemode wait
hdfs dfs -mkdir -p /taxi/raw /taxi/clean /taxi/ref /taxi/results /tmp/logs /tmp/hadoop-yarn
hdfs dfs -chmod -R 1777 /tmp

echo "master đã sẵn sàng"
# Giữ container chạy và in log ra docker logs
exec tail -F /var/log/hadoop/*.out
