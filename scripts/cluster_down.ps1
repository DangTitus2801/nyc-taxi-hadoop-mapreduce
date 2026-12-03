# Tắt cụm Hadoop. Dữ liệu HDFS vẫn được giữ trong các volume Docker.
#   .\scripts\cluster_down.ps1          # tắt, giữ dữ liệu
#   .\scripts\cluster_down.ps1 -Wipe    # tắt và XÓA toàn bộ HDFS (phải nạp lại dữ liệu)
param([switch]$Wipe)
. "$PSScriptRoot\_common.ps1"
if ($Wipe) { docker compose -f $Compose down -v } else { docker compose -f $Compose down }
