# Bước 5: đưa CSV lên HDFS.
#   .\scripts\05_load_hdfs.ps1           # dữ liệu đầy đủ (~9 GB) -> /taxi
#   .\scripts\05_load_hdfs.ps1 -Sample   # dữ liệu mẫu           -> /taxi-sample
param([switch]$Sample)
. "$PSScriptRoot\_common.ps1"
Invoke-InMaster "load_hdfs.sh" @($(if ($Sample) { "sample" } else { "full" }))
