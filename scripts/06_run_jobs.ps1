# Bước 6: chạy chuỗi job MapReduce (Job 0 -> Q1 ... Q6).
#   .\scripts\06_run_jobs.ps1                    # tất cả, dữ liệu đầy đủ
#   .\scripts\06_run_jobs.ps1 -Sample            # tất cả, dữ liệu mẫu
#   .\scripts\06_run_jobs.ps1 -Steps "q3,q4"     # chỉ các bước bắt đầu bằng q3, q4
param([switch]$Sample, [string]$Steps = "all")
. "$PSScriptRoot\_common.ps1"
Invoke-InMaster "run_all.sh" @($(if ($Sample) { "sample" } else { "full" }), $Steps)
