# Bước 9: kiểm chứng kết quả và vẽ toàn bộ biểu đồ vào report/figures/.
#   .\scripts\09_make_charts.ps1             # từ results/full
#   .\scripts\09_make_charts.ps1 -Sample     # từ results/sample
param([switch]$Sample)
. "$PSScriptRoot\_common.ps1"
$mode = $(if ($Sample) { "sample" } else { "full" })
& $Python (Join-Path $ProjectRoot "analysis\make_all.py") --mode $mode
