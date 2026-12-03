# Bước 2: chuyển data/raw/*.parquet sang data/csv/*.csv (21 cột cố định) và tạo data/sample/ để chạy thử.
#   .\scripts\02_convert_to_csv.ps1           # chỉ chuyển file còn thiếu
#   .\scripts\02_convert_to_csv.ps1 -Force    # chuyển lại tất cả
param([switch]$Force)
. "$PSScriptRoot\_common.ps1"
$extra = @("--sample", "20000")
if ($Force) { $extra += "--force" }
& $Python (Join-Path $ProjectRoot "analysis\convert_to_csv.py") @extra
