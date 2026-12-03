# Bước 1: tạo môi trường Python riêng (.venv) và cài thư viện phân tích.
. "$PSScriptRoot\_common.ps1"
if (-not (Test-Path $Python)) { python -m venv (Join-Path $ProjectRoot ".venv") }
& $Python -m pip install --upgrade pip
& $Python -m pip install -r (Join-Path $ProjectRoot "analysis\requirements.txt")
