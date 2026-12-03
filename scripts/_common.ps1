# Biến dùng chung cho các script (được dot-source: . "$PSScriptRoot\_common.ps1")
$ErrorActionPreference = "Stop"
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$ProjectRoot = Split-Path -Parent $PSScriptRoot
$Python      = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
$Compose     = Join-Path $ProjectRoot "cluster\docker-compose.yml"

# Chạy một script bash bên trong container master
function Invoke-InMaster([string]$Script, [string[]]$Arguments = @()) {
    docker exec master bash "/project/cluster/scripts/$Script" @Arguments
    if ($LASTEXITCODE -ne 0) { throw "Lỗi khi chạy $Script (mã $LASTEXITCODE)" }
}
