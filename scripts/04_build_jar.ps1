# Bước 4: biên dịch mã Java, chạy unit test và đóng gói mapreduce/target/taxi-analytics.jar.
# Dùng image Maven trong Docker nên không cần cài Maven; thư viện tải về được giữ trong volume taxi-m2-cache.
. "$PSScriptRoot\_common.ps1"
$src = Join-Path $ProjectRoot "mapreduce"
docker run --rm -v "${src}:/src" -v taxi-m2-cache:/root/.m2 -w /src maven:3.9.9-eclipse-temurin-17 mvn -B -q package
if ($LASTEXITCODE -ne 0) { throw "Build thất bại" }
Get-Item (Join-Path $src "target\taxi-analytics.jar") | Select-Object Name, Length, LastWriteTime
