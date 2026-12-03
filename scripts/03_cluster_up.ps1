# Bước 3: khởi động cụm Hadoop (1 master + 3 worker) và đợi sẵn sàng.
. "$PSScriptRoot\_common.ps1"
docker compose -f $Compose up -d
Write-Host "Đợi master khởi động..."
for ($i = 0; $i -lt 60; $i++) {
    if ((docker logs master 2>&1 | Out-String) -match "master đã sẵn sàng") { break }
    Start-Sleep -Seconds 3
}
docker exec master hdfs dfsadmin -report 2>$null | Select-String "Live datanodes"
docker exec master yarn node -list 2>$null | Select-String "Total Nodes"
Write-Host ""
Write-Host "NameNode   : http://localhost:9870"
Write-Host "YARN       : http://localhost:8088"
Write-Host "JobHistory : http://localhost:19888"
