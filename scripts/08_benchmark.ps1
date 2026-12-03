# Bước 8: thí nghiệm hiệu năng (E1..E6), kết quả ghi vào results/benchmark/benchmark.csv.
#   .\scripts\08_benchmark.ps1 -Experiments E1
#   .\scripts\08_benchmark.ps1 -Experiments "E3,E4" -Repeats 1
#   .\scripts\08_benchmark.ps1 -Experiments all
param([string]$Experiments = "all", [int]$Repeats = 3)
. "$PSScriptRoot\_common.ps1"
docker exec -e REPEATS=$Repeats master bash /project/cluster/scripts/benchmark.sh $Experiments
