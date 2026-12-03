# Bước 7: gộp kết quả trên HDFS thành file .tsv trong results/full (hoặc results/sample).
param([switch]$Sample)
. "$PSScriptRoot\_common.ps1"
Invoke-InMaster "fetch_results.sh" @($(if ($Sample) { "sample" } else { "full" }))
