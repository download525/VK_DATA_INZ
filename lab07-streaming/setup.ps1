$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
New-Item -ItemType Directory -Force work/frida/onnx, logs, results | Out-Null
function Get-LabFile($Url, $Path) {
    if (!(Test-Path $Path)) {
        curl.exe -fsSL --retry 3 $Url -o "$Path.tmp"
        if ($LASTEXITCODE) { throw "Download failed: $Path" }
        Move-Item -LiteralPath "$Path.tmp" -Destination $Path
    }
}
Get-LabFile 'https://www.kaggle.com/api/v1/datasets/download/vyacheslavpanteleev1/hhru-it-vacancies-from-20211025-to-20211202' 'work/hh.zip'
foreach ($file in 'tokenizer.json','decisions_config.json','config.json','tokenizer_config.json','onnx/model_int8_pertoken.onnx') {
    Get-LabFile "https://huggingface.co/ai-forever/FRIDA-Decisions/resolve/main/$file" "work/frida/$file"
}
docker compose up -d
for ($i = 0; $i -lt 30; $i++) {
    docker compose exec -T kafka kafka-topics --bootstrap-server kafka:9092 --list 2>$null
    if ($LASTEXITCODE -eq 0) { break }
    Start-Sleep -Seconds 2
}
foreach ($topic in 'vacancies','answers') {
    docker compose exec -T kafka kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists --topic $topic --partitions 1 --replication-factor 1
    if ($LASTEXITCODE) { throw "Topic creation failed: $topic" }
}
