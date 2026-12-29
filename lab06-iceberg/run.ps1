param([Parameter(Mandatory)][string]$Csv)

$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
$inputDir = Split-Path -Parent (Resolve-Path $Csv)
if ((Split-Path -Leaf $Csv) -ne 'jobs.csv') {throw 'Нужен файл jobs.csv из ДЗ 3'}
if (!$env:RUSTFS_ACCESS_KEY -or !$env:RUSTFS_SECRET_KEY) {throw 'Нужны ключи RustFS из ДЗ 2'}
New-Item -ItemType Directory -Force work,logs,results | Out-Null
docker start vk-ec4
docker build -t vk-iceberg:6 .
if ($LASTEXITCODE) {throw 'Ошибка сборки'}
$opts = @('--rm','--network','container:vk-ec4','-e','RUSTFS_ACCESS_KEY','-e','RUSTFS_SECRET_KEY',
    '-e','PYTHONUNBUFFERED=1','-e','SPARK_LOCAL_IP=127.0.0.1',
    '-v',"${PWD}:/lab",'-v',"${inputDir}:/input:ro",'-v',"${PWD}/../lab03-mapreduce/results:/hw3:ro")
docker run @opts vk-iceberg:6 > logs/pipeline.txt
if ($LASTEXITCODE) {throw 'Ошибка Spark'}
docker run @opts --entrypoint python3 vk-iceberg:6 archive.py
if ($LASTEXITCODE) {throw 'Ошибка архива'}
docker run --rm --network none -v "${PWD}:/lab:ro" --entrypoint python3 vk-iceberg:6 verify.py | Tee-Object logs/verify.txt
if ($LASTEXITCODE) {throw 'Ошибка сверки'}
