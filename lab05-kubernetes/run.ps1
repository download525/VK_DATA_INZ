param([Parameter(Mandatory)][string]$Csv, [string]$Kind = "kind")

$ErrorActionPreference = 'Stop'
$env:PYTHONUTF8 = '1'
New-Item -ItemType Directory -Force work | Out-Null
$env:KUBECONFIG = "$PWD/work/kubeconfig"
if (Test-Path $env:KUBECONFIG) { throw 'Для запуска нужен новый кластер vk-dz5' }
if (!$env:RUSTFS_ACCESS_KEY -or !$env:RUSTFS_SECRET_KEY) { throw 'Задайте ключи RustFS из ДЗ 2' }
& $Kind create cluster --name vk-dz5 --kubeconfig $env:KUBECONFIG --wait 120s
if ($LASTEXITCODE -or (kubectl config current-context) -ne 'kind-vk-dz5') { throw 'Проверьте кластер' }
kubectl create namespace dz5
kubectl config set-context --current --namespace=dz5
docker exec vk-dz5-control-plane mkdir -p /data/dz5
docker cp $Csv vk-dz5-control-plane:/data/dz5/jobs.csv
docker build -t vk-pairs:5 -f Dockerfile ..
docker tag rustfs/rustfs:latest vk-rustfs:1.1.0
python load_images.py
if ($LASTEXITCODE) { throw 'Не удалось загрузить образы' }

function Invoke-PairsJob([string]$Name, [string]$State = 'complete') {
    kubectl apply -f "manifests/$Name.yaml"
    kubectl wait "--for=condition=$State" job/$Name --timeout=120s
    if ($LASTEXITCODE) { throw $Name }
    kubectl get pods -l job-name=$Name
    kubectl logs -l job-name=$Name --prefix --tail=-1
}

Invoke-PairsJob oom failed
Invoke-PairsJob measure
Invoke-PairsJob single
$key = [guid]::NewGuid().ToString('N')
$secret = [guid]::NewGuid().ToString('N')
"RUSTFS_ACCESS_KEY=$key`nRUSTFS_SECRET_KEY=$secret" | Set-Content work/s3.env -Encoding ascii
kubectl create secret generic s3 --from-env-file=work/s3.env
kubectl apply -f manifests/rustfs.yaml
kubectl rollout status deployment/rustfs --timeout=120s
python migrate.py
if ($LASTEXITCODE) { throw 'Ошибка переноса' }
Invoke-PairsJob parts
Invoke-PairsJob reduce
Invoke-PairsJob parts-fit
Invoke-PairsJob reduce-fit

kubectl get nodes -o custom-columns='NODE:.metadata.name,CPU:.status.allocatable.cpu'
kubectl describe node | Select-String 'Allocated resources:' -Context 0,5
kubectl apply -f manifests/priorities.yaml
kubectl apply -f manifests/low.yaml
kubectl wait --for=condition=Ready pod/low --timeout=30s
kubectl apply -f manifests/wait.yaml
Start-Sleep 3
kubectl get pods low waiting
kubectl describe pod waiting | Select-String 'Insufficient cpu'
kubectl delete pod waiting
kubectl apply -f manifests/high.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded pod/high --timeout=45s
kubectl get pods
kubectl get events --sort-by=.metadata.creationTimestamp | Select-String 'low|waiting|high'
kubectl logs high
kubectl apply -f manifests/quota.yaml
Start-Sleep 2
kubectl create -f manifests/first.yaml
kubectl wait -n dz5-quota --for=condition=Ready pod/first --timeout=25s
kubectl describe quota -n dz5-quota
kubectl create -f manifests/second.yaml
if (!$LASTEXITCODE) { throw 'Квота не сработала' }
kubectl get pods -n dz5-quota
kubectl delete pod first -n dz5-quota
Start-Sleep 2
kubectl create -f manifests/second.yaml
kubectl wait -n dz5-quota --for=jsonpath='{.status.phase}'=Succeeded pod/second --timeout=30s
kubectl get pods -n dz5-quota
kubectl logs -n dz5-quota second
