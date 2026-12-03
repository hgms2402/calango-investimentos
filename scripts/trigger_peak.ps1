# Dispara 5 execucoes simultaneas da DAG calango_marketplace_ingestion
# via REST API do Airflow, simulando pico de Black Friday (20s por task de captura).
param(
    [int]$Runs = 5,
    [int]$ProcessingSeconds = 20
)

$timestamp = Get-Date -Format "yyyyMMdd_HHmmss"
$pair = "airflow:airflow"
$bytes = [System.Text.Encoding]::ASCII.GetBytes($pair)
$base64 = [System.Convert]::ToBase64String($bytes)
$headers = @{
    Authorization  = "Basic $base64"
    "Content-Type" = "application/json"
}

Write-Host "Disparando $Runs execucoes simultaneas da DAG (processing_seconds=$ProcessingSeconds)..."

for ($i = 1; $i -le $Runs; $i++) {
    $runId = "blackfriday_peak_${timestamp}_run_${i}"
    $body = @{
        dag_run_id = $runId
        conf       = @{ processing_seconds = $ProcessingSeconds }
    } | ConvertTo-Json -Compress

    $resp = Invoke-RestMethod -Uri "http://localhost:8080/api/v1/dags/calango_marketplace_ingestion/dagRuns" `
        -Method Post -Headers $headers -Body $body
    Write-Host " -> Trigger [$i/$Runs]: run_id=$($resp.dag_run_id) | state=$($resp.state)"
}

Write-Host "Todas as $Runs execucoes foram disparadas!"
