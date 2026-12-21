Write-Host "`n=== DEMO 1: ORDERED HIGH-THROUGHPUT BURST (100 Keyed Txns across 5 Accounts -> Batch Ledger Projection) ===" -ForegroundColor Cyan

$body = @{ count = 100; accounts = 5 } | ConvertTo-Json
$res  = Invoke-RestMethod -Method Post -Uri "http://localhost:8201/api/transactions/burst" -ContentType "application/json" -Body $body
Write-Host "1. Ingested $($res.ingested) keyed transactions (batch=$($res.batch_id)) via Transactional Outbox" -ForegroundColor Yellow

Start-Sleep -Seconds 5

$ledgers = (Invoke-WebRequest "http://localhost:8203/api/ledgers" -UseBasicParsing).Content | ConvertFrom-Json
Write-Host "2. Live Account Ledgers after Kafka LZ4 Batch Ingestion + Bulk MySQL Upsert:" -ForegroundColor Green
$ledgers | Format-Table account_id, balance_cents, tx_count, last_offset -AutoSize
