Write-Host "`n=== DEMO 2: REAL-TIME FRAUD DETECTION (Redis Sliding-Window Velocity + High-Value Spike) ===" -ForegroundColor Cyan

Write-Host "1. Firing 4 rapid withdrawals on acc-vip within 3 seconds (triggers VELOCITY_SPIKE > 3 in 10s)..." -ForegroundColor Yellow
for ($i = 1; $i -le 4; $i++) {
    $body = @{
        account_id   = "acc-vip"
        type         = "withdraw"
        amount_cents = 15000
        merchant     = "ATM-Terminal-$i"
    } | ConvertTo-Json
    Invoke-RestMethod -Method Post -Uri "http://localhost:8201/api/transactions" -ContentType "application/json" -Body $body | Out-Null
}

Write-Host "2. Firing 1 high-value transfer of `$7,500 on acc-vip (triggers HIGH_VALUE_SPIKE >= `$5,000)..." -ForegroundColor Yellow
$bigBody = @{
    account_id   = "acc-vip"
    type         = "withdraw"
    amount_cents = 750000
    merchant     = "Wire-Offshore"
} | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri "http://localhost:8201/api/transactions" -ContentType "application/json" -Body $bigBody | Out-Null

Start-Sleep -Seconds 5

$alerts = (Invoke-WebRequest "http://localhost:8202/api/alerts" -UseBasicParsing).Content | ConvertFrom-Json
Write-Host "3. Real-Time Fraud Alerts Detected by fraud-group (and emitted to fraud.alerts topic):" -ForegroundColor Green
$alerts | Select-Object -First 5 | Format-Table id, account_id, rule, severity, details -AutoSize
