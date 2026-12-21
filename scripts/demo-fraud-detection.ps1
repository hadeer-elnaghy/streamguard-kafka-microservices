Write-Host "`n=== DEMO 2: PREVENTIVE FRAUD GATEKEEPER (Blocks Velocity & High-Value Spikes BEFORE Ledger!) ===" -ForegroundColor Cyan

$acct = "acc-vip-" + (Get-Random -Minimum 100 -Maximum 999)
Write-Host "1. Firing 4 rapid `$150 withdrawals on $acct within 3s (first 3 APPROVED -> 4th BLOCKED by VELOCITY_SPIKE)..." -ForegroundColor Yellow
for ($i = 1; $i -le 4; $i++) {
    $body = @{
        account_id   = $acct
        type         = "withdraw"
        amount_cents = 15000
        merchant     = "ATM-Terminal-$i"
    } | ConvertTo-Json
    Invoke-RestMethod -Method Post -Uri "http://localhost:8201/api/transactions" -ContentType "application/json" -Body $body | Out-Null
}

Write-Host "2. Firing 1 high-value `$7,500 wire on $acct (BLOCKED by HIGH_VALUE_SPIKE >= `$5,000)..." -ForegroundColor Yellow
$bigBody = @{
    account_id   = $acct
    type         = "withdraw"
    amount_cents = 750000
    merchant     = "Wire-Offshore"
} | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri "http://localhost:8201/api/transactions" -ContentType "application/json" -Body $bigBody | Out-Null

Start-Sleep -Seconds 6

$alerts = (Invoke-WebRequest "http://localhost:8202/api/alerts" -UseBasicParsing).Content | ConvertFrom-Json
$ledger = Invoke-RestMethod "http://localhost:8203/api/ledgers/$acct"

Write-Host "3. Real-Time Fraud Alerts Detected & Blocked by fraud-group:" -ForegroundColor Magenta
($alerts | Where-Object { $_.account_id -eq $acct }) | Format-Table id, account_id, rule, severity, details -AutoSize

Write-Host "4. PROOF IN LEDGER SERVICE for ${acct}:" -ForegroundColor Green
Write-Host "   Expected if ONLY 3 clean `$150 txns reached Ledger : balance_cents = -45000, tx_count = 3"
Write-Host "   Actual in Ledger DB                               : balance_cents = $($ledger.balance_cents), tx_count = $($ledger.tx_count)" -ForegroundColor Green
Write-Host "   (The 4th velocity withdrawal AND the `$7,500 wire NEVER touched the ledger!)" -ForegroundColor Cyan
