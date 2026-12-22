# Run the SQL statements in a file against Athena and print each result.
# Usage: .\scripts\athena_query.ps1 sql\checks.sql
param(
    [Parameter(Mandatory = $true)][string]$File,
    [string]$AwsProfile = "drive-pipeline",
    [string]$WorkGroup = "drive-pipeline",
    [string]$Database = "drive_pipeline"
)

$ErrorActionPreference = "Stop"

# Statements are separated by ';'. Comment lines are removed first.
$sql = (Get-Content $File | Where-Object { $_ -notmatch '^\s*--' }) -join "`n"
$statements = $sql -split ';' | ForEach-Object { $_.Trim() } | Where-Object { $_ }

foreach ($query in $statements) {
    Write-Host "`n>>> $query" -ForegroundColor Cyan

    $id = aws athena start-query-execution --profile $AwsProfile `
        --work-group $WorkGroup `
        --query-execution-context "Database=$Database" `
        --query-string $query `
        --query QueryExecutionId --output text

    # Poll until the query leaves the QUEUED/RUNNING states
    do {
        Start-Sleep -Seconds 1
        $exec = aws athena get-query-execution --profile $AwsProfile `
            --query-execution-id $id --output json | ConvertFrom-Json
        $state = $exec.QueryExecution.Status.State
    } while ($state -in @("QUEUED", "RUNNING"))

    if ($state -ne "SUCCEEDED") {
        Write-Host "$state : $($exec.QueryExecution.Status.StateChangeReason)" -ForegroundColor Red
        continue
    }

    # First row of the result set is the header
    $result = aws athena get-query-results --profile $AwsProfile `
        --query-execution-id $id --output json | ConvertFrom-Json
    $rows = $result.ResultSet.Rows
    $header = @($rows[0].Data | ForEach-Object { $_.VarCharValue })
    $rows | Select-Object -Skip 1 | ForEach-Object {
        $values = @($_.Data | ForEach-Object { $_.VarCharValue })
        $obj = [ordered]@{}
        for ($i = 0; $i -lt $header.Count; $i++) { $obj[$header[$i]] = $values[$i] }
        [pscustomobject]$obj
    } | Format-Table -AutoSize | Out-String | Write-Host

    $stats = $exec.QueryExecution.Statistics
    Write-Host ("scanned: {0:N0} bytes | engine time: {1} ms" -f `
        $stats.DataScannedInBytes, $stats.EngineExecutionTimeInMillis) -ForegroundColor DarkGray
}
