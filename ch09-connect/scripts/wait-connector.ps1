param(
    [Parameter(Mandatory = $true)]
    [string] $Name
)

$base = $env:CONNECT
if (-not $base) {
    $base = "http://localhost:8083"
}

$deadline = (Get-Date).AddSeconds(80)
do {
    try {
        $status = Invoke-RestMethod "$base/connectors/$Name/status"
    } catch {
        Write-Output $_
        exit 1
    }
    $failed = @($status.tasks | Where-Object { $_.state -eq "FAILED" })
    if ($status.connector.state -eq "FAILED" -or $failed.Count -gt 0) {
        $status | ConvertTo-Json -Depth 6 | Write-Output
        docker logs --tail 80 kdg-single-connect
        exit 1
    }
    $pending = @($status.tasks | Where-Object { $_.state -ne "RUNNING" })
    if ($status.connector.state -eq "RUNNING" -and $status.tasks.Count -gt 0 -and $pending.Count -eq 0) {
        Write-Output "== $Name RUNNING =="
        $status | ConvertTo-Json -Depth 4 | Write-Output
        exit 0
    }
    Start-Sleep -Seconds 2
} while ((Get-Date) -lt $deadline)

Write-Output "connector $Name timeout"
exit 1
