param(
    [string]$StoreForwardDir = "",
    [string]$Psql = "psql",
    [string[]]$Assets = @("DEMO01", "DEMO02", "DEMO03", "DEMO04"),
    [string]$InfluxTable = "device_telemetry_v2",
    [int]$PollSeconds = 2,
    [string]$SpringUrl = "http://127.0.0.1:8080",
    [string]$MqttHost = "127.0.0.1",
    [int]$MqttPort = 1883
)

$ErrorActionPreference = "Stop"

function Get-EnvOrDefault([string]$name, [string]$defaultVal) {
    $val = [Environment]::GetEnvironmentVariable($name)
    if ([string]::IsNullOrWhiteSpace($val)) {
        return $defaultVal
    }
    return $val
}

$DbUrl = Get-EnvOrDefault "DB_URL" "jdbc:postgresql://127.0.0.1:5432/kepware_alerts"
$DbUser = Get-EnvOrDefault "DB_USERNAME" "postgres"
$DbPass = Get-EnvOrDefault "DB_PASSWORD" "replace-with-db-password"
$InfluxHost = (Get-EnvOrDefault "INFLUXDB3_HOST" "http://127.0.0.1:8181").TrimEnd('/')
$InfluxToken = Get-EnvOrDefault "INFLUXDB3_TOKEN" ""
$InfluxDb = Get-EnvOrDefault "INFLUXDB3_DATABASE" "kepware_telemetry"

$DbHost = "127.0.0.1"
$DbPort = "5432"
$DbName = "kepware_alerts"
if ($DbUrl -match '^jdbc:postgresql://([^:/]+)(?::(\d+))?/([^?]+)') {
    $DbHost = $Matches[1]
    if ($Matches[2]) { $DbPort = $Matches[2] }
    $DbName = $Matches[3]
}

$DemoLogsDir = Join-Path (Get-Location) "demo-logs"
if (-not (Test-Path $DemoLogsDir)) {
    New-Item -ItemType Directory -Path $DemoLogsDir | Out-Null
}
$LogFile = Join-Path $DemoLogsDir ("watch-" + (Get-Date -Format "yyyyMMdd-HHmmss") + ".log")

function Write-WatchLog([string]$Text, [string]$Color = "Gray") {
    Write-Host $Text -ForegroundColor $Color
    Add-Content -Path $LogFile -Value $Text -Encoding UTF8
}

function Test-MqttUp {
    $tcp = New-Object System.Net.Sockets.TcpClient
    try {
        $iar = $tcp.BeginConnect($MqttHost, $MqttPort, $null, $null)
        $wait = $iar.AsyncWaitHandle.WaitOne(1000, $false)
        if (-not $wait) {
            return $false
        }
        $tcp.EndConnect($iar)
        return $true
    } catch {
        return $false
    } finally {
        $tcp.Close()
    }
}

function Get-SpringLiveSeq {
    $result = @{ Up = $false; Seq = @{} }
    try {
        $resp = Invoke-RestMethod -Uri ($SpringUrl.TrimEnd('/') + "/api/telemetry/snapshots") -Method Get -TimeoutSec 2
        $result.Up = $true
        if ($resp) {
            foreach ($snap in $resp) {
                $ch = [string]$snap.channel
                if ($snap.tags -and ($null -ne $snap.tags.seq)) {
                    $result.Seq[$ch] = [long]$snap.tags.seq
                }
            }
        }
    } catch {
        $result.Up = $false
    }
    return $result
}

function Invoke-PsqlQuery([string]$Sql) {
    $prevPass = $env:PGPASSWORD
    $env:PGPASSWORD = $DbPass
    try {
        $out = & $Psql -h $DbHost -p $DbPort -U $DbUser -d $DbName -t -A -F "|" -c $Sql 2>$null
        if ($LASTEXITCODE -ne 0) {
            return $null
        }
        return $out
    } catch {
        return $null
    } finally {
        $env:PGPASSWORD = $prevPass
    }
}

function Get-PostgresStatus {
    $result = @{ Up = $false; Pending = -1L; Seq = @{} }
    $pendingOut = Invoke-PsqlQuery "SELECT COUNT(*) FROM telemetry_landing WHERE ingested_at IS NULL;"
    if ($null -eq $pendingOut) {
        return $result
    }
    $result.Up = $true
    $firstLine = ($pendingOut | Where-Object { -not [string]::IsNullOrWhiteSpace($_) } | Select-Object -First 1)
    if ($firstLine -match '^\d+$') {
        $result.Pending = [long]$firstLine
    } else {
        $result.Pending = 0L
    }

    $seqOut = Invoke-PsqlQuery "SELECT split_part(item_id, '.', 1), MAX(num_value::bigint) FROM telemetry_landing WHERE item_id LIKE '%.Monitored.seq' AND num_value IS NOT NULL GROUP BY 1;"
    if ($seqOut) {
        foreach ($line in $seqOut) {
            if ($line -match '^([^|]+)\|(-?\d+)$') {
                $result.Seq[$Matches[1].Trim()] = [long]$Matches[2]
            }
        }
    }
    return $result
}

function Invoke-InfluxSql([string]$Sql) {
    $headers = @{ "Content-Type" = "application/json" }
    if (-not [string]::IsNullOrWhiteSpace($InfluxToken)) {
        $headers["Authorization"] = "Bearer $InfluxToken"
    }
    $body = @{ db = $InfluxDb; q = $Sql } | ConvertTo-Json -Compress
    try {
        return Invoke-RestMethod -Uri "$InfluxHost/api/v3/query_sql" -Method Post -Headers $headers -Body $body -TimeoutSec 3
    } catch {
        return $null
    }
}

function Get-InfluxStatus {
    $result = @{ Up = $false; Seq = @{} }
    $headers = @{}
    if (-not [string]::IsNullOrWhiteSpace($InfluxToken)) {
        $headers["Authorization"] = "Bearer $InfluxToken"
    }
    try {
        $ping = Invoke-WebRequest -Uri "$InfluxHost/health" -Headers $headers -Method Get -TimeoutSec 2 -UseBasicParsing
        if ($ping.StatusCode -ge 200 -and $ping.StatusCode -lt 500) {
            $result.Up = $true
        }
    } catch {
        $result.Up = $false
        return $result
    }

    $rows = Invoke-InfluxSql "SELECT channel, MAX(seq) AS max_seq FROM `"$InfluxTable`" GROUP BY channel"
    if ($rows) {
        foreach ($row in $rows) {
            if ($row.channel -and ($null -ne $row.max_seq)) {
                $result.Seq[[string]$row.channel] = [long]$row.max_seq
            }
        }
    }
    return $result
}

function Get-StoreForwardKb {
    if ([string]::IsNullOrWhiteSpace($StoreForwardDir) -or -not (Test-Path $StoreForwardDir)) {
        return $null
    }
    try {
        $bytes = (Get-ChildItem -Path $StoreForwardDir -Recurse -File -ErrorAction SilentlyContinue | Measure-Object -Property Length -Sum).Sum
        if ($null -eq $bytes) { return 0 }
        return [math]::Round(($bytes / 1KB), 0)
    } catch {
        return $null
    }
}

function Format-SeqMap([hashtable]$Map) {
    $parts = @()
    foreach ($a in $Assets) {
        $v = if ($Map.ContainsKey($a)) { [string]$Map[$a] } else { "-" }
        $parts += "$a=$v"
    }
    return ($parts -join " ")
}

function Verify-OutageRecovery([hashtable]$StartSeqMap, [hashtable]$EndSeqMap) {
    foreach ($asset in $Assets) {
        if (-not $StartSeqMap.ContainsKey($asset) -or -not $EndSeqMap.ContainsKey($asset)) {
            continue
        }
        $fromSeq = [long]$StartSeqMap[$asset] + 1
        $toSeq = [long]$EndSeqMap[$asset]
        if ($toSeq -lt $fromSeq) {
            continue
        }
        $expectedCount = $toSeq - $fromSeq + 1

        $pgRows = Invoke-PsqlQuery "SELECT DISTINCT num_value::bigint FROM telemetry_landing WHERE item_id = '$asset.$asset.Monitored.seq' AND num_value BETWEEN $fromSeq AND $toSeq ORDER BY 1;"
        $pgSet = New-Object 'System.Collections.Generic.HashSet[long]'
        if ($pgRows) {
            foreach ($r in $pgRows) {
                if ($r -match '^\d+$') { [void]$pgSet.Add([long]$r) }
            }
        }

        $influxRows = Invoke-InfluxSql "SELECT DISTINCT CAST(seq AS BIGINT) AS seq FROM `"$InfluxTable`" WHERE channel = '$asset' AND seq >= $fromSeq AND seq <= $toSeq ORDER BY seq"
        $influxSet = New-Object 'System.Collections.Generic.HashSet[long]'
        if ($influxRows) {
            foreach ($r in $influxRows) {
                if ($null -ne $r.seq) { [void]$influxSet.Add([long]$r.seq) }
            }
        }

        $missing = @()
        for ($s = $fromSeq; $s -le $toSeq; $s++) {
            if (-not $influxSet.Contains($s) -or -not $pgSet.Contains($s)) {
                $missing += $s
            }
        }

        if ($missing.Count -eq 0) {
            Write-WatchLog ("          [OK] RECOVERED {0} {1}..{2}: postgres {3}/{4}  influx {5}/{4}" -f $asset, $fromSeq, $toSeq, $pgSet.Count, $expectedCount, $influxSet.Count) "Green"
        } else {
            $preview = ($missing | Select-Object -First 15) -join ","
            if ($missing.Count -gt 15) { $preview += ",..." }
            Write-WatchLog ("          [FAIL] MISSING {0} seq {1}" -f $asset, $preview) "Red"
        }
    }
}

Write-WatchLog ("=== Demo Watcher started at {0} | Assets={1} | InfluxTable={2} | Log={3} ===" -f (Get-Date -Format "HH:mm:ss"), ($Assets -join ","), $InfluxTable, $LogFile) "Cyan"

$prevState = @{ MQTT = $null; SPRING = $null; PG = $null; INFLUX = $null }
$lastKnownSeq = @{}
$pendingRecovery = $null
$firstPrint = $true
$lastProgressTick = Get-Date

while ($true) {
    $nowStr = Get-Date -Format "HH:mm:ss"
    $mqttUp = Test-MqttUp
    $springStatus = Get-SpringLiveSeq
    $pgStatus = Get-PostgresStatus
    $influxStatus = Get-InfluxStatus
    $sfKb = Get-StoreForwardKb

    foreach ($a in $Assets) {
        if ($pgStatus.Seq.ContainsKey($a)) {
            $lastKnownSeq[$a] = $pgStatus.Seq[$a]
        } elseif ($influxStatus.Seq.ContainsKey($a) -and -not $lastKnownSeq.ContainsKey($a)) {
            $lastKnownSeq[$a] = $influxStatus.Seq[$a]
        }
    }

    $currState = @{
        MQTT   = $mqttUp
        SPRING = $springStatus.Up
        PG     = $pgStatus.Up
        INFLUX = $influxStatus.Up
    }

    $sfText = if ($null -eq $sfKb) { "S&F ?" } else { "S&F $sfKb KB" }
    $pendText = if ($pgStatus.Up) { "pending $($pgStatus.Pending)" } else { "pending ?" }

    $anyChanged = $firstPrint
    foreach ($k in @("MQTT", "SPRING", "PG", "INFLUX")) {
        if ($prevState[$k] -ne $currState[$k]) {
            $anyChanged = $true
            if ($prevState[$k] -eq $true -and $currState[$k] -eq $false) {
                try { [console]::beep(800, 300) } catch {}
                $snapStart = @{}
                foreach ($a in $Assets) {
                    if ($lastKnownSeq.ContainsKey($a)) { $snapStart[$a] = $lastKnownSeq[$a] }
                }
                if ($null -eq $pendingRecovery) {
                    $pendingRecovery = @{ Part = $k; StartSeq = $snapStart; EndSeq = $null; DownAt = (Get-Date) }
                }
                Write-WatchLog ("{0}  !!! {1} DOWN   at seq {2}" -f $nowStr, $k, (Format-SeqMap $snapStart)) "Red"
            } elseif ($prevState[$k] -eq $false -and $currState[$k] -eq $true) {
                $snapEnd = @{}
                foreach ($a in $Assets) {
                    if ($springStatus.Seq.ContainsKey($a)) {
                        $snapEnd[$a] = $springStatus.Seq[$a]
                    } elseif ($pgStatus.Seq.ContainsKey($a)) {
                        $snapEnd[$a] = $pgStatus.Seq[$a]
                    }
                }
                if ($null -ne $pendingRecovery -and $pendingRecovery.Part -eq $k) {
                    $pendingRecovery.EndSeq = $snapEnd
                }
                Write-WatchLog ("{0}  +++ {1} UP     at seq {2}" -f $nowStr, $k, (Format-SeqMap $snapEnd)) "Yellow"
            }
        }
        $prevState[$k] = $currState[$k]
    }

    if ($anyChanged) {
        $mqttTxt = if ($mqttUp) { "MQTT UP" } else { "MQTT DOWN" }
        $sprTxt  = if ($springStatus.Up) { "SPRING UP" } else { "SPRING DOWN" }
        $pgTxt   = if ($pgStatus.Up) { "PG UP" } else { "PG DOWN" }
        $infTxt  = if ($influxStatus.Up) { "INFLUX UP" } else { "INFLUX DOWN" }
        Write-WatchLog ("{0}  {1}   {2}   {3}   {4}   {5}   {6}" -f $nowStr, $mqttTxt, $sprTxt, $pgTxt, $infTxt, $sfText, $pendText) "White"
        Write-WatchLog ("          seq     live      postgres  influx") "DarkGray"
        foreach ($a in $Assets) {
            $l = if ($springStatus.Seq.ContainsKey($a)) { $springStatus.Seq[$a] } else { "-" }
            $p = if ($pgStatus.Seq.ContainsKey($a)) { $pgStatus.Seq[$a] } else { "-" }
            $i = if ($influxStatus.Seq.ContainsKey($a)) { $influxStatus.Seq[$a] } else { "-" }
            Write-WatchLog ("          {0,-8}{1,-10}{2,-10}{3}" -f $a, $l, $p, $i) "Gray"
        }
        $firstPrint = $false
        $lastProgressTick = Get-Date
    } elseif (((Get-Date) - $lastProgressTick).TotalSeconds -ge 10) {
        $firstAsset = $Assets[0]
        $l = if ($springStatus.Seq.ContainsKey($firstAsset)) { $springStatus.Seq[$firstAsset] } else { "-" }
        $p = if ($pgStatus.Seq.ContainsKey($firstAsset)) { $pgStatus.Seq[$firstAsset] } else { "-" }
        $i = if ($influxStatus.Seq.ContainsKey($firstAsset)) { $influxStatus.Seq[$firstAsset] } else { "-" }
        Write-WatchLog ("{0}  ... {1}   {2}   {3} live {4}   postgres {5}   influx {6}" -f $nowStr, $sfText, $pendText, $firstAsset, $l, $p, $i) "DarkGray"
        $lastProgressTick = Get-Date
    }

    if ($null -ne $pendingRecovery -and $pgStatus.Up -and $influxStatus.Up -and $springStatus.Up -and $pgStatus.Pending -eq 0 -and (($null -eq $sfKb) -or ($sfKb -eq 0))) {
        if ($null -eq $pendingRecovery.EndSeq -or $pendingRecovery.EndSeq.Count -eq 0) {
            $pendingRecovery.EndSeq = $pgStatus.Seq.Clone()
        } else {
            foreach ($a in $Assets) {
                if ($pgStatus.Seq.ContainsKey($a) -and (-not $pendingRecovery.EndSeq.ContainsKey($a) -or $pgStatus.Seq[$a] -gt $pendingRecovery.EndSeq[$a])) {
                    $pendingRecovery.EndSeq[$a] = $pgStatus.Seq[$a]
                }
            }
        }
        Verify-OutageRecovery $pendingRecovery.StartSeq $pendingRecovery.EndSeq
        $pendingRecovery = $null
    }

    Start-Sleep -Seconds $PollSeconds
}
