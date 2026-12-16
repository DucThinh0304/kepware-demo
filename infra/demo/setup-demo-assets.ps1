<#
.SYNOPSIS
  Creates the data-loss demo assets DEMO01..DEMO04 in Kepware through the Spring API, with every setting the
  demo needs. Safe to run again: existing items are left alone and the demo settings are re-applied.

.DESCRIPTION
  Needs Spring running with Kepware credentials (KEPWARE_USERNAME / KEPWARE_PASSWORD set in Spring's
  environment, not here) and the Kepware runtime started. This script never talks to Kepware directly.

  What it does, through Spring only:
    1. Saves the DemoSim template (device-templates/DemoSim.json): Simulator driver, tags seq / temperature /
       pressure, device Scan Mode "Request All Data at Scan Rate" 500 ms, IoT items "Send every scan" off.
    2. Onboards DEMO01..DEMO04 (channel, device, Monitored group, tags, MQTT agent AutoMqttCycle, IoT items).
    3. Re-applies the two timestamp settings to devices and IoT items that already existed.
    4. Creates the alert rule "Overheat" (temperature > 80) per asset, unless one with that name exists.

  Not done here (Kepware DataLogger has no Spring endpoint): the DataLogger log group. Its settings are
  printed at the end and listed in docs/demo-data-loss.md.

.EXAMPLE
  .\infra\demo\setup-demo-assets.ps1
  .\infra\demo\setup-demo-assets.ps1 -SpringUrl http://127.0.0.1:8080 -Assets DEMO01,DEMO02
#>
param(
    [string]$SpringUrl = "http://localhost:8080",
    [string[]]$Assets = @("DEMO01", "DEMO02", "DEMO03", "DEMO04"),
    [string]$TemplateFile = (Join-Path $PSScriptRoot "..\..\device-templates\DemoSim.json"),
    [string]$MqttAgent = "AutoMqttCycle",
    [switch]$SkipAlertRules
)

$ErrorActionPreference = "Stop"
$deviceType = "DemoSim"
$tags = @("seq", "temperature", "pressure")
$scanModeAllAtScanRate = 2   # Kepware servermain.DEVICE_SCAN_MODE: "Request All Data at Scan Rate"
$problems = 0

function Invoke-Spring([string]$Method, [string]$Path, $Body = $null) {
    $req = @{ Method = $Method; Uri = "$SpringUrl$Path"; ContentType = "application/json" }
    if ($null -ne $Body) {
        $req.Body = if ($Body -is [string]) { $Body } else { $Body | ConvertTo-Json -Depth 10 }
    }
    Invoke-RestMethod @req
}

function Write-Step([string]$Text) { Write-Host "`n== $Text" -ForegroundColor Cyan }
function Write-Ok([string]$Text) { Write-Host "   OK   $Text" -ForegroundColor Green }
function Write-Bad([string]$Text) { Write-Host "   FAIL $Text" -ForegroundColor Red; $script:problems++ }

# --- 0. Spring reachable -------------------------------------------------------------------------------
Write-Step "Spring at $SpringUrl"
try {
    Invoke-Spring GET "/api/onboarding/templates" | Out-Null
    Write-Ok "reachable"
} catch {
    Write-Host "   Spring is not reachable at $SpringUrl ($($_.Exception.Message)). Start it first." -ForegroundColor Red
    exit 1
}

# --- 1. Template ---------------------------------------------------------------------------------------
Write-Step "Template $deviceType"
if (-not (Test-Path $TemplateFile)) {
    Write-Host "   Template file not found: $TemplateFile" -ForegroundColor Red
    exit 1
}
$templateJson = Get-Content -Raw -Encoding UTF8 $TemplateFile
$saved = Invoke-Spring PUT "/api/onboarding/templates/$deviceType" $templateJson
if ($saved.deviceScanMode -eq $scanModeAllAtScanRate -and $saved.sendEveryScan -eq $false) {
    Write-Ok "saved (scan mode $($saved.deviceScanMode) @ $($saved.deviceScanRateMs) ms, send every scan off)"
} else {
    Write-Bad "template saved without the demo settings: deviceScanMode=$($saved.deviceScanMode) sendEveryScan=$($saved.sendEveryScan)"
}

# --- 2. Onboard the assets -----------------------------------------------------------------------------
Write-Step "Onboard $($Assets -join ', ')"
$devices = @($Assets | ForEach-Object {
    @{ deviceType = $deviceType; serialNumber = $_; deviceName = $_; monitors = $tags }
})
try {
    $import = Invoke-Spring POST "/api/onboarding/import" @{ devices = $devices }
    Write-Ok "created=$($import.created) updated=$($import.updated) unchanged=$($import.unchanged) failed=$($import.failed)"
    foreach ($r in $import.results) {
        if ($r.error) { Write-Bad "$($r.serialNumber): $($r.error)" }
        foreach ($w in @($r.warnings)) { if ($w) { Write-Host "   warn $($r.serialNumber): $w" -ForegroundColor Yellow } }
    }
} catch {
    Write-Bad "import failed: $($_.Exception.Message) $($_.ErrorDetails.Message)"
}

# --- 3. Timestamp settings on devices and IoT items (both paths must give a reading the same timestamp) --
Write-Step "Device Scan Mode = Request All Data at Scan Rate (500 ms)"
foreach ($a in $Assets) {
    try {
        $dev = Invoke-Spring GET "/api/assets/$($a)?channelName=$a"
        $mode = $dev.'servermain.DEVICE_SCAN_MODE'
        $rate = $dev.'servermain.DEVICE_SCAN_MODE_RATE_MS'
        if ($mode -eq $scanModeAllAtScanRate -and $rate -eq 500) {
            Write-Ok "$a already set"
            continue
        }
        Invoke-Spring PUT "/api/assets/$a" @{
            channelName    = $a
            assetName      = $a
            driver         = $dev.'servermain.MULTIPLE_TYPES_DEVICE_DRIVER'
            deviceModel    = $dev.'servermain.DEVICE_MODEL'
            deviceId       = $dev.'servermain.DEVICE_ID_STRING'
            scanMode       = $scanModeAllAtScanRate
            scanModeRateMs = 500
        } | Out-Null
        Write-Ok "$a set (was mode=$mode rate=$rate)"
    } catch {
        Write-Bad "$a : $($_.Exception.Message) $($_.ErrorDetails.Message) - set it by hand: device Properties > Scan Mode"
    }
}

Write-Step "IoT items of $MqttAgent : Send every scan = off"
foreach ($a in $Assets) {
    foreach ($t in $tags) {
        $serverTag = "$a.$a.Monitored.$t"
        $item = $serverTag.Replace('.', '_')
        try {
            # ON_CHANGE only sets the item's "Send every scan" off; the agent, topic and format stay the same.
            $res = Invoke-Spring PUT "/api/iot-gateway/mqtt-clients/$MqttAgent/iot-items/$item" @{
                serverTag = $serverTag; publishMode = "ON_CHANGE"
            }
            if ($res.'iot_gateway.IOT_ITEM_SEND_EVERY_SCAN' -eq $true) { Write-Bad "$item still sends every scan" }
        } catch {
            Write-Bad "$item : $($_.Exception.Message) $($_.ErrorDetails.Message)"
        }
    }
}
$items = Invoke-Spring GET "/api/iot-gateway/mqtt-clients/$MqttAgent/iot-items"
$demoItems = @($items | Where-Object { $Assets -contains ($_.'iot_gateway.IOT_ITEM_SERVER_TAG' -split '\.')[0] })
$onScan = @($demoItems | Where-Object { $_.'iot_gateway.IOT_ITEM_SEND_EVERY_SCAN' })
if ($demoItems.Count -eq $Assets.Count * $tags.Count -and $onScan.Count -eq 0) {
    Write-Ok "$($demoItems.Count) items, all send on change only"
} else {
    Write-Bad "expected $($Assets.Count * $tags.Count) items sending on change; found $($demoItems.Count), $($onScan.Count) still every scan"
}

# --- 4. Alert rules ------------------------------------------------------------------------------------
if (-not $SkipAlertRules) {
    Write-Step "Alert rule Overheat (temperature > 80)"
    foreach ($a in $Assets) {
        $existing = @(Invoke-Spring GET "/api/alert-rules?channelName=$a&assetName=$a" | Where-Object { $_.name -eq "Overheat" })
        if ($existing.Count -gt 0) {
            Write-Ok "$a already has it (id $($existing[0].id))"
            continue
        }
        try {
            $rule = Invoke-Spring POST "/api/alert-rules" @{
                name            = "Overheat"
                description     = "Data-loss demo: temperature above 80"
                channelName     = $a
                assetName       = $a
                ruleType        = "STRUCTURED"
                severity        = "CRITICAL"
                conditionGroup  = @{ logic = "AND"; conditions = @(@{ signalName = "temperature"; operator = "GT"; value = 80 }); groups = @() }
                messageTemplate = 'Overheat ${asset}: ${temperature}'
                cooldownSeconds = 0
                autoResolve     = $true
                enabled         = $true
            }
            Write-Ok "$a created (id $($rule.id))"
        } catch {
            Write-Bad "$a : $($_.Exception.Message) $($_.ErrorDetails.Message)"
        }
    }
}

# --- Manual part ---------------------------------------------------------------------------------------
Write-Step "Still by hand in Kepware: DataLogger log group (no Spring endpoint)"
Write-Host @"
   - Store & Forward ON; DSN to PostgreSQL as role 'datalogger'; table telemetry_landing; narrow format;
     log on data change; timestamps in UTC ("use local time" off).
   - Items: the $($Assets.Count * $tags.Count) tags $($Assets[0]).$($Assets[0]).Monitored.seq ... (one log group for all of them).
   - Column mapping: _NAME -> item_id, _VALUE -> str_value, _QUALITY -> quality, _TIMESTAMP -> item_ts,
     _NUMERICID -> dl_numeric_id (needs infra/postgres/003). Leave num_value unmapped.
     Kepware applies mapping changes only while the log group is disabled.
"@
if ($problems -gt 0) {
    Write-Host "`nDone with $problems problem(s) - see FAIL lines above." -ForegroundColor Red
    exit 2
}
Write-Host "`nDone. All demo settings applied through Spring." -ForegroundColor Green

