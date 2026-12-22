<#
.SYNOPSIS
Builds and starts the optional Prefect bundle under its own Compose project and checks it end to end.
.DESCRIPTION
Uses deploy/docker-compose.yml with disposable volumes and random passwords; deploy/.env is not read.
Needs Docker and the free local ports 4200 and 5432, so stop a running stack first.
#>
[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'
$repoRoot = Split-Path $PSScriptRoot -Parent
$reviewProject = 'telemetrix-m12-' + [Guid]::NewGuid().ToString('N').Substring(0, 12)
$composeFile = Join-Path $repoRoot 'deploy/docker-compose.yml'
$workDirectory = Join-Path ([IO.Path]::GetTempPath()) $reviewProject
$flowDirectory = Join-Path $workDirectory 'flows'
$overrideFile = Join-Path $workDirectory 'override.yml'
$emptyEnvironment = Join-Path $workDirectory 'empty.env'
$api = 'http://localhost:4200/api'
$settings = 'POSTGRES_PASSWORD', 'WORKFLOWS_DB_PASSWORD'
$savedSettings = @{}
foreach ($name in $settings) { $savedSettings[$name] = [Environment]::GetEnvironmentVariable($name) }

function Invoke-ReviewCompose {
    & docker compose -p $reviewProject --env-file $emptyEnvironment -f $composeFile -f $overrideFile @args
    if ($LASTEXITCODE -ne 0) { throw "Review Compose command failed: $($args[0..3] -join ' ') ..." }
}

function Invoke-Sql([string]$Statement) {
    Invoke-ReviewCompose exec -T timescaledb psql -X -qtA -v ON_ERROR_STOP=1 -U telemetry -d telemetry -c $Statement
}

function Get-RunnerLog {
    # Container logs go to stderr too; that is not an error of this script.
    $ErrorActionPreference = 'Continue'
    & docker compose -p $reviewProject --env-file $emptyEnvironment -f $composeFile -f $overrideFile --profile workflows logs --no-color workflow-runner 2>&1 | Out-String
}

function Wait-Until([string]$What, [int]$Seconds, [scriptblock]$Check) {
    $deadline = [DateTimeOffset]::UtcNow.AddSeconds($Seconds)
    $lastError = ''
    do {
        try {
            $result = & $Check
            if ($result) { return $result }
        }
        catch { $lastError = $_.Exception.Message }
        Start-Sleep -Seconds 1
    } while ([DateTimeOffset]::UtcNow -lt $deadline)
    throw "Timed out after $Seconds s waiting for $What. $lastError"
}

function Wait-Deployment([string]$Name) {
    Wait-Until "deployment $Name" 90 { Invoke-RestMethod "$api/deployments/name/$Name" }
}

function Start-Deployment([string]$Name, [string[]]$Parameters = @()) {
    $output = Invoke-ReviewCompose exec -T workflow-runner prefect deployment run $Name @Parameters | Out-String
    if ($output -notmatch 'UUID:\s*([0-9a-f-]{36})') { throw "No flow run id in the output for ${Name}: $output" }
    $Matches[1]
}

function Wait-Run([string]$Id, [string]$Expected) {
    $run = Wait-Until "flow run $Id" 180 {
        $current = Invoke-RestMethod "$api/flow_runs/$Id"
        if ($current.state_type -in 'COMPLETED', 'FAILED', 'CRASHED', 'CANCELLED') { $current }
    }
    if ($run.state_type -ne $Expected) { throw "Flow run $Id is $($run.state_type), expected ${Expected}: $($run.state.message)" }
    $run
}

function Get-RunLog([string]$Id) {
    $body = @{ logs = @{ flow_run_id = @{ any_ = @($Id) } }; limit = 200 } | ConvertTo-Json -Depth 5
    (Invoke-RestMethod "$api/logs/filter" -Method Post -ContentType 'application/json' -Body $body | ForEach-Object { $_.message }) -join "`n"
}

function Wait-RunLog([string]$Id, [string]$Pattern) {
    # A run is shown as completed shortly before its last log lines arrive.
    Wait-Until "'$Pattern' in the log of flow run $Id" 30 { (Get-RunLog $Id) -match $Pattern } | Out-Null
    Write-Host "ok: the log of flow run $Id matches '$Pattern'"
}

function Write-Annotation([string]$Level, [string]$Message) {
    Write-Host $Message
    # Annotations stay readable on the run page without opening the log.
    if ($env:GITHUB_ACTIONS) {
        $escaped = $Message.Replace('%', '%25').Replace("`r", '').Replace("`n", '%0A')
        Write-Host "::$Level title=M12 workflows review::$escaped"
    }
}

function Format-Utc([DateTimeOffset]$Time) {
    $Time.UtcDateTime.ToString('yyyy-MM-ddTHH:mm:ssZ', [Globalization.CultureInfo]::InvariantCulture)
}

function Assert-That([bool]$Condition, [string]$Message) {
    if (-not $Condition) { throw "Check failed: $Message" }
    Write-Host "ok: $Message"
}

Push-Location $repoRoot
try {
    Write-Host "Isolated project: $reviewProject"
    New-Item -ItemType Directory -Path $flowDirectory | Out-Null
    New-Item -ItemType File -Path $emptyEnvironment | Out-Null
    # The same mount as in the bundle, but from a folder that this review may write to.
    @"
services:
  workflow-runner:
    volumes:
      - type: bind
        source: '$($flowDirectory.Replace('\', '/'))'
        target: /workflows/flows
        read_only: true
"@ | Set-Content -Path $overrideFile -Encoding ascii
    Copy-Item (Join-Path $repoRoot 'deploy/workflows/flows/*.py') $flowDirectory
    'def broken(:' | Set-Content -Path (Join-Path $flowDirectory 'broken.py') -Encoding ascii
    @'
import time

from prefect import flow


@flow(name="review-tick", log_prints=True)
def tick():
    print("tick")


@flow(name="review-slow")
def slow():
    time.sleep(600)


def deployments():
    return [tick.to_deployment("every-15-seconds", interval=15), slow.to_deployment("manual")]
'@ | Set-Content -Path (Join-Path $flowDirectory 'review.py') -Encoding ascii

    # Without the profile and without the workflow setting. The stack itself needs the database password.
    $env:POSTGRES_PASSWORD = [Guid]::NewGuid().ToString('N')
    Remove-Item Env:WORKFLOWS_DB_PASSWORD -ErrorAction SilentlyContinue
    $services = @(& docker compose --env-file $emptyEnvironment -f $composeFile config --services)
    Assert-That ($LASTEXITCODE -eq 0 -and $services -contains 'timescaledb') 'the default stack needs no workflow setting'
    Assert-That (-not ($services -match 'prefect|workflow')) 'the default stack has no workflow service'

    $workflowPassword = [Guid]::NewGuid().ToString('N')
    Invoke-ReviewCompose --profile workflows build workflow-runner
    $previous = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    $output = & docker compose -p $reviewProject --env-file $emptyEnvironment -f $composeFile -f $overrideFile run --rm --no-deps -T workflow-runner 2>&1 | Out-String
    $exitCode = $LASTEXITCODE
    $ErrorActionPreference = $previous
    Assert-That ($exitCode -eq 1 -and $output -match 'WORKFLOWS_DB_PASSWORD is not set') 'the runner stops and names the missing password'

    # The documented set-up, with a generated password instead of the prompt.
    $env:WORKFLOWS_DB_PASSWORD = $workflowPassword
    Invoke-ReviewCompose up -d --wait timescaledb
    # The health check also passes while the image initialises, when only the Unix socket is open.
    Wait-Until 'TimescaleDB to accept TCP connections' 60 { Invoke-ReviewCompose exec -T timescaledb pg_isready -h 127.0.0.1 -U telemetry -d telemetry } | Out-Null
    Invoke-ReviewCompose --profile migrations run --rm -T db-migrate
    Invoke-Sql 'CREATE ROLE workflows LOGIN IN ROLE telemetrix_analysis_writer'
    Invoke-Sql "ALTER ROLE workflows PASSWORD '$workflowPassword'"
    Invoke-Sql ("INSERT INTO measurement(time, tag_id, value, quality, batch_id) " +
        "SELECT now() - make_interval(secs => 10 * n), tag_id, 50 + n % 7, 0, gen_random_uuid() " +
        "FROM generate_series(1, 240) AS n, unnest(ARRAY[2, 6]) AS tag_id")
    $publicTables = "SELECT string_agg(tablename, ',' ORDER BY tablename) FROM pg_tables WHERE schemaname = 'public'"
    $tablesBefore = Invoke-Sql $publicTables
    Invoke-ReviewCompose --profile workflows up -d --build --wait prefect-server workflow-runner

    Wait-Deployment 'outlier-summary/scheduled' | Out-Null
    Wait-Deployment 'outlier-summary-backfill/manual' | Out-Null
    Assert-That ((Invoke-WebRequest 'http://localhost:4200/' -UseBasicParsing).StatusCode -eq 200) 'the UI answers on http://localhost:4200'
    Assert-That ((Get-RunnerLog) -match 'Flow file broken.py was skipped') 'a broken flow file is named and skipped'

    $firstRun = Start-Deployment 'outlier-summary/scheduled'
    Wait-Run $firstRun 'COMPLETED' | Out-Null
    # The five-minute schedule may be processing the same Asset at this moment.
    Wait-RunLog $firstRun 'recomputed windows|another run is processing it'
    Assert-That ((Invoke-Sql 'SELECT count(DISTINCT tag_id) FROM tag_window_analysis') -eq '2') 'results of both Assets are stored'
    Assert-That ((Invoke-Sql 'SELECT count(*) FROM analysis_watermark') -eq '2') 'each Asset has a watermark'
    foreach ($id in @(Invoke-Sql 'SELECT DISTINCT flow_run_id FROM tag_window_analysis')) {
        Assert-That ((Invoke-RestMethod "$api/flow_runs/$id").id -eq $id) "result leads to flow run $id"
    }
    Assert-That ((Invoke-Sql $publicTables) -eq $tablesBefore) 'the telemetry database holds no orchestration tables'

    $end = [DateTimeOffset]::UtcNow
    $backfill = Start-Deployment 'outlier-summary-backfill/manual' @(
        '-p', "start=$(Format-Utc $end.AddMinutes(-30))", '-p', "end=$(Format-Utc $end)", '-p', 'asset_id=Pump01')
    Wait-Run $backfill 'COMPLETED' | Out-Null
    $rejected = Start-Deployment 'outlier-summary-backfill/manual' @(
        '-p', "start=$(Format-Utc $end.AddDays(-60))", '-p', "end=$(Format-Utc $end)")
    Assert-That ((Wait-Run $rejected 'FAILED').state.message -match 'earliest allowed start') 'a backfill beyond the retention is rejected'

    # The flow from the README, added to a running bundle.
    $readme = [IO.File]::ReadAllText((Join-Path $repoRoot 'deploy/workflows/README.md')).Replace("`r", '')
    if ($readme -notmatch '(?s)```python\n(.*?)```') { throw 'The README has no example flow.' }
    $Matches[1] | Set-Content -Path (Join-Path $flowDirectory 'tank_level.py') -Encoding ascii
    Invoke-ReviewCompose --profile workflows restart workflow-runner
    Wait-Deployment 'tank-level/every-10-minutes' | Out-Null
    $added = Start-Deployment 'tank-level/every-10-minutes'
    Wait-Run $added 'COMPLETED' | Out-Null
    Wait-RunLog $added '[1-9]\d* Level Measurements'

    $slow = Start-Deployment 'review-slow/manual'
    Wait-Until 'the slow run to start' 60 { (Invoke-RestMethod "$api/flow_runs/$slow").state_type -eq 'RUNNING' } | Out-Null
    $containers = @(Invoke-ReviewCompose --profile workflows ps -q prefect-server workflow-runner timescaledb)
    $usage = & docker stats --no-stream --format '{{.Name}}: {{.MemUsage}}, CPU {{.CPUPerc}}' $containers
    Write-Annotation 'notice' ("Resource use with one active run:`n" + ($usage -join "`n"))

    Invoke-ReviewCompose --profile workflows kill -s SIGKILL workflow-runner
    Invoke-ReviewCompose --profile workflows up -d --force-recreate --wait prefect-server workflow-runner
    $recreated = Format-Utc ([DateTimeOffset]::UtcNow)
    $tick = Wait-Deployment 'review-tick/every-15-seconds'
    $filter = @{
        deployments = @{ id = @{ any_ = @($tick.id) } }
        flow_runs   = @{ state = @{ type = @{ any_ = @('COMPLETED') } }; start_time = @{ after_ = $recreated } }
        limit       = 1
    } | ConvertTo-Json -Depth 6
    Wait-Until 'a scheduled run after the kill' 120 {
        Invoke-RestMethod "$api/flow_runs/filter" -Method Post -ContentType 'application/json' -Body $filter | Where-Object { $_.id }
    } | Out-Null
    Write-Host 'ok: schedules continue after a runner was killed during a run'
    Assert-That ((Invoke-RestMethod "$api/flow_runs/$firstRun").state_type -eq 'COMPLETED' -and (Get-RunLog $firstRun)) 'recreated containers keep runs and logs'
    Wait-Run (Start-Deployment 'outlier-summary/scheduled') 'COMPLETED' | Out-Null
    Assert-That (-not (Get-RunnerLog).Contains($workflowPassword)) 'the runner log does not show the password'

    # The documented stop and clean-up.
    Invoke-ReviewCompose --profile workflows stop workflow-runner prefect-server
    Invoke-ReviewCompose --profile workflows rm --stop --force workflow-runner prefect-server
    & docker volume rm "${reviewProject}_prefect-data" | Out-Null
    Assert-That ($LASTEXITCODE -eq 0) 'the run history can be deleted on its own'
    if ($readme -notmatch '(?s)```sql\n(DROP .*?)```') { throw 'The README has no SQL for removing the results.' }
    Invoke-Sql $Matches[1]
    Assert-That ((Invoke-Sql 'SELECT count(*) > 0 FROM measurement') -eq 't') 'Measurements remain after the clean-up'
}
catch {
    $details = $_.Exception.Message
    try { $log = Get-RunnerLog; $details += "`n--- runner log`n" + $log.Substring([Math]::Max(0, $log.Length - 3000)) } catch { $details += "`n(no runner log)" }
    if ($workflowPassword) { $details = $details.Replace($workflowPassword, '***') }
    Write-Annotation 'error' $details
    throw
}
finally {
    # Only this invocation's newly created project, volumes and folder are disposable.
    if ($reviewProject -notmatch '^telemetrix-m12-[0-9a-f]{12}$') { throw 'Refusing cleanup of an unexpected project.' }
    & docker compose -p $reviewProject --env-file $emptyEnvironment -f $composeFile -f $overrideFile --profile workflows --profile migrations down -v --remove-orphans --rmi local
    $cleanupExit = $LASTEXITCODE
    foreach ($name in $settings) {
        # An empty variable left behind would hide the value in deploy/.env.
        if ($null -eq $savedSettings[$name]) { Remove-Item "Env:$name" -ErrorAction SilentlyContinue }
        else { [Environment]::SetEnvironmentVariable($name, $savedSettings[$name]) }
    }
    Pop-Location
    Remove-Item -Recurse -Force $workDirectory -ErrorAction SilentlyContinue
    if ($cleanupExit -ne 0) { throw 'Review resource cleanup failed.' }
}
Write-Host 'Review completed successfully; isolated resources cleaned up.'
