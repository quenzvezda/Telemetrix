<#
.SYNOPSIS
Follows docs/lineage.md against the Transformer image in a disposable Compose project, with the Query SDK installed as a consumer would.
.DESCRIPTION
Uses deploy/docker-compose.yml with disposable volumes and random passwords; deploy/.env is not read.
Needs Docker, Python 3.11 or newer and the free local ports 5102, 5432 and 29092, so stop a running stack first.
#>
[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'
$repoRoot = Split-Path $PSScriptRoot -Parent
$reviewProject = 'telemetrix-m14-' + [Guid]::NewGuid().ToString('N').Substring(0, 12)
$composeFile = Join-Path $repoRoot 'deploy/docker-compose.yml'
$workFolder = Join-Path ([IO.Path]::GetTempPath()) $reviewProject
$emptyEnvironment = Join-Path $workFolder 'empty.env'
$scripts = Join-Path $workFolder 'transformations'
$onWindows = $env:OS -eq 'Windows_NT'
$settings = 'POSTGRES_PASSWORD', 'TRANSFORMATIONS_ENABLED', 'TRANSFORMATIONS_DIR', 'TELEMETRIX_DATABASE_URL', 'PGPASSWORD'
$savedSettings = @{}
foreach ($name in $settings) { $savedSettings[$name] = [Environment]::GetEnvironmentVariable($name) }

function Invoke-ReviewCompose {
    & docker compose -p $reviewProject --env-file $emptyEnvironment -f $composeFile @args
    if ($LASTEXITCODE -ne 0) { throw "Review Compose command failed: $($args[0..3] -join ' ') ..." }
}

function Invoke-Sql([string]$Statement) {
    Invoke-ReviewCompose exec -T timescaledb psql -X -qtA -v ON_ERROR_STOP=1 -U telemetry -d telemetry -c $Statement
}

# Runs the documented example as the analyst and keeps its exit code, which is part of what is checked.
function Invoke-Explain {
    $script:text = & $python (Join-Path $repoRoot 'sdk/python/examples/explain_measurement.py') @args | Out-String
    $script:code = $LASTEXITCODE
    Write-Host "> explain_measurement.py $($args -join ' ')  [exit $code]"
    Write-Host $text
}

# For a command that is expected to fail: keeps its output, stderr included, and its exit code.
function Invoke-Failing([scriptblock]$Command) {
    $ErrorActionPreference = 'Continue'
    $script:text = & $Command 2>&1 | Out-String
    $script:code = $LASTEXITCODE
}

function Get-TransformerLog {
    # Container logs go to stderr too; that is not an error of this script.
    $ErrorActionPreference = 'Continue'
    & docker compose -p $reviewProject --env-file $emptyEnvironment -f $composeFile --profile pipeline logs --no-color transformer 2>&1 | Out-String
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

function Assert-That([bool]$Condition, [string]$Message) {
    if (-not $Condition) { throw "Check failed: $Message`n$text" }
    Write-Host "ok: $Message"
}

function Start-Transformer {
    Invoke-ReviewCompose --profile pipeline up -d --wait --force-recreate transformer
    Wait-Until 'a healthy Transformer' 60 { (Invoke-RestMethod 'http://localhost:5102/health').status -eq 'Healthy' } | Out-Null
}

# Sends one labeled Batch with a Sample per second and waits until its run is stored. Returns the time of the last Sample.
function Send-Batch([string]$Asset, [string]$Label, [string]$Tag, [double[]]$Values) {
    $batchId = [Guid]::NewGuid().ToString()
    $first = [DateTimeOffset]::UtcNow.AddSeconds(-$Values.Count)
    $position = 0
    $samples = foreach ($value in $Values) {
        $time = $first.AddSeconds($position++).UtcDateTime.ToString('yyyy-MM-ddTHH:mm:ss.fffZ', [Globalization.CultureInfo]::InvariantCulture)
        @{ tag = $Tag; value = $value; sourceTimestamp = $time; serverTimestamp = $time; statusCode = 0 }
    }
    $batch = @{
        schemaVersion = 2; batchId = $batchId; source = 'opcua'; endpoint = 'opc.tcp://review:4840'; plantId = 'Plant01'; lineId = 'Line01'
        assetId = $Asset; createdAt = $time; samples = @($samples); transformation = $Label
    } | ConvertTo-Json -Depth 4 -Compress
    "$Asset|$batch" | & docker compose -p $reviewProject --env-file $emptyEnvironment -f $composeFile exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic plant.telemetry.raw --property parse.key=true --property 'key.separator=|' | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'The review Batch could not be produced.' }
    Wait-Until "the run of Batch $batchId" 60 { (Invoke-Sql "SELECT status FROM transformation_run WHERE batch_id = '$batchId'") -eq 'succeeded' } | Out-Null
    $time
}

# The first SQL block of the guide that holds the given text.
function Get-DocumentedSql([string]$Containing) {
    $guide = Get-Content -Raw (Join-Path $repoRoot 'docs/lineage.md')
    $found = [regex]::Matches($guide, '(?s)```sql\r?\n(.*?)```') | ForEach-Object { $_.Groups[1].Value } | Where-Object { $_.Contains($Containing) } | Select-Object -First 1
    if (-not $found) { throw "docs/lineage.md has no SQL with '$Containing'." }
    $found
}

Push-Location $repoRoot
try {
    Write-Host "Isolated project: $reviewProject"
    New-Item -ItemType Directory -Path $workFolder | Out-Null
    New-Item -ItemType File -Path $emptyEnvironment | Out-Null
    # A copy, because the review deploys a second script version.
    Copy-Item -Recurse (Join-Path $repoRoot 'deploy/transformations') $scripts
    $env:POSTGRES_PASSWORD = [Guid]::NewGuid().ToString('N')
    $env:TRANSFORMATIONS_ENABLED = 'true'
    $env:TRANSFORMATIONS_DIR = $scripts

    # The consumer: a clean environment with only the SDK.
    $venv = Join-Path $workFolder 'consumer'
    & $(if ($onWindows) { 'python' } else { 'python3' }) -m venv $venv
    if ($LASTEXITCODE -ne 0) { throw 'The Python environment could not be created.' }
    $python = Join-Path $venv $(if ($onWindows) { 'Scripts/python.exe' } else { 'bin/python' })
    & $python -m pip install --quiet --disable-pip-version-check ./sdk/python
    if ($LASTEXITCODE -ne 0) { throw 'The Query SDK could not be installed.' }

    Invoke-ReviewCompose --profile pipeline build transformer
    Invoke-ReviewCompose up -d --wait kafka timescaledb
    # The health check also passes while the image initialises, when only the Unix socket is open.
    Wait-Until 'TimescaleDB to accept TCP connections' 60 { Invoke-ReviewCompose exec -T timescaledb pg_isready -h 127.0.0.1 -U telemetry -d telemetry } | Out-Null
    # The Bridge owns this topic; it does not run in this review.
    Invoke-ReviewCompose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic plant.telemetry.raw --partitions 6 --replication-factor 1

    # A database from before M14, which has the transformations but not their lineage.
    Get-Content -Raw 'deploy/sql/migrations/003_transformations.sql' |
        & docker compose -p $reviewProject --env-file $emptyEnvironment -f $composeFile exec -T timescaledb psql -X -q -v ON_ERROR_STOP=1 -U telemetry -d telemetry
    if ($LASTEXITCODE -ne 0) { throw 'Migration 003 failed.' }
    Invoke-Failing { docker compose -p $reviewProject --env-file $emptyEnvironment -f $composeFile --profile pipeline run --rm --no-deps -T transformer }
    Assert-That ($code -ne 0 -and $text -match '007_transformation_lineage\.sql has not been applied') 'the Transformer names the missing migration'

    # The documented set-up, and a reader login.
    Invoke-ReviewCompose --profile migrations run --rm -T db-migrate
    Start-Transformer
    $analystPassword = [Guid]::NewGuid().ToString('N')
    Invoke-Sql "CREATE ROLE analyst LOGIN PASSWORD '$analystPassword' IN ROLE telemetrix_reader"
    $env:TELEMETRIX_DATABASE_URL = 'postgresql://analyst@localhost:5432/telemetry'
    $env:PGPASSWORD = $analystPassword

    # The two examples of the guide.
    $converted = Send-Batch 'Tank01' 'celsius-to-fahrenheit' 'Temperature' 21.7, 25
    Invoke-Explain --asset Tank01 --tag TemperatureF --reproduce
    Assert-That ($code -eq 0 -and $text -match 'Tank01 TemperatureF = 77 degF, GOOD at') 'the latest converted value is explained'
    Assert-That ($text -match 'Tank01 Temperature = 25 degC, GOOD at \S+, status 0x00000000: modified') 'it was made from the Celsius Sample'
    Assert-That ($text.Contains('Parameters {"sourceUnit": "degC", "suffix": "F"}')) 'the parameters are shown'
    Assert-That ($text -match 'Script (sha256:[0-9a-f]{64})') 'the script version is shown'
    $firstVersion = $Matches[1]
    Assert-That ($firstVersion -eq 'sha256:' + (Get-FileHash -Algorithm SHA256 (Join-Path $scripts 'celsius_to_fahrenheit.py')).Hash.ToLowerInvariant()) 'it is the digest of the deployed file'
    Assert-That ($text.Contains('Reproduced: 77 degF, GOOD, the same as stored')) 'the calculation is repeated with the same result'

    Send-Batch 'Pump01' 'pump-cleaning' 'FlowRate' 50, 52, 79 | Out-Null
    Invoke-Explain --asset Pump01 --tag FlowRateClean --quality uncertain --reproduce
    Assert-That ($code -eq 0 -and $text -match 'Pump01 FlowRateClean = 52 m3/h, UNCERTAIN at') 'the held value is Uncertain'
    Assert-That ($text.Contains('Quality UNCERTAIN: the script flagged a source Sample')) 'the reason for the Quality is given'
    Assert-That ($text -match 'Pump01 FlowRate = 79 m3/h, GOOD at \S+, status 0x00000000: flagged, step \+27 exceeds 15; held 52') 'the outlier is shown as the plant sent it'
    Assert-That ($text.Contains('Reproduced: 52 m3/h, UNCERTAIN, the same as stored')) 'the Quality is repeated as well'
    Invoke-Explain --asset Pump01 --tag FlowRate
    Assert-That ($text -match 'Pump01 FlowRate = 79 m3/h, GOOD at' -and $text.Contains('made into FlowRateClean = 52 m3/h, UNCERTAIN')) 'the raw Measurement is unchanged and names what was made from it'

    # A second version. The first Measurement keeps the version, text and result it had.
    $file = Join-Path $scripts 'celsius_to_fahrenheit.py'
    [IO.File]::WriteAllText($file, [IO.File]::ReadAllText($file).Replace('* 9 / 5 + 32', '* 1.8 + 32.5'))
    Start-Transformer
    Send-Batch 'Tank01' 'celsius-to-fahrenheit' 'Temperature' 25 | Out-Null
    Invoke-Explain --asset Tank01 --tag TemperatureF --reproduce
    Assert-That ($code -eq 0 -and $text.Contains('TemperatureF = 77.5 degF') -and -not $text.Contains($firstVersion)) 'the new version explains the new Measurement'
    Invoke-Explain --asset Tank01 --tag TemperatureF --at $converted --reproduce
    Assert-That ($code -eq 0 -and $text.Contains("Script $firstVersion") -and $text.Contains('Reproduced: 77 degF, GOOD, the same as stored')) 'the earlier Measurement still leads to the earlier version'
    $versions = Invoke-Sql (Get-DocumentedSql 'FROM transformation_definition ORDER BY')
    Assert-That (@($versions | Where-Object { $_ -match 'celsius-to-fahrenheit' }).Count -eq 2) 'the documented SQL lists both versions'
    $trail = Invoke-Sql (Get-DocumentedSql "t.name = 'TemperatureF' ORDER BY")
    Assert-That (@($trail).Count -eq 1 -and $trail -match '\|77\.5\|0\|celsius-to-fahrenheit\|1\|sha256:.*\|Temperature\|25\|degC\|') 'the documented SQL leads to the same Sample'

    # Lineage cannot be changed, not even by the owner by mistake, and not at all by the analyst.
    Invoke-Failing { docker compose -p $reviewProject --env-file $emptyEnvironment -f $composeFile exec -T timescaledb psql -X -U telemetry -d telemetry -c "UPDATE transformation_run SET script_version = 'sha256:0'" }
    Assert-That ($text -match 'a recorded transformation run is never changed') 'the database refuses to change a run'
    Invoke-Failing { docker compose -p $reviewProject --env-file $emptyEnvironment -f $composeFile exec -T timescaledb psql -X -U telemetry -d telemetry -c "UPDATE transformation_script SET source = 'x'" }
    Assert-That ($text -match 'violates check constraint') 'the database refuses to change the text of a version'
    Invoke-Failing { & $python -c "import os, psycopg; psycopg.connect(os.environ['TELEMETRIX_DATABASE_URL']).execute('DELETE FROM transformation_evidence')" }
    Assert-That ($code -ne 0 -and $text -match 'permission denied') 'a reader cannot delete evidence'

    # What the retention job does after 30 days.
    Invoke-Sql "SELECT drop_chunks('transformation_evidence', older_than => now() + INTERVAL '30 days')" | Out-Null
    Invoke-Explain --asset Tank01 --tag TemperatureF --reproduce
    Assert-That ($code -eq 1 -and $text.Contains('Source Samples: the input of this run has expired') -and $text.Contains('Not reproduced')) 'expired input is reported and nothing is calculated'
    Assert-That ($text -match 'Script sha256:[0-9a-f]{64}' -and $text.Contains('Parameters {"sourceUnit"')) 'run, script and parameters are still known'

    $log = Get-TransformerLog
    Assert-That (-not $log.Contains($env:POSTGRES_PASSWORD)) 'the log does not show the password'
}
catch {
    $details = $_.Exception.Message
    try { $log = Get-TransformerLog; $details += "`n--- transformer log`n" + $log.Substring([Math]::Max(0, $log.Length - 3000)) } catch { $details += "`n(no transformer log)" }
    foreach ($secret in $env:POSTGRES_PASSWORD, $analystPassword) { if ($secret) { $details = $details.Replace($secret, '***') } }
    Write-Host $details
    # Annotations stay readable on the run page without opening the log.
    if ($env:GITHUB_ACTIONS) { Write-Host "::error title=M14 lineage review::$($details.Replace('%', '%25').Replace("`r", '').Replace("`n", '%0A'))" }
    throw
}
finally {
    # Only this invocation's newly created project, volumes and folder are disposable.
    if ($reviewProject -notmatch '^telemetrix-m14-[0-9a-f]{12}$') { throw 'Refusing cleanup of an unexpected project.' }
    try {
        & docker compose -p $reviewProject --env-file $emptyEnvironment -f $composeFile --profile pipeline --profile migrations down -v --remove-orphans --rmi local
        $cleanupExit = $LASTEXITCODE
    }
    finally {
        # Also when docker cannot start at all: these values would override deploy/.env in the caller's session.
        foreach ($name in $settings) {
            if ($null -eq $savedSettings[$name]) { Remove-Item "Env:$name" -ErrorAction SilentlyContinue }
            else { [Environment]::SetEnvironmentVariable($name, $savedSettings[$name]) }
        }
        Pop-Location
        Remove-Item -Recurse -Force $workFolder -ErrorAction SilentlyContinue
    }
    if ($cleanupExit -ne 0) { throw 'Review resource cleanup failed.' }
}
Write-Host 'Review completed successfully; isolated resources cleaned up.'
