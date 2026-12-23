<#
.SYNOPSIS
Follows docs/dead-letters.md against the Transformer image in a disposable Compose project.
.DESCRIPTION
Uses deploy/docker-compose.yml with disposable volumes and a random password; deploy/.env is not read.
Needs Docker and the free local ports 5102, 5432 and 29092, so stop a running stack first.
#>
[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'
$repoRoot = Split-Path $PSScriptRoot -Parent
$reviewProject = 'telemetrix-m13-' + [Guid]::NewGuid().ToString('N').Substring(0, 12)
$composeFile = Join-Path $repoRoot 'deploy/docker-compose.yml'
$emptyEnvironment = Join-Path ([IO.Path]::GetTempPath()) "$reviewProject.env"
$settings = 'POSTGRES_PASSWORD', 'DEAD_LETTER_REPLAY_ENABLED'
$savedSettings = @{}
foreach ($name in $settings) { $savedSettings[$name] = [Environment]::GetEnvironmentVariable($name) }

function Invoke-ReviewCompose {
    & docker compose -p $reviewProject --env-file $emptyEnvironment -f $composeFile @args
    if ($LASTEXITCODE -ne 0) { throw "Review Compose command failed: $($args[0..3] -join ' ') ..." }
}

function Invoke-Sql([string]$Statement) {
    Invoke-ReviewCompose exec -T timescaledb psql -X -qtA -v ON_ERROR_STOP=1 -U telemetry -d telemetry -c $Statement
}

# Runs the operator command and keeps its exit code, which is part of what is checked.
function Invoke-DeadLetters {
    $script:text = & docker compose -p $reviewProject --env-file $emptyEnvironment -f $composeFile exec -T transformer dotnet Telemetrix.Transformer.dll dead-letters @args | Out-String
    $script:code = $LASTEXITCODE
    Write-Host "> dead-letters $($args -join ' ')  [exit $code]"
    Write-Host $text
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

function New-Batch([string]$BatchId, [DateTimeOffset]$Time, [string[]]$Tags) {
    $stamp = $Time.UtcDateTime.ToString('yyyy-MM-ddTHH:mm:ss.fffZ', [Globalization.CultureInfo]::InvariantCulture)
    $samples = foreach ($tag in $Tags) { @{ tag = $tag; value = 41.5; sourceTimestamp = $stamp; serverTimestamp = $stamp; statusCode = 0 } }
    @{
        schemaVersion = 1; batchId = $BatchId; source = 'opcua'; endpoint = 'opc.tcp://review:4840'; plantId = 'Plant01'; lineId = 'Line01'
        assetId = 'Pump01'; createdAt = $stamp; samples = @($samples)
    } | ConvertTo-Json -Depth 4 -Compress
}

Push-Location $repoRoot
try {
    Write-Host "Isolated project: $reviewProject"
    New-Item -ItemType File -Path $emptyEnvironment | Out-Null
    $env:POSTGRES_PASSWORD = [Guid]::NewGuid().ToString('N')
    $env:DEAD_LETTER_REPLAY_ENABLED = 'true'
    Invoke-ReviewCompose --profile pipeline build transformer
    Invoke-ReviewCompose up -d --wait kafka timescaledb
    # The health check also passes while the image initialises, when only the Unix socket is open.
    Wait-Until 'TimescaleDB to accept TCP connections' 60 { Invoke-ReviewCompose exec -T timescaledb pg_isready -h 127.0.0.1 -U telemetry -d telemetry } | Out-Null
    # The Bridge owns this topic; it does not run in this review.
    Invoke-ReviewCompose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic plant.telemetry.raw --partitions 6 --replication-factor 1

    $previous = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    $text = & docker compose -p $reviewProject --env-file $emptyEnvironment -f $composeFile --profile pipeline run --rm --no-deps -T transformer 2>&1 | Out-String
    $code = $LASTEXITCODE
    $ErrorActionPreference = $previous
    Assert-That ($code -ne 0 -and $text -match '006_dead_letter_replay\.sql has not been applied') 'the Transformer names the missing migration'

    # The documented set-up.
    Invoke-ReviewCompose --profile migrations run --rm -T db-migrate
    Invoke-ReviewCompose --profile pipeline up -d --wait transformer
    Wait-Until 'a healthy Transformer' 60 { (Invoke-RestMethod 'http://localhost:5102/health').status -eq 'Healthy' } | Out-Null
    Invoke-DeadLetters list
    Assert-That ($code -eq 0 -and $text -match 'No dead letter matches') 'the list starts empty'

    # Two hours old, so that the rollups need the documented refresh.
    $time = [DateTimeOffset]::UtcNow.AddHours(-2)
    $batchId = [Guid]::NewGuid().ToString()
    @("Pump01|$(New-Batch $batchId $time 'FlowRate', 'Torque')", 'Pump01|{broken') |
        & docker compose -p $reviewProject --env-file $emptyEnvironment -f $composeFile exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic plant.telemetry.raw --property parse.key=true --property 'key.separator=|'
    if ($LASTEXITCODE -ne 0) { throw 'The review Batches could not be produced.' }
    $listed = Wait-Until 'two dead letters' 60 {
        Invoke-DeadLetters list --json
        $page = $text | ConvertFrom-Json
        if (@($page.deadLetters).Count -eq 2) { $page.deadLetters }
    }
    $unknown = $listed | Where-Object { $_.reason -eq 'unknown-tag' }
    $broken = $listed | Where-Object { $_.reason -eq 'invalid-json' }
    Assert-That ($unknown.batchId -eq $batchId -and $unknown.scope -eq 'samples' -and $unknown.samples -eq 1 -and $unknown.batchSamples -eq 2) 'one of two Samples was rejected'
    Invoke-DeadLetters show $broken.offset
    Assert-That ($code -eq 0 -and $text.Contains('{broken') -and $text -match 'Source\s+plant\.telemetry\.raw, partition \d, offset \d') 'a malformed payload is shown with its source'
    Invoke-DeadLetters replay $broken.offset
    Assert-That ($code -eq 1 -and $text -match 'still not a valid Batch') 'a malformed payload is not replayed'
    Invoke-DeadLetters replay $unknown.offset --operator review
    Assert-That ($code -eq 1 -and $text -match 'rejected' -and $text -match 'unknown Tags: Torque') 'a replay before the fix is rejected and says why'

    # The documented fix, look and confirmation.
    Invoke-Sql "INSERT INTO tag (asset_id, name, unit, min_valid, max_valid) VALUES ('Pump01', 'Torque', 'Nm', 0, 200)"
    Invoke-DeadLetters replay --all --reason unknown-tag --asset Pump01
    Assert-That ($code -eq 0 -and $text -match 'Nothing was replayed. Add --yes') 'a filter is shown before it is replayed'
    Invoke-DeadLetters replay --all --reason unknown-tag --asset Pump01 --operator review --note 'added Tag Torque' --yes
    Assert-That ($code -eq 0 -and $text -match '1 stored\.') 'the replay is confirmed as stored'
    Assert-That ($text -match "(CALL refresh_continuous_aggregate\('measurement_1m', '[^']+', '[^']+'\));") 'the rollup statement is printed'
    Invoke-Sql $Matches[1]
    Assert-That ((Invoke-Sql "SELECT count(*) FROM measurement_1m JOIN tag USING (tag_id) WHERE name = 'Torque'") -eq '1') 'the rollups include the late Measurement'
    Assert-That ((Invoke-Sql "SELECT count(*) || ' ' || count(DISTINCT tag_id) FROM measurement WHERE batch_id = '$batchId'") -eq '2 2') 'the Batch is complete and nothing is duplicated'
    Invoke-DeadLetters replay --all --reason unknown-tag --asset Pump01 --yes
    Assert-That ($code -eq 0 -and $text -match 'Nothing to replay') 'nothing is left to replay'
    Invoke-DeadLetters history $unknown.offset
    Assert-That ($code -eq 0 -and $text -match '(?s)#2 .*stored.*#1 .*rejected') 'the history holds both attempts'
    Invoke-DeadLetters list --open
    Assert-That ($text -match 'invalid-json' -and $text -notmatch 'unknown-tag') 'only the malformed payload is still open'
    $groups = Invoke-ReviewCompose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
    Assert-That ((@($groups | Where-Object { $_ } | Sort-Object) -join ' ') -eq 'transformer transformer-replay') 'the command left no consumer group behind'
    Assert-That (-not (Get-TransformerLog).Contains($env:POSTGRES_PASSWORD)) 'the log does not show the password'

    # The documented way past a replay that can never be processed. Kafka refuses it while the group still has a member.
    Invoke-ReviewCompose --profile pipeline stop transformer
    $text = Invoke-ReviewCompose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group transformer-replay --topic plant.telemetry.replay --reset-offsets --to-offset 1 --execute | Out-String
    Assert-That ($text -match 'plant\.telemetry\.replay\s+0\s+1\b') 'a stopped Transformer leaves its replay group, whose offset can be moved'
}
catch {
    $details = $_.Exception.Message
    try { $log = Get-TransformerLog; $details += "`n--- transformer log`n" + $log.Substring([Math]::Max(0, $log.Length - 3000)) } catch { $details += "`n(no transformer log)" }
    if ($env:POSTGRES_PASSWORD) { $details = $details.Replace($env:POSTGRES_PASSWORD, '***') }
    Write-Host $details
    # Annotations stay readable on the run page without opening the log.
    if ($env:GITHUB_ACTIONS) { Write-Host "::error title=M13 replay review::$($details.Replace('%', '%25').Replace("`r", '').Replace("`n", '%0A'))" }
    throw
}
finally {
    # Only this invocation's newly created project and volumes are disposable.
    if ($reviewProject -notmatch '^telemetrix-m13-[0-9a-f]{12}$') { throw 'Refusing cleanup of an unexpected project.' }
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
        Remove-Item -Force $emptyEnvironment -ErrorAction SilentlyContinue
    }
    if ($cleanupExit -ne 0) { throw 'Review resource cleanup failed.' }
}
Write-Host 'Review completed successfully; isolated resources cleaned up.'
