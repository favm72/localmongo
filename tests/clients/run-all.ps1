<#
.SYNOPSIS
    Runs the LocalMongo client examples: three "app" clients on the persistent instance and three
    test projects on a throwaway in-memory server.

.DESCRIPTION
    *-app    feature checks that connect like a regular application to your persistent "default"
             instance (port 27017). It is started when it is down and never stopped.
    *-tests  test suites (pytest, node --test, bun test + Mongoose, xUnit) that start their own in-memory server and
             never touch the persistent instance.

.EXAMPLE
    ./tests/clients/run-all.ps1                         # build, then run all seven
    ./tests/clients/run-all.ps1 -Only python-tests,node-tests,dotnet-tests -NoBuild
    ./tests/clients/run-all.ps1 -Only node-app -Uri mongodb://127.0.0.1:28000/
#>
param(
    [ValidateSet('python-app', 'node-app', 'dotnet-app', 'python-tests', 'node-tests', 'bun-mongoose-tests', 'dotnet-tests')]
    [string[]]$Only = @('python-app', 'node-app', 'dotnet-app', 'python-tests', 'node-tests', 'bun-mongoose-tests', 'dotnet-tests'),
    [string]$Uri,      # server for the *-app clients (default: the persistent instance on port 27017)
    [switch]$NoBuild,
    [switch]$Release
)

$ErrorActionPreference = 'Stop'
$here = $PSScriptRoot
$repo = Resolve-Path (Join-Path $here '..\..')
$resultsDir = Join-Path $here '.results'
New-Item -ItemType Directory -Force $resultsDir | Out-Null

if (-not $NoBuild) {
    Write-Host '== cargo build' -ForegroundColor Cyan
    $cargoArgs = @('build', '-p', 'localmongo') + $(if ($Release) { @('--release') } else { @() })
    & cargo @cargoArgs --manifest-path (Join-Path $repo 'Cargo.toml')
    if ($LASTEXITCODE) { throw 'cargo build failed' }
    $buildProfile = if ($Release) { 'release' } else { 'debug' }
    $env:LOCALMONGO_EXE = Join-Path $repo "target\$buildProfile\localmongo$(if ($IsWindows -or $env:OS -eq 'Windows_NT') { '.exe' })"
}

# Node is installed with fnm: load its environment when node is not already on PATH.
if (($Only -match '^node') -and -not (Get-Command node -ErrorAction SilentlyContinue) -and (Get-Command fnm -ErrorAction SilentlyContinue)) {
    fnm env --shell power-shell | Out-String | Invoke-Expression
    fnm use default --silent-if-unchanged *> $null
}
if (($Only -match '^node') -and -not (Get-Command node -ErrorAction SilentlyContinue)) {
    throw 'node was not found: install Node.js (for example with fnm) or leave node-app and node-tests out with -Only'
}

if (($Only -contains 'bun-mongoose-tests') -and -not (Get-Command bun -ErrorAction SilentlyContinue)) {
    throw 'bun was not found: install Bun (https://bun.sh) or leave bun-mongoose-tests out with -Only'
}

$appArgs = if ($Uri) { @('--uri', $Uri) } else { @() }
$exitCodes = [ordered]@{}

foreach ($project in $Only) {
    Write-Host "`n== $project" -ForegroundColor Cyan
    $json = Join-Path $resultsDir "$project.json"
    Remove-Item $json -ErrorAction SilentlyContinue
    Push-Location (Join-Path $here $project)
    try {
        switch ($project) {
            'python-app'   { uv run main.py --json $json @appArgs }
            'node-app'     {
                if (-not (Test-Path node_modules)) { npm install --no-audit --no-fund | Out-Host }
                node main.js --json $json @appArgs
            }
            'dotnet-app'   { dotnet run --verbosity quiet -- --json $json @appArgs }
            'python-tests' { uv run pytest -q }
            'node-tests'   {
                if (-not (Test-Path node_modules)) { npm install --no-audit --no-fund | Out-Host }
                npm test --silent
            }
            'bun-mongoose-tests' {
                if (-not (Test-Path node_modules)) { bun install | Out-Host }
                bun test
            }
            'dotnet-tests' { dotnet test --verbosity quiet }
        }
        $exitCodes[$project] = $LASTEXITCODE
    }
    finally {
        Pop-Location
    }
}

# Matrix of the app clients: one row per check, one column per client.
$runs = foreach ($project in ($Only | Where-Object { $_ -like '*-app' })) {
    $json = Join-Path $resultsDir "$project.json"
    if (Test-Path $json) { [pscustomobject]@{ Client = $project; Data = Get-Content $json -Raw | ConvertFrom-Json } }
}
if ($runs) {
    # Keep the order of the client with the most checks, so client-specific ones sit with the core checks.
    $names = $runs | Sort-Object { $_.Data.results.Count } -Descending | ForEach-Object { $_.Data.results.name } | Select-Object -Unique
    $short = @{ 'PASS' = 'ok'; 'FAIL' = 'FAIL'; 'MISSING' = '-'; 'NOW WORKS' = 'NEW' }
    $rows = foreach ($name in $names) {
        $row = [ordered]@{ Check = $name }
        foreach ($run in $runs) {
            $r = $run.Data.results | Where-Object name -EQ $name
            $row[$run.Client] = if ($r) { $short[$r.status] } else { '' }
        }
        [pscustomobject]$row
    }
    Write-Host "`n== Feature matrix   (ok = works, - = known gap, FAIL = regression, NEW = gap now works)" -ForegroundColor Cyan
    $runs | ForEach-Object { Write-Host "   $($_.Client): $($_.Data.client)" }
    $rows | Format-Table -AutoSize | Out-Host
}

Write-Host "`n== Summary" -ForegroundColor Cyan
foreach ($entry in $exitCodes.GetEnumerator()) {
    Write-Host ("   {0,-13} {1}" -f $entry.Key, $(if ($entry.Value -eq 0) { 'ok' } else { "FAILED (exit code $($entry.Value))" }))
}
$failed = @($exitCodes.GetEnumerator() | Where-Object Value -NE 0 | ForEach-Object Key)
if ($failed) {
    Write-Host "Failures in: $($failed -join ', ')" -ForegroundColor Red
    exit 1
}
Write-Host 'No regressions.' -ForegroundColor Green
