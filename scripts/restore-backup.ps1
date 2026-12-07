<#
.SYNOPSIS
  Restores a `mongodump` folder (for example one taken from a Docker MongoDB) into a LocalMongo instance.

.DESCRIPTION
  Wraps `localmongo restore`. It reads <dump>\<db>\<collection>.bson and the matching .metadata.json,
  inserts the documents and recreates the indexes. The admin, config and local databases are skipped.
  It never overwrites data unless you pass -Drop; without it, restoring over existing documents stops
  with a duplicate key error.

.EXAMPLE
  .\restore-backup.ps1 -DumpPath C:\backups\mydump
  Restores every database of the dump into the "default" instance.

.EXAMPLE
  .\restore-backup.ps1 -DumpPath C:\backups\mydump -Database mygame -Drop -Instance dev
#>
[CmdletBinding()]
param(
    # Folder that contains one sub-folder per database (the output of `mongodump --out`).
    [Parameter(Mandatory)]
    [string]$DumpPath,
    # Restore only this database (default: all of them).
    [string]$Database,
    # Drop each collection before restoring it.
    [switch]$Drop,
    # LocalMongo instance to restore into.
    [string]$Instance = 'default',
    # Or any connection string instead of an instance.
    [string]$Uri
)

$ErrorActionPreference = 'Stop'

$repo = Split-Path -Parent $PSScriptRoot
$exe = @(
    (Join-Path $repo 'target\release\localmongo.exe'),
    (Get-Command localmongo -ErrorAction SilentlyContinue).Source
) | Where-Object { $_ -and (Test-Path $_) } | Select-Object -First 1
if (-not $exe) { throw 'localmongo.exe not found. Build it with `cargo build --release` or add it to PATH.' }
if (-not (Test-Path $DumpPath -PathType Container)) { throw "Dump folder not found: $DumpPath" }

$cliArgs = @('restore', $DumpPath)
if ($Database) { $cliArgs += @("--db", $Database) }
if ($Drop) { $cliArgs += '--drop' }
if ($Uri) { $cliArgs += @('--uri', $Uri) } else { $cliArgs += @('--instance', $Instance) }

& $exe @cliArgs
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
Write-Host 'Done. Connect with: ' -NoNewline
if ($Uri) { Write-Host $Uri } else { & $exe list | Select-String "^$([regex]::Escape($Instance))\s" }
