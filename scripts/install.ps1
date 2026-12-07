<#
.SYNOPSIS
    Installs LocalMongo, or updates it when it is already installed.

.DESCRIPTION
    Runs `cargo install --path crates/cli --force`, which builds a release binary and copies it
    to ~/.cargo/bin (already on the PATH when Rust was installed with rustup).

    Windows cannot replace an executable that is running, so instances started by the installed
    copy are stopped first and started again afterwards. Their data is not touched.

.EXAMPLE
    ./scripts/install.ps1
#>
$ErrorActionPreference = 'Stop'
$repo = Resolve-Path (Join-Path $PSScriptRoot '..')

$installed = Get-Command localmongo -ErrorAction SilentlyContinue
$wasRunning = @()
if ($installed) {
    Write-Host "Updating $($installed.Source)" -ForegroundColor Cyan
    # `localmongo list` prints: NAME STATUS PORT CONNECTION STRING
    $wasRunning = @(& localmongo list | Select-Object -Skip 1 |
        Where-Object { $_ -match '^(\S+)\s+running\s' } | ForEach-Object { $Matches[1] })
    foreach ($name in $wasRunning) {
        Write-Host "Stopping instance '$name'"
        & localmongo stop $name | Out-Null
    }
} else {
    Write-Host 'Installing LocalMongo' -ForegroundColor Cyan
}

try {
    & cargo install --path (Join-Path $repo 'crates\cli') --force --locked
    if ($LASTEXITCODE) { throw 'cargo install failed' }
}
finally {
    # Bring back the instances that were running, even when the install failed (old binary).
    $cmd = Get-Command localmongo -ErrorAction SilentlyContinue
    if ($cmd) {
        foreach ($name in $wasRunning) {
            Write-Host "Starting instance '$name'"
            & localmongo start $name | Out-Null
        }
    }
}

$cmd = Get-Command localmongo -ErrorAction SilentlyContinue
if (-not $cmd) {
    Write-Warning "Installed, but 'localmongo' is not on the PATH. Add $HOME\.cargo\bin to it and open a new terminal."
    exit 1
}
Write-Host "Done: $($cmd.Source)" -ForegroundColor Green
