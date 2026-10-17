param (
    [Parameter(Mandatory=$true)]
    [ValidateSet('up', 'down', 'status', 'demo', 'test', 'eval-tools', 'build-streams')]
    [string]$Target
)

$ErrorActionPreference = 'Stop'
$ProjectRoot = $PSScriptRoot
$InfraScriptsDir = Join-Path $ProjectRoot "infra\scripts"

function Write-Color {
    param([string]$Text, [ConsoleColor]$Color)
    Write-Host $Text -ForegroundColor $Color
}

switch ($Target) {
    'up' {
        Write-Color "Starting infrastructure..." -Color Green
        & (Join-Path $InfraScriptsDir "start_infra.ps1")
        # Build streams JAR if needed and start sink
    }
    'down' {
        Write-Color "Stopping infrastructure..." -Color Yellow
        & (Join-Path $InfraScriptsDir "stop_infra.ps1")
    }
    'status' {
        Write-Color "Checking infrastructure status..." -Color Cyan
        & (Join-Path $InfraScriptsDir "check_memory.ps1")
    }
    'demo' {
        Write-Color "Running fixture replay..." -Color Magenta
    }
    'test' {
        Write-Color "Running tests..." -Color Blue
    }
    'eval-tools' {
        Write-Color "Running experiments..." -Color Blue
    }
    'build-streams' {
        Write-Color "Building streams..." -Color Blue
    }
}
