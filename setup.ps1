<#
Usage:
  .\setup.ps1

Description:
  Creates the virtual environment, installs Python dependencies, prepares the dbt profile,
  installs dbt packages, and downloads the NYC TLC source data for local development.

Notes:
  If PowerShell blocks script execution, run this once in a PowerShell session:
    Set-ExecutionPolicy -Scope CurrentUser RemoteSigned

Related run flags:
  See .\run.ps1 for -SkipIngestion, -DashboardOnly, and -FullRefresh.
#>

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$ProjectRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $ProjectRoot

function Write-Status {
    param(
        [ValidateSet("Green", "Red", "Yellow")]
        [string]$Color,
        [string]$Message
    )

    Write-Host $Message -ForegroundColor $Color
}

function Fail-Step {
    param([string]$Message)

    Write-Status Red "[FAILED] $Message"
    exit 1
}

function Invoke-ExternalStep {
    param(
        [string]$Message,
        [scriptblock]$Command
    )

    Write-Status Yellow "[IN PROGRESS] $Message"
    & $Command
    if ($LASTEXITCODE -ne 0) {
        Fail-Step "$Message (exit code $LASTEXITCODE)"
    }
    Write-Status Green "[SUCCESS] $Message"
}

function Get-PythonLauncher {
    if (Get-Command py -ErrorAction SilentlyContinue) {
        return @("py", "-3.11")
    }

    if (Get-Command python -ErrorAction SilentlyContinue) {
        return @("python")
    }

    Fail-Step "Python 3.11 or newer was not found on PATH."
}

function Ensure-DbtProfile {
    Write-Status Yellow "[IN PROGRESS] Ensuring dbt profile"

    New-Item -ItemType Directory -Force "data\lake\.duckdb_extensions" | Out-Null

    if (-not (Test-Path "dbt_project\profiles.yml")) {
        @"
nyc_lakehouse:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: ../data/lake/warehouse.duckdb
      schema: silver
      threads: 4
      extensions:
        - delta
      settings:
        extension_directory: ../data/lake/.duckdb_extensions
"@ | Set-Content -Path "dbt_project\profiles.yml" -Encoding UTF8
        Write-Status Green "[SUCCESS] Created dbt_project\profiles.yml"
        return
    }

    Write-Status Green "[SUCCESS] Reusing existing dbt_project\profiles.yml"
}

function Activate-Venv {
    if (-not (Test-Path ".venv\Scripts\Activate.ps1")) {
        Fail-Step "Virtual environment activation script was not found at .venv\Scripts\Activate.ps1"
    }

    Write-Status Yellow "[IN PROGRESS] Activating virtual environment"
    . ".\.venv\Scripts\Activate.ps1"
    Write-Status Green "[SUCCESS] Activated virtual environment"
}

$pythonLauncher = Get-PythonLauncher

if (-not (Test-Path ".venv")) {
    Invoke-ExternalStep "Creating virtual environment" {
        if ($pythonLauncher.Length -eq 2) {
            & $pythonLauncher[0] $pythonLauncher[1] -m venv ".venv"
        }
        else {
            & $pythonLauncher[0] -m venv ".venv"
        }
    }
}
else {
    Write-Status Green "[SUCCESS] Reusing existing .venv"
}

Activate-Venv

Invoke-ExternalStep "Upgrading pip" {
    python -m pip install --upgrade pip
}

Invoke-ExternalStep "Installing Python dependencies" {
    python -m pip install -r "requirements.txt"
}

Ensure-DbtProfile

Write-Status Yellow "[IN PROGRESS] Installing dbt packages"
Set-Location ".\dbt_project"
dbt deps
if ($LASTEXITCODE -ne 0) {
    Set-Location ".."
    Fail-Step "Installing dbt packages (exit code $LASTEXITCODE)"
}
Set-Location ".."
Write-Status Green "[SUCCESS] Installing dbt packages"

Invoke-ExternalStep "Downloading NYC TLC data" {
    python "ingestion\download_tlc.py" --skip-existing
}
