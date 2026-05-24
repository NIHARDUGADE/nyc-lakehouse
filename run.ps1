<#
Usage:
  .\run.ps1 [-SkipIngestion] [-DashboardOnly] [-FullRefresh]

Flags:
  -SkipIngestion   Skip bronze ingestion and use the existing local bronze data.
  -DashboardOnly   Start the Streamlit dashboard without running the pipeline steps.
  -FullRefresh     Pass --full-refresh to dbt run for incremental model rebuilds.

Description:
  Runs the local NYC Lakehouse workflow in this order:
  bronze ingestion -> datacontract test -> dbt seed -> dbt run -> dbt test ->
  Great Expectations -> anomaly detection -> Streamlit dashboard

Notes:
  If PowerShell blocks script execution, run this once in a PowerShell session:
    Set-ExecutionPolicy -Scope CurrentUser RemoteSigned
#>

param(
    [switch]$SkipIngestion,
    [switch]$DashboardOnly,
    [switch]$FullRefresh
)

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
        Fail-Step "Virtual environment activation script was not found at .venv\Scripts\Activate.ps1. Run .\setup.ps1 first."
    }

    Write-Status Yellow "[IN PROGRESS] Activating virtual environment"
    . ".\.venv\Scripts\Activate.ps1"
    Write-Status Green "[SUCCESS] Activated virtual environment"
}

function Ensure-DbtPackages {
    if (Test-Path "dbt_project\dbt_packages") {
        Write-Status Green "[SUCCESS] Reusing existing dbt packages"
        return
    }

    Write-Status Yellow "[IN PROGRESS] Installing dbt packages"
    Set-Location ".\dbt_project"
    dbt deps
    if ($LASTEXITCODE -ne 0) {
        Set-Location ".."
        Fail-Step "Installing dbt packages (exit code $LASTEXITCODE)"
    }
    Set-Location ".."
    Write-Status Green "[SUCCESS] Installing dbt packages"
}

Activate-Venv
Ensure-DbtProfile
Ensure-DbtPackages

$env:PYTHONUTF8 = "1"
$env:PYTHONIOENCODING = "utf-8"

if ($DashboardOnly) {
    Write-Status Yellow "[IN PROGRESS] Launching Streamlit dashboard"
    streamlit run "serving\dashboard.py"
    if ($LASTEXITCODE -ne 0) {
        Fail-Step "Launching Streamlit dashboard (exit code $LASTEXITCODE)"
    }
    Write-Status Green "[SUCCESS] Streamlit dashboard exited cleanly"
    exit 0
}

if ($SkipIngestion) {
    Write-Status Yellow "[IN PROGRESS] Skipping bronze ingestion by request"
    Write-Status Green "[SUCCESS] Bronze ingestion skipped"
}
else {
    Invoke-ExternalStep "Running bronze ingestion" {
        python "ingestion\ingest_bronze.py"
    }
}

Invoke-ExternalStep "Validating bronze data contract" {
    datacontract test "contracts\yellow_trips_bronze.yaml"
}

Write-Status Yellow "[IN PROGRESS] Running dbt seed, dbt run, and dbt test"
Set-Location ".\dbt_project"

dbt seed --select stg_weather --profiles-dir .
if ($LASTEXITCODE -ne 0) {
    Set-Location ".."
    Fail-Step "Running dbt seed (exit code $LASTEXITCODE)"
}

$dbtRunArgs = @(
    "run",
    "--select",
    "silver.*",
    "gold.*",
    "--profiles-dir",
    "."
)

if ($FullRefresh) {
    $dbtRunArgs += "--full-refresh"
}

& dbt @dbtRunArgs
if ($LASTEXITCODE -ne 0) {
    Set-Location ".."
    Fail-Step "Running dbt models (exit code $LASTEXITCODE)"
}

dbt test --select silver.* gold.* --profiles-dir .
if ($LASTEXITCODE -ne 0) {
    Set-Location ".."
    Fail-Step "Running dbt tests (exit code $LASTEXITCODE)"
}

Set-Location ".."
Write-Status Green "[SUCCESS] Running dbt seed, dbt run, and dbt test"

Invoke-ExternalStep "Running Great Expectations validation" {
    python "observability\ge_suite.py"
}

Invoke-ExternalStep "Running anomaly detection" {
    python "observability\anomaly_detector.py" --replace
}

Write-Status Yellow "[IN PROGRESS] Launching Streamlit dashboard"
streamlit run "serving\dashboard.py"
if ($LASTEXITCODE -ne 0) {
    Fail-Step "Launching Streamlit dashboard (exit code $LASTEXITCODE)"
}
Write-Status Green "[SUCCESS] Streamlit dashboard exited cleanly"
