#!/usr/bin/env bash
# Usage:
#   ./run.sh [--skip-ingestion] [--dashboard-only] [--full-refresh] [--ci]
#
# Flags:
#   --skip-ingestion   Skip bronze ingestion and use the existing local bronze data.
#   --dashboard-only   Start the Streamlit dashboard without running the pipeline steps.
#   --full-refresh     Pass --full-refresh to dbt run for incremental model rebuilds.
#   --ci               Run headlessly without Streamlit. Intended for Linux and GitHub Actions use.
#
# Description:
#   Runs the local NYC Lakehouse workflow in this order:
#   bronze ingestion -> datacontract test -> dbt seed -> dbt run -> dbt test ->
#   Great Expectations -> anomaly detection -> Streamlit dashboard
#
# Notes:
#   Make the Unix scripts executable first:
#     chmod +x setup.sh run.sh

set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_ROOT"

GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m'

SKIP_INGESTION=false
DASHBOARD_ONLY=false
FULL_REFRESH=false
CI_MODE=false

while [[ $# -gt 0 ]]; do
  case "$1" in
    --skip-ingestion)
      SKIP_INGESTION=true
      ;;
    --dashboard-only)
      DASHBOARD_ONLY=true
      ;;
    --full-refresh)
      FULL_REFRESH=true
      ;;
    --ci)
      CI_MODE=true
      ;;
    -h|--help)
      sed -n '1,18p' "$0"
      exit 0
      ;;
    *)
      printf "Unknown option: %s\n" "$1" >&2
      exit 1
      ;;
  esac
  shift
done

if [[ "$DASHBOARD_ONLY" == true && "$CI_MODE" == true ]]; then
  printf "The --dashboard-only and --ci flags cannot be used together.\n" >&2
  exit 1
fi

print_status() {
  local color="$1"
  local message="$2"
  printf "%b%s%b\n" "$color" "$message" "$NC"
}

fail_step() {
  local message="$1"
  print_status "$RED" "[FAILED] $message"
  exit 1
}

run_step() {
  local message="$1"
  shift

  print_status "$YELLOW" "[IN PROGRESS] $message"
  if "$@"; then
    print_status "$GREEN" "[SUCCESS] $message"
  else
    fail_step "$message"
  fi
}

ensure_dbt_profile() {
  print_status "$YELLOW" "[IN PROGRESS] Ensuring dbt profile"
  mkdir -p data/lake/.duckdb_extensions

  if [[ ! -f dbt_project/profiles.yml ]]; then
    cat > dbt_project/profiles.yml <<'EOF'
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
EOF
    print_status "$GREEN" "[SUCCESS] Created dbt_project/profiles.yml"
    return
  fi

  print_status "$GREEN" "[SUCCESS] Reusing existing dbt_project/profiles.yml"
}

ensure_dbt_packages() {
  if [[ -d dbt_project/dbt_packages ]]; then
    print_status "$GREEN" "[SUCCESS] Reusing existing dbt packages"
    return
  fi

  print_status "$YELLOW" "[IN PROGRESS] Installing dbt packages"
  cd dbt_project
  if dbt deps; then
    cd ..
    print_status "$GREEN" "[SUCCESS] Installing dbt packages"
  else
    local exit_code=$?
    cd ..
    fail_step "Installing dbt packages (exit code $exit_code)"
  fi
}

run_dbt_steps() {
  local run_exit_code=0
  local test_exit_code=0
  local seed_exit_code=0

  print_status "$YELLOW" "[IN PROGRESS] Running dbt seed, dbt run, and dbt test"
  cd dbt_project

  if dbt seed --select stg_weather --profiles-dir .; then
    :
  else
    seed_exit_code=$?
    cd ..
    fail_step "Running dbt seed (exit code $seed_exit_code)"
  fi

  if [[ "$FULL_REFRESH" == true ]]; then
    if dbt run --select 'silver.*' 'gold.*' --full-refresh --profiles-dir .; then
      :
    else
      run_exit_code=$?
      cd ..
      fail_step "Running dbt models (exit code $run_exit_code)"
    fi
  else
    if dbt run --select 'silver.*' 'gold.*' --profiles-dir .; then
      :
    else
      run_exit_code=$?
      cd ..
      fail_step "Running dbt models (exit code $run_exit_code)"
    fi
  fi

  if dbt test --select 'silver.*' 'gold.*' --profiles-dir .; then
    :
  else
    test_exit_code=$?
    cd ..
    fail_step "Running dbt tests (exit code $test_exit_code)"
  fi

  cd ..
  print_status "$GREEN" "[SUCCESS] Running dbt seed, dbt run, and dbt test"
}

if [[ ! -f .venv/bin/activate ]]; then
  fail_step "Virtual environment activation script was not found at .venv/bin/activate. Run ./setup.sh first."
fi

print_status "$YELLOW" "[IN PROGRESS] Activating virtual environment"
if source .venv/bin/activate; then
  print_status "$GREEN" "[SUCCESS] Activated virtual environment"
else
  fail_step "Activating virtual environment"
fi

export PYTHONUTF8=1
export PYTHONIOENCODING=utf-8

ensure_dbt_profile
ensure_dbt_packages

if [[ "$DASHBOARD_ONLY" == true ]]; then
  print_status "$YELLOW" "[IN PROGRESS] Launching Streamlit dashboard"
  if streamlit run serving/dashboard.py; then
    print_status "$GREEN" "[SUCCESS] Streamlit dashboard exited cleanly"
  else
    fail_step "Launching Streamlit dashboard"
  fi
  exit 0
fi

if [[ "$SKIP_INGESTION" == true ]]; then
  print_status "$YELLOW" "[IN PROGRESS] Skipping bronze ingestion by request"
  print_status "$GREEN" "[SUCCESS] Bronze ingestion skipped"
else
  run_step "Running bronze ingestion" python ingestion/ingest_bronze.py
fi

run_step "Validating bronze data contract" datacontract test contracts/yellow_trips_bronze.yaml
run_dbt_steps
run_step "Running Great Expectations validation" python observability/ge_suite.py
run_step "Running anomaly detection" python observability/anomaly_detector.py --replace

if [[ "$CI_MODE" == true ]]; then
  print_status "$GREEN" "[SUCCESS] CI mode enabled; skipping Streamlit dashboard"
  exit 0
fi

print_status "$YELLOW" "[IN PROGRESS] Launching Streamlit dashboard"
if streamlit run serving/dashboard.py; then
  print_status "$GREEN" "[SUCCESS] Streamlit dashboard exited cleanly"
else
  fail_step "Launching Streamlit dashboard"
fi
