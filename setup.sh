#!/usr/bin/env bash
# Usage:
#   ./setup.sh
#
# Description:
#   Creates the virtual environment, installs Python dependencies, prepares the dbt profile,
#   installs dbt packages, and downloads the NYC TLC source data for local development.
#
# Notes:
#   Make the Unix scripts executable first:
#     chmod +x setup.sh run.sh
#
# Related run flags:
#   See ./run.sh for --skip-ingestion, --dashboard-only, --full-refresh, and --ci.

set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_ROOT"

GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m'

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

find_python() {
  if command -v python3 >/dev/null 2>&1; then
    echo "python3"
    return
  fi

  if command -v python >/dev/null 2>&1; then
    echo "python"
    return
  fi

  fail_step "Python 3 was not found on PATH."
}

PYTHON_BIN="$(find_python)"

if [[ "$(uname -s)" == "Linux" ]] && ! "$PYTHON_BIN" -c "import venv" >/dev/null 2>&1; then
  print_status "$RED" "[FAILED] Python venv support is missing on this Linux machine."
  if command -v apt-get >/dev/null 2>&1; then
    printf "Install it with: sudo apt-get update && sudo apt-get install -y python3-venv\n" >&2
  else
    printf "Install the OS package that provides the Python venv module, then rerun setup.sh.\n" >&2
  fi
  exit 1
fi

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

install_dbt_packages() {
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

if [[ ! -d .venv ]]; then
  run_step "Creating virtual environment" "$PYTHON_BIN" -m venv .venv
else
  print_status "$GREEN" "[SUCCESS] Reusing existing .venv"
fi

print_status "$YELLOW" "[IN PROGRESS] Activating virtual environment"
if source .venv/bin/activate; then
  print_status "$GREEN" "[SUCCESS] Activated virtual environment"
else
  fail_step "Activating virtual environment"
fi

run_step "Upgrading pip" python -m pip install --upgrade pip
run_step "Installing Python dependencies" python -m pip install -r requirements.txt

ensure_dbt_profile
install_dbt_packages

run_step "Downloading NYC TLC data" python ingestion/download_tlc.py --skip-existing
