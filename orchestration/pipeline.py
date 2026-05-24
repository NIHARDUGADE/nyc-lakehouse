from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any, Sequence

from prefect import flow, get_run_logger, task

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DBT_PROJECT_DIR = PROJECT_ROOT / "dbt_project"
PYTHON = Path(sys.executable)
PROJECT_SCRIPT_DIRS = (
    PYTHON.parent,
    PROJECT_ROOT / ".venv311" / "Scripts",
)

RAW_YELLOW_ROOT = PROJECT_ROOT / "data" / "raw" / "yellow"
BRONZE_DELTA_TABLE = PROJECT_ROOT / "data" / "lake" / "bronze" / "yellow_trips"
BRONZE_CONTRACT = PROJECT_ROOT / "contracts" / "yellow_trips_bronze.yaml"

TLC_YEARS = (2022, 2023)
TLC_MONTHS = range(1, 13)


def project_command(name: str) -> str:
    executable_names = [name, f"{name}.exe", f"{name}.cmd", f"{name}.bat"]
    for scripts_dir in PROJECT_SCRIPT_DIRS:
        for executable_name in executable_names:
            candidate = scripts_dir / executable_name
            if candidate.exists():
                return str(candidate)

    resolved = shutil.which(name)
    if resolved:
        return resolved

    raise FileNotFoundError(
        f"Could not find `{name}`. Install project dependencies in the active environment first."
    )


def run_command(
    command: Sequence[str | Path],
    *,
    cwd: Path = PROJECT_ROOT,
    env: dict[str, str] | None = None,
) -> dict[str, Any]:
    logger = get_run_logger()
    command_text = " ".join(str(part) for part in command)
    logger.info("Running command: %s", command_text)

    process_env = os.environ.copy()
    if env:
        process_env.update(env)

    completed = subprocess.run(
        [str(part) for part in command],
        cwd=str(cwd),
        env=process_env,
        text=True,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
        check=False,
    )

    if completed.stdout:
        logger.info(completed.stdout.rstrip())
    if completed.stderr:
        log_method = logger.error if completed.returncode else logger.warning
        log_method(completed.stderr.rstrip())

    if completed.returncode != 0:
        raise RuntimeError(f"Command failed with exit code {completed.returncode}: {command_text}")

    return {
        "command": command_text,
        "returncode": completed.returncode,
        "stdout": completed.stdout,
        "stderr": completed.stderr,
    }


def expected_tlc_files(output_root: Path = RAW_YELLOW_ROOT) -> list[Path]:
    return [
        output_root / str(year) / f"yellow_tripdata_{year}-{month:02d}.parquet"
        for year in TLC_YEARS
        for month in TLC_MONTHS
    ]


@task(name="download_new_data", retries=3, retry_delay_seconds=60)
def download_new_data() -> dict[str, Any]:
    logger = get_run_logger()
    missing_files = [path for path in expected_tlc_files() if not path.exists()]

    if not missing_files:
        logger.info("No missing TLC Yellow Taxi parquet files found under %s.", RAW_YELLOW_ROOT)
        return {"missing_files": 0, "status": "skipped"}

    logger.info("Found %s missing TLC files. Starting downloader.", len(missing_files))
    result = run_command(
        [
            PYTHON,
            PROJECT_ROOT / "ingestion" / "download_tlc.py",
            "--output-root",
            RAW_YELLOW_ROOT,
            "--skip-existing",
        ]
    )
    result["missing_files"] = len(missing_files)
    return result


@task(name="ingest_bronze")
def ingest_bronze() -> dict[str, Any]:
    return run_command(
        [
            PYTHON,
            PROJECT_ROOT / "ingestion" / "ingest_bronze.py",
            "--source-root",
            RAW_YELLOW_ROOT,
            "--table-path",
            BRONZE_DELTA_TABLE,
        ]
    )


@task(name="validate_contract")
def validate_contract() -> dict[str, Any]:
    return run_command(
        [
            project_command("datacontract"),
            "test",
            BRONZE_CONTRACT,
        ],
        env={"PYTHONUTF8": "1", "PYTHONIOENCODING": "utf-8"},
    )


@task(name="run_dbt_silver")
def run_dbt_silver() -> dict[str, Any]:
    dbt = project_command("dbt")
    run_result = run_command(
        [
            dbt,
            "run",
            "--select",
            "silver.*",
            "--profiles-dir",
            ".",
        ],
        cwd=DBT_PROJECT_DIR,
    )
    test_result = run_command(
        [
            dbt,
            "test",
            "--select",
            "silver.*",
            "--profiles-dir",
            ".",
        ],
        cwd=DBT_PROJECT_DIR,
    )
    return {"run": run_result, "test": test_result}


@task(name="run_dbt_gold")
def run_dbt_gold() -> dict[str, Any]:
    return run_command(
        [
            project_command("dbt"),
            "run",
            "--select",
            "gold.*",
            "--profiles-dir",
            ".",
        ],
        cwd=DBT_PROJECT_DIR,
    )


@task(name="run_quality_checks")
def run_quality_checks() -> dict[str, Any]:
    return run_command([PYTHON, PROJECT_ROOT / "observability" / "ge_suite.py"])


@task(name="detect_anomalies")
def detect_anomalies() -> dict[str, Any]:
    return run_command([PYTHON, PROJECT_ROOT / "observability" / "anomaly_detector.py", "--replace"])


@flow(name="nyc_lakehouse_pipeline")
def nyc_lakehouse_pipeline() -> dict[str, Any]:
    download_future = download_new_data.submit()
    bronze_future = ingest_bronze.submit(wait_for=[download_future])
    contract_future = validate_contract.submit(wait_for=[bronze_future])
    silver_future = run_dbt_silver.submit(wait_for=[contract_future])
    gold_future = run_dbt_gold.submit(wait_for=[silver_future])
    quality_future = run_quality_checks.submit(wait_for=[gold_future])
    anomaly_future = detect_anomalies.submit(wait_for=[quality_future])

    return {
        "download_new_data": download_future.result(),
        "ingest_bronze": bronze_future.result(),
        "validate_contract": contract_future.result(),
        "run_dbt_silver": silver_future.result(),
        "run_dbt_gold": gold_future.result(),
        "run_quality_checks": quality_future.result(),
        "detect_anomalies": anomaly_future.result(),
    }


if __name__ == "__main__":
    nyc_lakehouse_pipeline()
