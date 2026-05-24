# NYC Taxi Lakehouse

Production-grade local lakehouse pipeline for NYC TLC Yellow Taxi data using Delta Lake, DuckDB, dbt, Prefect, Great Expectations, and CI-tested analytics engineering.

[![CI](https://github.com/dugadenihar80/nyc-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/dugadenihar80/nyc-lakehouse/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-1.10-FF694B?logo=dbt&logoColor=white)
![DuckDB](https://img.shields.io/badge/DuckDB-1.5+-FFF000?logo=duckdb&logoColor=black)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-1.6+-003366)
![Prefect](https://img.shields.io/badge/Prefect-3.7+-024DFD?logo=prefect&logoColor=white)

## What This Project Is

This project is a production-style lakehouse pipeline built on NYC TLC Yellow Taxi trip data for 2022 and 2023. The dataset is 24 monthly Parquet files with a 3GB+ working set once scanned and materialized through the lakehouse layers. It is intentionally local-first: the pipeline runs on a laptop, but the design follows the same reliability boundaries used in cloud data platforms.

The architecture uses a medallion pattern: bronze -> silver -> gold. Bronze is the raw immutable history stored as a Delta Lake table, including source-file and batch metadata for replayability. Silver is the trusted, typed, quality-filtered trip fact table where bad timestamps, invalid fares, out-of-range distances, and unstable passenger counts are handled consistently. Gold is the business-ready layer with daily revenue, hourly zone demand, weather impact, anomaly outputs, and semantic metric definitions.

The core engineering goal is to treat data movement, transformation, validation, orchestration, and serving as one system. Ingestion is auditable, transformations are versioned and tested, quality rules are executable, failures are surfaced in CI, and the serving layer reads from modeled facts rather than from raw files.

## Why These Technology Choices

| Technology | Problem it solves in this project |
| --- | --- |
| Delta Lake over raw Parquet | Raw Parquet is a file format, not a table protocol. Delta Lake adds ACID commits, snapshot isolation, time travel, and schema evolution so a failed write cannot leave the bronze table half-mutated and schema drift can be handled deliberately. |
| DuckDB over Spark | Spark is useful when the workload needs a distributed cluster. This project needs fast in-process OLAP over local Parquet and Delta data without cluster startup, JVM overhead, or cloud infrastructure. DuckDB gives laptop-scale performance while preserving SQL portability. |
| dbt over custom ETL scripts | Transformation logic belongs in version-controlled SQL models with documentation, tests, materialization strategies, and dependency graphs. dbt makes the silver and gold layers reviewable and reproducible instead of hiding business rules inside custom Python loops. |
| Prefect over cron | Cron can launch commands, but it cannot model the pipeline as a task graph with retries, logs, parameters, failure boundaries, and observable state. Prefect makes dependencies explicit: bronze must complete before contracts, contracts before silver, silver before gold, and gold before quality checks. |
| Great Expectations | Quality checks are codified as executable suites instead of ad-hoc SQL run after an incident. The CI workflow runs the suite against a real TLC sample so invalid distributions, missing values, and broken assumptions fail before code merges. |
| Data contracts | Contracts define the producer-consumer agreement for the bronze table: required fields, types, value ranges, freshness expectations, and SQL quality assertions. That catches breaking source changes before they propagate to analysts and dashboards. |
| OpenLineage + Marquez | Logs tell you that a task failed; lineage tells you what the failure affects. The project includes OpenLineage as the lineage emitter dependency and uses explicit ingestion, dbt, and quality boundaries that can publish to Marquez for queryable answers to "which raw file, model, test, and dashboard are downstream of this break?" |

## Architecture Diagram

![Architecture](docs/architecture.png)

_Caption: NYC TLC Parquet files land in local raw storage, are committed to a Delta Lake bronze table, validated with contracts and Great Expectations, transformed by dbt into silver and gold DuckDB models, orchestrated by Prefect, observed through audit/anomaly tables, and served through Streamlit and API/reporting surfaces._

## What Problems This Solves

| Real-world data engineering problem | How this project addresses it |
| --- | --- |
| Partial writes corrupting tables | Bronze writes go through Delta Lake commits instead of loose Parquet folder mutations. A failed append does not become a silently visible table state. |
| Late-arriving data creating duplicates | Ingestion records `_ingested_at`, `_source_file`, `_source_row_number`, and `_batch_id`; dbt silver uses an incremental `delete+insert` strategy with a deterministic surrogate key so replay behavior is explicit. The CDC simulator also exposes where a production source needs a stable event or trip key for true update semantics. |
| Schema drift breaking downstream models | The bronze CDC simulation appends rows with a new `congestion_surcharge_v2` column using Delta schema merge, and the silver model is configured with `on_schema_change='sync_all_columns'`. Drift becomes a tested condition instead of an accidental outage. |
| Silent data quality failures | dbt tests enforce relational constraints and accepted ranges, while Great Expectations validates monthly batch distributions such as fare percentiles, trip-distance bounds, duration means, and passenger-count domains. |
| No visibility into what data flows where | Prefect provides task-level run visibility, dbt provides model lineage, audit tables persist operational outcomes, and OpenLineage/Marquez are the lineage backend choice for cross-tool dependency queries. |

## CDC Simulation

Change Data Capture is the pattern of propagating row-level source changes such as inserts, updates, and deletes instead of repeatedly reprocessing whole tables. It matters in production because real operational systems do not deliver clean append-only facts. Payments get corrected, trips arrive late, upstream systems backfill, and source schemas evolve while downstream consumers still expect consistent tables.

This project stress-tests those conditions with `ingestion/simulate_cdc.py`. The simulator samples active rows from the bronze Delta snapshot, appends synthetic `UPDATE` events with adjusted fare values, adds late-arriving event timestamps, and writes schema-drift rows with a new `congestion_surcharge_v2` field. The goal is to force the lakehouse to prove that append handling, schema evolution, incremental dbt models, and quality checks can survive production-shaped change.

Run the simulation after bronze ingestion:

```powershell
python ingestion\simulate_cdc.py --update-rows 1000 --drift-rows 200
```

Expected output:

```text
CDC simulation
UPDATE rows appended with _cdc_operation and _event_time
INSERT rows appended with congestion_surcharge_v2
Delta table version: <new_version>
```

## How To Run Locally In 5 Minutes

There are now two ways to run the project locally:

1. Use the automation scripts for first-time setup and daily runs.
2. Use the raw commands directly if you want to inspect each stage yourself.

The scripted path is the default operational entrypoint. It encapsulates environment activation, dbt profile setup, dbt package installation, bronze ingestion, quality checks, anomaly detection, and dashboard startup with failure-aware exit codes.

### Scripted Commands

Windows PowerShell:

```powershell
# If local PowerShell policy blocks script execution:
# Set-ExecutionPolicy -Scope CurrentUser RemoteSigned

.\setup.ps1
.\run.ps1

.\run.ps1 -SkipIngestion
.\run.ps1 -DashboardOnly
.\run.ps1 -FullRefresh
```

macOS / Linux:

```bash
# Make the scripts executable once
chmod +x setup.sh run.sh

./setup.sh
./run.sh

./run.sh --skip-ingestion
./run.sh --dashboard-only
./run.sh --full-refresh
./run.sh --ci
```

Makefile convenience wrapper for macOS / Linux:

```bash
make setup
make run
make skip
make dashboard
make refresh
make ci
make help
```

### Manual Commands

These are the manual PowerShell commands in order. The first full TLC download is network-bound; reruns are the five-minute path because `--skip-existing` reuses cached files.

```powershell
git clone https://github.com/dugadenihar80/nyc-lakehouse.git
cd nyc-lakehouse

py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1

python -m pip install --upgrade pip
python -m pip install -r requirements.txt

python ingestion\download_tlc.py --skip-existing --concurrency 4
python ingestion\ingest_bronze.py

cd dbt_project
dbt deps
dbt seed --select stg_weather --profiles-dir .
dbt run --select silver.* gold.* --profiles-dir .
dbt test --select silver.* gold.* --profiles-dir .
cd ..

python observability\ge_suite.py
python observability\anomaly_detector.py --replace

streamlit run serving\dashboard.py
```

Expected output snippets:

```text
Downloaded <bytes> across 24 files.

Bronze ingestion
Wrote <row_count> rows from 24 files.

Completed successfully
Done. PASS=<n> WARN=0 ERROR=0 SKIP=0 TOTAL=<n>

Great Expectations Monthly Validation
Success: PASS

You can now view your Streamlit app in your browser.
Local URL: http://localhost:8501
```

## Project Structure

```text
nyc-lakehouse/
|-- .github/
|   `-- workflows/
|       `-- ci.yml                  # Pull request CI for sample ingestion, dbt, GE, and PR test summaries.
|-- contracts/
|   |-- yellow_trips_bronze.yaml    # Data contract for the bronze Delta table.
|   `-- trips.contract.yml          # Additional raw trips contract example.
|-- data/
|   |-- raw/yellow/                 # Downloaded TLC source Parquet files, partitioned by year.
|   |-- lake/bronze/yellow_trips/   # Delta Lake bronze table and transaction log.
|   |-- lake/warehouse.duckdb       # Local DuckDB warehouse for silver, gold, audits, and anomalies.
|   `-- external/tlc_zones/         # TLC zone shapefile assets used by the dashboard map.
|-- dbt_project/
|   |-- models/silver/              # Trusted trip model with typing, filtering, and incremental strategy.
|   |-- models/gold/                # Revenue, demand, weather impact, and MetricFlow semantic models.
|   |-- models/marts/               # Additional mart-level facts.
|   |-- macros/                     # Surrogate key and audit column helpers.
|   |-- seeds/                      # Small reference data such as weather sample inputs.
|   |-- packages.yml                # dbt package dependencies.
|   `-- profiles.example.yml        # Example DuckDB profile.
|-- ingestion/
|   |-- download_tlc.py             # Async downloader for 2022-2023 TLC monthly Parquet files.
|   |-- ingest_bronze.py            # Schema-checked Parquet-to-Delta bronze ingestion.
|   |-- simulate_cdc.py             # Synthetic CDC updates, late-arriving rows, and schema drift.
|   |-- cli.py                      # Typer CLI entrypoint.
|   |-- config.py                   # Shared ingestion configuration.
|   `-- load.py                     # Loading utilities.
|-- observability/
|   |-- ge_suite.py                 # Great Expectations validation for monthly silver batches.
|   |-- anomaly_detector.py         # Revenue anomaly detection over gold facts.
|   |-- audit_logger.py             # DuckDB-backed operational audit logging.
|   |-- metrics.py                  # Shared metric utilities.
|   |-- gx/                         # Great Expectations file context.
|   `-- reports/                    # Validation reports emitted as JSON.
|-- orchestration/
|   |-- pipeline.py                 # Prefect flow for download -> bronze -> contracts -> dbt -> quality.
|   |-- assets.py                   # Orchestration asset definitions.
|   `-- definitions.py              # Orchestration entry definitions.
|-- serving/
|   |-- dashboard.py                # Streamlit dashboard over gold facts and anomaly outputs.
|   |-- api.py                      # FastAPI serving surface.
|   `-- reports/                    # Markdown report assets.
|-- streamlit_logs/                 # Local dashboard run logs.
|-- tests/
|   `-- test_project_structure.py   # Structural smoke tests for repo integrity.
|-- warehouse/                      # Local DuckDB artifacts from earlier runs.
|-- pyproject.toml                  # Project metadata and tooling configuration.
|-- requirements.txt                # Runtime dependency pins for local and CI runs.
`-- README.md                       # Project documentation.
```

## Key Learnings

1. I discovered that DuckDB can read Delta snapshots directly through `delta_scan`, which let me keep bronze durable without introducing Spark just to run local analytics SQL.
2. I learned that dbt incremental models with `delete+insert` are only as correct as their `unique_key`; the silver surrogate key makes replay behavior deterministic and shows why production CDC needs a stable source event or trip identifier.
3. I found that schema drift should be tested on purpose. Appending `congestion_surcharge_v2` through the CDC simulator proved that Delta schema merge and dbt `on_schema_change='sync_all_columns'` prevent downstream models from failing on additive columns.
4. I replaced ad-hoc validation queries with layered checks: dbt tests catch model constraints, Great Expectations catches monthly distribution issues, and data contracts define what the bronze producer is allowed to change.
5. I learned that audit logs need to be modeled as data. Recording function name, status, row counts, timestamps, and error messages in DuckDB made ingestion failures queryable instead of buried in terminal output.
6. I discovered that useful CI for data pipelines needs production-shaped data, not toy fixtures. The workflow downloads a real TLC month so ingestion, Delta writes, dbt models, and quality suites run against the same file format and schema used locally.

## What I Would Add With More Time

- Real Kafka CDC with Debezium so inserts, updates, and deletes come from an operational log instead of a simulator.
- dbt Semantic Layer with MetricFlow served behind governed metric APIs so dashboard definitions and analyst queries share the same metric contracts.
- Cost-aware query optimization that tracks scan volume, model runtime, and materialization tradeoffs before promoting large transformations.
- Real-time anomaly alerting through PagerDuty or Slack, backed by severity rules, run context, and links to affected lineage.
- Docker Compose for DuckDB, Prefect, Marquez, and the dashboard so reviewers can start the full local platform with one command.

## Footer

Built by [Nihar Dugade](https://www.linkedin.com/in/nihar-dugade/).

This project is part of a portfolio demonstrating modern data engineering practices: lakehouse storage, tested SQL transformations, orchestration, data quality, contracts, lineage-ready observability, CI/CD, and operational analytics serving.

## CI/CD Pipeline

The GitHub Actions workflow in `.github/workflows/ci.yml` runs on every pull request.

| Step | What it does |
| --- | --- |
| Runtime setup | Checks out the repo, starts Python 3.11, enables pip caching, and installs `requirements.txt`. |
| Sample data | Downloads one month of NYC TLC Yellow Taxi data: `yellow_tripdata_2022-01.parquet`. |
| Bronze ingestion | Runs the same bronze ingestion code against the sample and writes a Delta table under `data/lake/bronze/yellow_trips`. |
| dbt build path | Installs dbt packages, seeds weather reference data, runs `dbt run --select silver.* gold.*`, and runs `dbt test --select silver.* gold.*`. |
| Great Expectations | Runs the monthly silver validation suite for the sampled year and month. |
| PR feedback | Builds a dbt test summary and posts it as a pull request comment. |
| Merge gate | Fails the workflow if dbt tests or Great Expectations checks fail. |

This matters because the pipeline is treated like software. Broken transforms, invalid model contracts, and quality regressions are caught during review, not after an analyst notices that a dashboard number changed.
