# NYC Taxi Lakehouse Pipeline

> *Building the infrastructure that turns 3 gigabytes of urban chaos into trustworthy, queryable intelligence.*

---

Every day, roughly 700,000 taxi and rideshare trips happen in New York City. Each one silently generates a row of data — pickup time, dropoff location, fare, tip, weather outside. That data is messy, late, inconsistent, and enormous. By the time you read this sentence, another few thousand rows exist somewhere in a government database. Nobody questions whether that data is right. Nobody asks if it arrived on time, or whether the schema changed overnight, or whether the pipeline that processed it crashed halfway through and left a corrupt table nobody noticed.

This project is about building the infrastructure that earns that trust. Not just moving data from A to B — but doing it in a way that is auditable, testable, recoverable, and honest about what it knows and doesn't know.

---

## The Problem Nobody Talks About

Imagine you're a data analyst at a taxi company. It's Monday morning. You open your revenue dashboard. Last week's numbers look 40% lower than the week before. Panic sets in. You spend four hours digging through SQL queries, Slack messages, and pipeline logs. Eventually you find it: an engineer on the upstream team renamed a column from `fare_amount` to `fare_amt` on Friday afternoon. A two-second change. A Slack message that never got sent. And now every downstream model that depended on `fare_amount` has been silently returning nulls all weekend.

The business made pricing decisions on bad numbers. The ops team adjusted driver incentives based on wrong data. Nobody knew.

This is not a rare horror story. This happens at companies — big and small — every single week. And it happens because data pipelines are traditionally built like one-way pipes: data goes in, something comes out, and everyone just hopes it's right.

This project was built to make that Monday morning impossible. Here is every specific failure it prevents:

| The failure | What it looks like in real life | How this project stops it |
|---|---|---|
| **Partial write** | Pipeline crashes at 2am, leaves a half-written table, morning queries return garbage | Delta Lake ACID transactions — a write either completes fully or doesn't happen at all |
| **Late-arriving data** | A trip from Tuesday shows up in the pipeline on Saturday, creating duplicates | dbt incremental models with `delete+insert` strategy backdate it correctly |
| **Schema drift** | Upstream renames a column, downstream breaks silently for days | Data contracts catch schema changes before they reach analysts |
| **Silent quality failure** | Fare amounts go negative, location IDs go null, nobody notices for weeks | Great Expectations runs automated checks on every single batch |
| **No lineage** | Something breaks, nobody knows which model caused it, debugging takes days | OpenLineage tracks every transformation so you can trace any output to its source |

---

## What I Built

```
Raw NYC Taxi Data (3GB+)
        │
        ▼
┌───────────────────┐
│   BRONZE LAYER    │  ← Raw, immutable, exactly as received
│   Delta Lake      │    Every source file. Every bad row. Nothing thrown away.
└───────────────────┘
        │
        ▼
┌───────────────────┐
│   SILVER LAYER    │  ← Cleaned, typed, validated, deduplicated
│   dbt + DuckDB    │    The version analysts can trust.
└───────────────────┘
        │
        ▼
┌───────────────────┐
│   GOLD LAYER      │  ← Aggregated, business-ready
│   dbt + MetricFlow│    Revenue by zone. Demand by hour. Anomalies flagged.
└───────────────────┘
        │
        ▼
┌─────────────────────────────────────┐
│           SERVING LAYER             │
│  Streamlit · Evidence.dev · Metabase│
└─────────────────────────────────────┘
```

Think of it this way. **Bronze** is a newspaper archive — every edition ever printed, stored exactly as it was printed, nothing edited, nothing removed. Even the typos. **Silver** is a fact-checked encyclopedia — someone went through the archive, corrected the errors, removed the duplicates, and organised everything consistently. **Gold** is a Bloomberg terminal — the encyclopedia has been further distilled into the specific numbers a business actually makes decisions with.

The data flows one way. Each layer only reads from the layer below it. Nothing in Gold can corrupt Bronze. If something breaks in Silver, you replay from Bronze without re-downloading anything.

---

## Why These Tools (And Not The Obvious Ones)

Every technology choice was made to solve a specific problem, not to follow a trend.

**Delta Lake instead of plain Parquet folders**
Most beginner pipelines dump Parquet files into a folder and call it a data lake. That works until your pipeline crashes halfway through a write. Now you have a half-written file and no way to know what's corrupt. Delta Lake wraps every write in a transaction. It also keeps a version history of every change, so you can query what the table looked like last Tuesday. That's called time travel, and it's invaluable when someone asks "what did the revenue numbers look like before that schema change?"

**DuckDB instead of Spark**
Spark is powerful. It's also designed to process petabytes across hundreds of machines. Running Spark on a 3GB dataset is like hiring a freight train to deliver a pizza. DuckDB runs inside your Python process, reads Parquet and Delta files natively, uses columnar processing, and handles this entire 3GB dataset faster than most Spark setups would — with zero infrastructure to manage.

**dbt instead of custom ETL scripts**
Before dbt, teams wrote Python scripts to transform data. Those scripts had no tests, no documentation, and when the engineer who wrote them left, nobody understood what they did. dbt treats SQL transforms like software — every model is version controlled, every column can be documented, every business rule can be tested, and the entire transformation graph is visualised automatically. It turned "trust me, the query is right" into "here are the tests that prove it."

**Prefect instead of cron**
Cron runs a script at a scheduled time. That's it. If it fails, you find out when an analyst complains the next morning. Prefect gives every pipeline run a visual history, automatic retries on failure, dependency graphs between tasks, and failure alerts. It's the difference between a pipeline and an observable system.

**Great Expectations instead of manual SQL checks**
Every data team has a Slack message somewhere that says "can you quickly check if there are nulls in the location column?" Great Expectations codifies those checks into versioned, automated, documented rules that run on every batch. Nobody has to remember to check.

**Data contracts instead of hope**
A data contract is a YAML file that says: this table will have these columns, these types, these value ranges, and will be updated within 24 hours. It is a formal agreement between the team producing data and the teams consuming it. When the producer changes something that violates the contract, the CI pipeline catches it before it merges. No more Friday afternoon column renames that break Monday morning dashboards.

---

## The Data

The NYC Taxi and Limousine Commission publishes every taxi trip in New York City as open data. This project uses Yellow Taxi trips from 2022 and 2023 — roughly **67 million rows and 3 gigabytes** of real-world, genuinely messy data.

It has everything a data engineer needs to learn on: nulls, outliers, schema changes across years, enough volume to require real query optimisation, and enough dimensions (zones, time, weather, fare types) to build meaningful aggregations.

On top of the real data, this project **simulates production failures** the real dataset doesn't naturally contain: UPDATE events (corrected fares arriving after the fact), late-arriving rows (trips from days ago appearing in today's batch), and schema drift (a new column appearing mid-pipeline). These are the scenarios that break naive pipelines. Building against them means this pipeline is stress-tested against reality, not just happy-path data.

---

## The Full Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        DATA SOURCES                             │
│  NYC TLC Parquet  │  CDC Simulator  │  Schema Drift  │  Weather │
└──────────┬────────┴────────┬────────┴───────┬─────────┴────┬────┘
           └─────────────────┴────────────────┴──────────────┘
                                    │
                    ┌───────────────▼────────────────┐
                    │         BRONZE LAYER            │
                    │  Python ingestion + Delta Lake  │
                    │  Data contract validation        │
                    │  _ingested_at · _source_file    │
                    │  _batch_id · ACID transactions  │
                    └───────────────┬────────────────┘
                                    │
                    ┌───────────────▼────────────────┐
                    │         SILVER LAYER            │
                    │  dbt incremental models         │
                    │  Type casting + deduplication   │
                    │  Great Expectations quality     │
                    │  OpenLineage lineage events     │
                    └───────────────┬────────────────┘
                                    │
                    ┌───────────────▼────────────────┐
                    │          GOLD LAYER             │
                    │  fct_daily_revenue              │
                    │  fct_zone_demand                │
                    │  fct_weather_impact             │
                    │  MetricFlow semantic layer      │
                    │  Z-score anomaly detection      │
                    └───────────────┬────────────────┘
                                    │
           ┌────────────────────────┼──────────────────────┐
           │                        │                      │
  ┌────────▼───────┐   ┌────────────▼──────┐  ┌───────────▼─────┐
  │   Streamlit    │   │   Evidence.dev    │  │    Metabase     │
  │   Dashboard    │   │   Data narrative  │  │   Self-serve BI │
  └────────────────┘   └───────────────────┘  └─────────────────┘
                                    │
        ┌───────────────────────────▼─────────────────────────┐
        │                   OBSERVABILITY                      │
        │  Prefect flows · Run audit log · Slack alerts       │
        │  Marquez lineage UI · dbt docs · Contract registry  │
        └──────────────────────────────────────────────────────┘
```

---

## CI/CD Pipeline

Every pull request triggers a GitHub Actions workflow that:

1. Spins up Python 3.11
2. Downloads a 1-month sample of TLC data (not the full 3GB)
3. Runs the full bronze ingestion on the sample
4. Runs `dbt run` and `dbt test` on all models
5. Runs the Great Expectations quality suite
6. Posts a test results summary comment directly on the PR

This means broken transforms, failed quality checks, and contract violations are caught **before they merge** — not after an analyst notices something wrong. It treats the data pipeline like software: nothing ships without passing tests.

---

## Tech Stack

| Layer | Technology | Why |
|---|---|---|
| Storage format | Delta Lake | ACID, time travel, schema evolution |
| Query engine | DuckDB | In-process OLAP, no cluster needed |
| Transformation | dbt-core + dbt-duckdb | Version controlled, tested SQL |
| Orchestration | Prefect | Task graphs, retries, observability |
| Quality | Great Expectations | Codified, automated quality rules |
| Lineage | OpenLineage + Marquez | Queryable, visual data lineage |
| Contracts | datacontract-cli | Formal producer-consumer agreements |
| Serving | Streamlit + Evidence.dev | Live dashboard + narrative reports |
| Language | Python 3.11 | — |

**Total infrastructure cost: $0.** Every tool is open source and runs locally.

---

## How To Run It

```powershell
# Windows — first time setup
git clone https://github.com/yourusername/nyc-lakehouse
cd nyc-lakehouse
.\setup.ps1

# Every time after
.\run.ps1                    # full pipeline
.\run.ps1 -SkipIngestion     # skip bronze, just dbt + dashboard
.\run.ps1 -DashboardOnly     # just open the dashboard
.\run.ps1 -FullRefresh       # force dbt to reprocess everything
```

```bash
# Mac/Linux — first time setup
git clone https://github.com/yourusername/nyc-lakehouse
cd nyc-lakehouse
chmod +x setup.sh && ./setup.sh

# Every time after
./run.sh                     # full pipeline
./run.sh --skip-ingestion    # skip bronze
./run.sh --dashboard-only    # just open the dashboard
```

---

## Project Structure

```
nyc-lakehouse/
│
├── ingestion/
│   ├── download_tlc.py        # Downloads 3GB NYC TLC data
│   ├── ingest_bronze.py       # Writes raw data to Delta Lake
│   └── simulate_cdc.py        # Simulates updates, late arrivals, drift
│
├── contracts/
│   └── yellow_trips_bronze.yaml  # Data contract — schema + SLA
│
├── dbt_project/
│   ├── models/
│   │   ├── silver/            # Cleaned, typed, deduplicated models
│   │   └── gold/              # Aggregated facts + semantic layer
│   ├── macros/                # Reusable Jinja logic
│   └── tests/                 # Custom dbt tests
│
├── observability/
│   ├── ge_suite.py            # Great Expectations quality checks
│   ├── anomaly_detector.py    # Z-score anomaly detection
│   └── audit_logger.py        # Run metadata logging
│
├── orchestration/
│   └── pipeline.py            # Prefect flow — full pipeline graph
│
├── serving/
│   ├── dashboard.py           # Streamlit live dashboard
│   └── reports/               # Evidence.dev markdown reports
│
├── data/
│   ├── raw/                   # Downloaded source Parquet files
│   └── lake/
│       ├── bronze/            # Delta Lake bronze tables
│       └── warehouse.duckdb   # Silver + gold DuckDB warehouse
│
├── setup.ps1                  # Windows first-time setup
├── run.ps1                    # Windows daily runner
├── setup.sh                   # Mac/Linux first-time setup
├── run.sh                     # Mac/Linux daily runner
└── Makefile                   # make setup / make run / make dashboard
```

---

## Key Learnings

These are not things I read in documentation. These are things I only understood after building them.

**1. Reliability is not a feature you add at the end.**
I originally planned to add data contracts and quality checks after the pipeline was "working." But working and reliable are completely different things. A pipeline that moves data is a script. A pipeline that catches its own failures, validates its assumptions, and tells you exactly what went wrong is infrastructure. The observability layer changed how I thought about every design decision before it.

**2. The hardest data engineering problem is not processing data — it's trusting it.**
DuckDB can query 67 million rows in under 2 seconds. That part is solved. The hard part is knowing whether those 67 million rows are correct, complete, and fresh. Great Expectations, data contracts, and anomaly detection exist entirely to answer that question. I now understand why data quality is a full-time job at large companies.

**3. dbt's incremental models are deceptively powerful.**
When I first saw `is_incremental()` in dbt, it looked like a small optimisation. It is actually a fundamentally different way of thinking about data processing — instead of "reprocess everything," you ask "what changed, and how do I merge that change correctly?" The `delete+insert` strategy for handling CDC updates took three attempts to get right, but once it clicked, I understood why every major data team standardises on it.

**4. Schema drift is not an edge case — it's inevitable.**
I added schema drift simulation almost as an afterthought. Then I watched it silently break three downstream models in a way that produced no errors — just wrong numbers. That was the moment I understood why data contracts exist. A breaking schema change should fail loudly and immediately, not whisper through the pipeline for days.

**5. The gap between a working pipeline and a production pipeline is observability.**
My pipeline "worked" after Phase 2. It produced correct outputs on clean data. But I had no idea what it was doing, how long it took, or what would happen if it failed at 3am. Adding Prefect, audit logging, and anomaly detection transformed it from a script I ran manually into a system I could hand to someone else.

**6. DuckDB is genuinely underrated.**
I expected to hit performance walls on a 3GB dataset with an in-process database. I never did. Aggregations across 67 million rows run in under 3 seconds. For datasets under ~100GB, DuckDB outperforms managed Spark clusters I have seen in production — and requires zero infrastructure.

---

## What I Would Add With More Time

**Real CDC with Debezium** — instead of simulating change events, connect to a live Postgres database and capture actual transaction log events via Debezium into Kafka. This is how production CDC works at Uber, LinkedIn, and Airbnb.

**dbt Semantic Layer with MetricFlow** — fully expose the gold layer metrics so analysts can query `total_revenue BY zone, week` without writing SQL.

**Docker Compose for full local deployment** — containerise every component so the entire stack spins up with `docker compose up` on any machine.

**Real-time alerting** — connect the anomaly detector to PagerDuty or Slack webhooks so anomalies trigger immediate alerts, not just database entries.

**Streaming ingestion** — replace the batch download with a Kafka producer feeding real-time trip events, and replace the dbt batch models with Spark Structured Streaming consumers.

---

## Why I Built This

I wanted to understand what separates a data engineer who moves data from one who builds systems that can be trusted. The answer, it turns out, is not a single technology — it's a set of principles applied consistently: immutability, testability, observability, and contracts. Every technology in this project is a concrete expression of one of those principles.

I also wanted to build something that reflects what the industry actually looks like in 2026, not what a tutorial from 2019 describes. A modern data engineer is expected to think about data quality, lineage, and reliability from day one — not as afterthoughts bolted on when something breaks in production.

This project is my attempt to demonstrate that.

---

*Built by **[Nihar Dugade]** · [LinkedIn](https://www.linkedin.com/in/nihar-dugade/) · [GitHub]((https://github.com/NIHARDUGADE))*

*All data is publicly available from the NYC Taxi and Limousine Commission open data portal.*
