SHELL := /bin/bash

.PHONY: help setup run skip dashboard refresh ci

help:
	@printf "Available commands:\n"
	@printf "  make setup      Create the venv, install dependencies, prepare dbt, and download TLC data.\n"
	@printf "  make run        Run the full NYC Lakehouse pipeline and launch the dashboard.\n"
	@printf "  make skip       Run the pipeline without bronze ingestion.\n"
	@printf "  make dashboard  Launch only the Streamlit dashboard.\n"
	@printf "  make refresh    Run the pipeline with dbt --full-refresh.\n"
	@printf "  make ci         Run the pipeline headlessly without Streamlit.\n"
	@printf "  make help       Print this help message.\n"

setup:
	@bash ./setup.sh

run:
	@bash ./run.sh

skip:
	@bash ./run.sh --skip-ingestion

dashboard:
	@bash ./run.sh --dashboard-only

refresh:
	@bash ./run.sh --full-refresh

ci:
	@bash ./run.sh --ci
