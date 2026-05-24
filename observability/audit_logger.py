from __future__ import annotations

import sys
from contextlib import ContextDecorator
from datetime import UTC, datetime
from functools import wraps
from inspect import signature
from pathlib import Path
from typing import Any, Callable, ParamSpec, TypeVar

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DUCKDB_PATH = PROJECT_ROOT / "data" / "lake" / "warehouse.duckdb"
AUDIT_TABLE = "audit_log"
DEFAULT_ROW_COUNT_PARAMS = ("rows_processed", "row_count", "total_rows")

P = ParamSpec("P")
R = TypeVar("R")


class AuditRun(ContextDecorator):
    def __init__(
        self,
        *,
        function_name: str | None = None,
        rows_processed: int | None = None,
        rows_processed_param: str | None = None,
        duckdb_path: Path = DEFAULT_DUCKDB_PATH,
    ) -> None:
        self.function_name = function_name
        self.rows_processed = rows_processed
        self.rows_processed_param = rows_processed_param
        self.duckdb_path = duckdb_path
        self.start_time: datetime | None = None
        self.end_time: datetime | None = None

    def __enter__(self) -> AuditRun:
        self.start_time = datetime.now(UTC)
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> bool:
        self.end_time = datetime.now(UTC)
        status = "failure" if exc_type else "success"
        error_message = str(exc_value) if exc_value else None
        try:
            append_audit_row(
                duckdb_path=self.duckdb_path,
                function_name=self.function_name or "unknown",
                start_time=self.start_time,
                end_time=self.end_time,
                rows_processed=self.rows_processed,
                status=status,
                error_message=error_message,
            )
        except Exception as audit_error:
            print(f"Audit logging failed: {audit_error}", file=sys.stderr)
        return False

    def __call__(self, func: Callable[P, R]) -> Callable[P, R]:
        @wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            run = AuditRun(
                function_name=self.function_name or func.__name__,
                rows_processed=self._rows_from_call(func, args, kwargs),
                rows_processed_param=self.rows_processed_param,
                duckdb_path=self.duckdb_path,
            )
            with run:
                result = func(*args, **kwargs)
                if run.rows_processed is None:
                    run.rows_processed = self._rows_from_result(result)
                return result

        return wrapper

    def _rows_from_call(
        self,
        func: Callable[..., Any],
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> int | None:
        try:
            bound_args = signature(func).bind_partial(*args, **kwargs)
        except TypeError:
            return None

        candidate_names = (
            (self.rows_processed_param,) if self.rows_processed_param else DEFAULT_ROW_COUNT_PARAMS
        )
        for name in candidate_names:
            if name and name in bound_args.arguments:
                return coerce_row_count(bound_args.arguments[name])
        return None

    @staticmethod
    def _rows_from_result(result: Any) -> int | None:
        if isinstance(result, int):
            return result
        if isinstance(result, dict):
            for name in DEFAULT_ROW_COUNT_PARAMS:
                if name in result:
                    return coerce_row_count(result[name])
        return None


def coerce_row_count(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def append_audit_row(
    *,
    duckdb_path: Path,
    function_name: str,
    start_time: datetime | None,
    end_time: datetime | None,
    rows_processed: int | None,
    status: str,
    error_message: str | None,
) -> None:
    duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(duckdb_path)) as connection:
        connection.execute(
            f"""
            create table if not exists {AUDIT_TABLE} (
                start_time timestamp,
                end_time timestamp,
                function_name varchar,
                rows_processed bigint,
                status varchar,
                error_message varchar
            )
            """
        )
        connection.execute(
            f"""
            insert into {AUDIT_TABLE} (
                start_time,
                end_time,
                function_name,
                rows_processed,
                status,
                error_message
            )
            values (?, ?, ?, ?, ?, ?)
            """,
            [
                start_time,
                end_time,
                function_name,
                rows_processed,
                status,
                error_message,
            ],
        )


def audit_run(
    func: Callable[P, R] | None = None,
    *,
    function_name: str | None = None,
    rows_processed: int | None = None,
    rows_processed_param: str | None = None,
    duckdb_path: Path = DEFAULT_DUCKDB_PATH,
) -> AuditRun | Callable[[Callable[P, R]], Callable[P, R]] | Callable[P, R]:
    audit = AuditRun(
        function_name=function_name,
        rows_processed=rows_processed,
        rows_processed_param=rows_processed_param,
        duckdb_path=duckdb_path,
    )
    if func is None:
        return audit
    return audit(func)
