from __future__ import annotations

import argparse
import asyncio
from dataclasses import dataclass
from pathlib import Path

import httpx
from rich.console import Console
from rich.progress import (
    BarColumn,
    DownloadColumn,
    Progress,
    SpinnerColumn,
    TaskID,
    TextColumn,
    TimeElapsedColumn,
    TimeRemainingColumn,
    TransferSpeedColumn,
)

BASE_URL = (
    "https://d37ci6vzurychx.cloudfront.net/trip-data/"
    "yellow_tripdata_{year}-{month:02d}.parquet"
)
DEFAULT_YEARS = (2022, 2023)
MONTHS = range(1, 13)
DEFAULT_OUTPUT_ROOT = Path("data/raw/yellow")
CHUNK_SIZE = 1024 * 1024

console = Console()


@dataclass(frozen=True)
class DownloadJob:
    year: int
    month: int
    url: str
    destination: Path

    @property
    def label(self) -> str:
        return f"{self.year}-{self.month:02d}"


def build_jobs(output_root: Path, years: tuple[int, ...] = DEFAULT_YEARS) -> list[DownloadJob]:
    jobs: list[DownloadJob] = []
    for year in years:
        for month in MONTHS:
            filename = f"yellow_tripdata_{year}-{month:02d}.parquet"
            jobs.append(
                DownloadJob(
                    year=year,
                    month=month,
                    url=BASE_URL.format(year=year, month=month),
                    destination=output_root / str(year) / filename,
                )
            )
    return jobs


def format_bytes(size: int) -> str:
    value = float(size)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if value < 1024 or unit == "TiB":
            return f"{value:.2f} {unit}"
        value /= 1024
    return f"{value:.2f} TiB"


async def download_file(
    client: httpx.AsyncClient,
    job: DownloadJob,
    progress: Progress,
    task_id: TaskID,
) -> int:
    temp_path = job.destination.with_suffix(f"{job.destination.suffix}.part")
    downloaded = 0

    job.destination.parent.mkdir(parents=True, exist_ok=True)
    if temp_path.exists():
        temp_path.unlink()

    async with client.stream("GET", job.url, follow_redirects=True) as response:
        response.raise_for_status()
        content_length = response.headers.get("content-length")
        total = int(content_length) if content_length else None

        progress.update(task_id, total=total, completed=0, description=f"[cyan]{job.label}")
        progress.start_task(task_id)

        with temp_path.open("wb") as file:
            async for chunk in response.aiter_bytes(CHUNK_SIZE):
                if not chunk:
                    continue
                file.write(chunk)
                downloaded += len(chunk)
                progress.update(task_id, advance=len(chunk))

    if total is not None and downloaded != total:
        raise RuntimeError(
            f"{job.label} downloaded {downloaded} bytes, expected {total} bytes"
        )

    temp_path.replace(job.destination)
    if total is None:
        progress.update(task_id, total=downloaded, completed=downloaded)
    progress.update(task_id, description=f"[green]{job.label}")
    return downloaded


async def download_with_retries(
    client: httpx.AsyncClient,
    job: DownloadJob,
    progress: Progress,
    semaphore: asyncio.Semaphore,
    retries: int,
    skip_existing: bool,
) -> int:
    async with semaphore:
        task_id = progress.add_task(f"[cyan]{job.label}", total=None, start=False)

        if skip_existing and job.destination.exists():
            existing_size = job.destination.stat().st_size
            progress.update(
                task_id,
                total=existing_size,
                completed=existing_size,
                description=f"[yellow]{job.label} skipped",
            )
            return 0

        for attempt in range(1, retries + 1):
            try:
                progress.reset(task_id, total=None, completed=0, start=False)
                return await download_file(client, job, progress, task_id)
            except (httpx.HTTPError, OSError, RuntimeError) as exc:
                temp_path = job.destination.with_suffix(f"{job.destination.suffix}.part")
                if temp_path.exists():
                    temp_path.unlink()

                if attempt == retries:
                    progress.update(task_id, description=f"[red]{job.label} failed")
                    raise RuntimeError(
                        f"Failed to download {job.label} after {retries} attempts: {exc}"
                    ) from exc

                backoff_seconds = min(2 ** (attempt - 1), 30)
                progress.update(
                    task_id,
                    description=f"[yellow]{job.label} retry {attempt}/{retries}",
                )
                await asyncio.sleep(backoff_seconds)

    return 0


async def download_all(
    jobs: list[DownloadJob],
    concurrency: int,
    retries: int,
    skip_existing: bool,
) -> int:
    limits = httpx.Limits(max_connections=concurrency, max_keepalive_connections=concurrency)
    timeout = httpx.Timeout(connect=30.0, read=120.0, write=30.0, pool=30.0)
    semaphore = asyncio.Semaphore(concurrency)

    progress = Progress(
        SpinnerColumn(),
        TextColumn("{task.description}", justify="right"),
        BarColumn(),
        DownloadColumn(),
        TransferSpeedColumn(),
        TimeRemainingColumn(),
        TimeElapsedColumn(),
        console=console,
    )

    async with httpx.AsyncClient(limits=limits, timeout=timeout) as client:
        with progress:
            results = await asyncio.gather(
                *(
                    download_with_retries(
                        client=client,
                        job=job,
                        progress=progress,
                        semaphore=semaphore,
                        retries=retries,
                        skip_existing=skip_existing,
                    )
                    for job in jobs
                ),
                return_exceptions=True,
            )

    failures = [result for result in results if isinstance(result, Exception)]
    if failures:
        for failure in failures:
            console.print(f"[red]{failure}")
        raise SystemExit(1)

    return sum(result for result in results if isinstance(result, int))


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download NYC TLC Yellow Taxi parquet files for 2022 and 2023."
    )
    parser.add_argument(
        "--output-root",
        type=Path,
        default=DEFAULT_OUTPUT_ROOT,
        help="Root directory for downloaded files. Defaults to data/raw/yellow.",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=4,
        help="Number of files to download concurrently.",
    )
    parser.add_argument(
        "--retries",
        type=int,
        default=3,
        help="Maximum attempts per file.",
    )
    parser.add_argument(
        "--skip-existing",
        action="store_true",
        help="Skip files that already exist locally.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if args.concurrency < 1:
        raise SystemExit("--concurrency must be at least 1")
    if args.retries < 1:
        raise SystemExit("--retries must be at least 1")

    jobs = build_jobs(args.output_root)
    total_size = asyncio.run(
        download_all(
            jobs=jobs,
            concurrency=args.concurrency,
            retries=args.retries,
            skip_existing=args.skip_existing,
        )
    )
    console.print(f"[bold green]Downloaded {format_bytes(total_size)} across {len(jobs)} files.")


if __name__ == "__main__":
    main()
