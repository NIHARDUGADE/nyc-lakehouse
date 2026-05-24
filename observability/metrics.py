from dataclasses import dataclass
from datetime import UTC, datetime


@dataclass(frozen=True)
class PipelineMetric:
    name: str
    value: float
    tags: dict[str, str]
    observed_at: datetime


def gauge(name: str, value: float, **tags: str) -> PipelineMetric:
    return PipelineMetric(name=name, value=value, tags=tags, observed_at=datetime.now(UTC))
