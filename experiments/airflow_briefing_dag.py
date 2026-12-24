"""Small-scale Airflow-style DAG orchestration contract for premarket briefing.

Demonstrates explicit task dependencies and completion gates:
  sync_master -> [us_news, sec_edgar] -> wait_for_drain -> dq_gate -> build_briefing
"""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import date, datetime


class DagGateError(RuntimeError):
    """Raised when an upstream task fails or queue drain / DQ gate does not pass."""


@dataclass(slots=True)
class DagExecutionReport:
    trade_date: date
    as_of_at: datetime
    task_statuses: dict[str, str] = field(default_factory=dict)
    pending_before_briefing: int = 0
    briefing_published: bool = False
    stopped_reason: str | None = None


async def run_briefing_dag(
    *,
    trade_date: date,
    as_of_at: datetime,
    sync_master_fn: Callable[[date], Awaitable[int]],
    us_news_fn: Callable[[date], Awaitable[int]],
    sec_edgar_fn: Callable[[date], Awaitable[int]],
    count_pending_fn: Callable[[datetime], Awaitable[int]],
    dq_gate_fn: Callable[[date, datetime], Awaitable[bool]],
    build_briefing_fn: Callable[[date, datetime], Awaitable[int]],
) -> DagExecutionReport:
    """Execute the premarket briefing DAG with strict upstream completion gates."""
    report = DagExecutionReport(trade_date=trade_date, as_of_at=as_of_at)

    # 1. sync_master
    try:
        await sync_master_fn(trade_date)
        report.task_statuses["sync_master"] = "SUCCESS"
    except Exception as exc:
        report.task_statuses["sync_master"] = "FAILED"
        report.stopped_reason = f"sync_master failed: {type(exc).__name__}"
        return report

    # 2. Upstream collectors (us_news, sec_edgar)
    upstream_failed = False
    for name, fn in (("us_news", us_news_fn), ("sec_edgar", sec_edgar_fn)):
        try:
            await fn(trade_date)
            report.task_statuses[name] = "SUCCESS"
        except Exception as exc:
            report.task_statuses[name] = "FAILED"
            upstream_failed = True
            report.stopped_reason = f"{name} failed: {type(exc).__name__}"

    if upstream_failed:
        report.task_statuses["wait_for_drain"] = "UPSTREAM_FAILED"
        report.task_statuses["dq_gate"] = "SKIPPED"
        report.task_statuses["build_briefing"] = "SKIPPED"
        return report

    # 3. Verify processor queue drained up to as_of_at BEFORE briefing aggregation
    pending = await count_pending_fn(as_of_at)
    report.pending_before_briefing = pending
    if pending > 0:
        report.task_statuses["wait_for_drain"] = "FAILED"
        report.task_statuses["dq_gate"] = "SKIPPED"
        report.task_statuses["build_briefing"] = "SKIPPED"
        report.stopped_reason = f"queue not drained before as_of_at ({pending} pending)"
        return report
    report.task_statuses["wait_for_drain"] = "SUCCESS"

    # 4. Data quality gate
    dq_ok = await dq_gate_fn(trade_date, as_of_at)
    if not dq_ok:
        report.task_statuses["dq_gate"] = "FAILED"
        report.task_statuses["build_briefing"] = "SKIPPED"
        report.stopped_reason = "dq_gate rejected briefing publication"
        return report
    report.task_statuses["dq_gate"] = "SUCCESS"

    # 5. Publish reproducible briefing
    await build_briefing_fn(trade_date, as_of_at)
    report.task_statuses["build_briefing"] = "SUCCESS"
    report.briefing_published = True
    return report
