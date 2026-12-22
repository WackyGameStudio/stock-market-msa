import argparse
import logging
from datetime import date

from core.shared.config import get_settings
from core.shared.logging import configure_logging

logger = logging.getLogger(__name__)

VALID_JOBS = ("sync_master", "us_news", "sec_edgar", "build_briefing", "dq_audit")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="stock-market-msa idempotent batch CLI")
    parser.add_argument("job", choices=VALID_JOBS, help="Batch job name to execute")
    parser.add_argument(
        "--trade-date",
        default=date.today().isoformat(),
        help="Target KST trade date in YYYY-MM-DD format",
    )
    return parser


def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    args = build_parser().parse_args()
    # Day 3: wire each job to batch_job_runs metadata tracking and idempotent execution.
    logger.info(
        "batch job scaffold invoked",
        extra={"job": args.job, "trade_date": args.trade_date},
    )


if __name__ == "__main__":
    main()
