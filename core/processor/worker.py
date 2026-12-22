import asyncio
import logging

from core.shared.config import get_settings
from core.shared.logging import configure_logging

logger = logging.getLogger(__name__)


async def run() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    logger.info(
        "processor-enricher scaffold started",
        extra={"sources": settings.parsed_processor_sources or "ALL"},
    )
    while True:
        # Day 2: single-transaction FOR UPDATE SKIP LOCKED consume + enrich + NOTIFY.
        await asyncio.sleep(settings.processor_poll_interval_seconds)


if __name__ == "__main__":
    asyncio.run(run())
