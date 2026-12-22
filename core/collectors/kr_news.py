import asyncio
import logging

from core.shared.config import get_settings
from core.shared.logging import configure_logging

logger = logging.getLogger(__name__)


async def run() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    logger.info(
        "collector-kr-news scaffold started",
        extra={"poll_interval_seconds": settings.kr_news_poll_interval_seconds},
    )
    while True:
        # Day 2: poll official Korean finance RSS feeds into raw_ingest_queue.
        await asyncio.sleep(settings.kr_news_poll_interval_seconds)


if __name__ == "__main__":
    asyncio.run(run())
