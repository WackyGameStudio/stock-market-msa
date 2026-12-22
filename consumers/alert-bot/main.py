import asyncio
import logging
import os

logger = logging.getLogger(__name__)


async def run() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    core_api_url = os.getenv("CORE_API_URL", "http://core-api:8000")
    channel = os.getenv("ALERT_CHANNEL", "console")
    logger.info("alert-bot scaffold started (core_api_url=%s, channel=%s)", core_api_url, channel)
    while True:
        # Day 4: schedule 07:30 briefing dispatch and subscribe to /v1/events/stream.
        await asyncio.sleep(30)


if __name__ == "__main__":
    asyncio.run(run())
