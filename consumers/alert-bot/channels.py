import logging
import os

logger = logging.getLogger(__name__)


async def send_alert(title: str, body: str) -> None:
    """Scaffold notifier supporting console mode by default."""
    channel = os.getenv("ALERT_CHANNEL", "console").lower()
    if channel == "console":
        logger.info("[ALERT:%s] %s | %s", channel, title, body)
        return
    # Day 4: implement Telegram / Discord webhook / both adapters.
    logger.info("[ALERT:%s] scaffold dispatch skipped: %s", channel, title)
