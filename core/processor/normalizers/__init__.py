"""Source normalizer bridge plugins."""

from core.processor.normalizers.base import (
    BaseNormalizer,
    NormalizedEvent,
    get_normalizer,
    register_normalizer,
    registered_sources,
)
from core.processor.normalizers.dart import DartNormalizer
from core.processor.normalizers.kr_news import KrNewsNormalizer
from core.processor.normalizers.sec_13f import Sec13FNormalizer
from core.processor.normalizers.sec_edgar import SecEdgarNormalizer
from core.processor.normalizers.us_news import UsNewsNormalizer

register_normalizer(DartNormalizer())
register_normalizer(KrNewsNormalizer())
register_normalizer(UsNewsNormalizer())
register_normalizer(SecEdgarNormalizer())
register_normalizer(Sec13FNormalizer())

__all__ = [
    "BaseNormalizer",
    "DartNormalizer",
    "KrNewsNormalizer",
    "NormalizedEvent",
    "Sec13FNormalizer",
    "SecEdgarNormalizer",
    "UsNewsNormalizer",
    "get_normalizer",
    "register_normalizer",
    "registered_sources",
]
