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

register_normalizer(DartNormalizer())
register_normalizer(KrNewsNormalizer())

__all__ = [
    "BaseNormalizer",
    "DartNormalizer",
    "KrNewsNormalizer",
    "NormalizedEvent",
    "get_normalizer",
    "register_normalizer",
    "registered_sources",
]
