"""Uniform provenance standardization and entitlement filtering across REST & SSE."""

import json
import logging
from dataclasses import dataclass
from typing import Any

from fastapi import Header, HTTPException

from core.api.schemas import EventItem, PremarketBriefingResponse
from core.shared.config import get_settings
from core.shared.logging import get_trace_id

logger = logging.getLogger(__name__)

VALID_TIERS = frozenset({"public", "standard", "restricted"})
PUBLIC_LICENSES = frozenset({"public_disclosure", "public_filing"})


@dataclass(frozen=True, slots=True)
class EntitlementPolicy:
    tier: str
    tenant_id: str
    redact_restricted_snippets: bool

    @property
    def allow_news_snippets(self) -> bool:
        return not self.redact_restricted_snippets


def _load_key_map() -> dict[str, str]:
    raw = get_settings().api_entitlement_keys_json.strip()
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, dict):
            return {str(k): str(v).lower() for k, v in parsed.items()}
    except Exception:
        logger.warning("Invalid API_ENTITLEMENT_KEYS_JSON; ignoring key map")
    return {}


def resolve_entitlement_policy(
    *,
    x_api_key: str | None = None,
    x_entitlement_tier: str | None = None,
) -> EntitlementPolicy:
    key_map = _load_key_map()
    if key_map:
        if x_api_key and x_api_key in key_map:
            tier = key_map[x_api_key]
            tenant = f"key:{x_api_key[:6]}"
        elif x_api_key:
            raise HTTPException(status_code=403, detail="Invalid X-API-Key")
        else:
            tier = (x_entitlement_tier or "public").strip().lower()
            tenant = "anonymous"
    else:
        tier = (x_entitlement_tier or "standard").strip().lower()
        tenant = f"key:{x_api_key[:6]}" if x_api_key else "default"

    if tier not in VALID_TIERS:
        tier = "restricted"

    return EntitlementPolicy(
        tier=tier,
        tenant_id=tenant,
        redact_restricted_snippets=(tier == "restricted"),
    )


async def get_entitlement_policy(
    x_api_key: str | None = Header(default=None, alias="X-API-Key"),
    x_entitlement_tier: str | None = Header(default=None, alias="X-Entitlement-Tier"),
) -> EntitlementPolicy:
    return resolve_entitlement_policy(
        x_api_key=x_api_key,
        x_entitlement_tier=x_entitlement_tier,
    )


def standardize_provenance(
    provenance: dict[str, Any],
    policy: EntitlementPolicy,
) -> tuple[dict[str, Any], bool]:
    """Attach canonical license/rights metadata and return (prov, is_public_filing)."""
    prov = dict(provenance or {})
    raw_license = str(prov.get("license") or "metadata_only")
    is_public = raw_license in PUBLIC_LICENSES

    prov.setdefault("license_tier", raw_license)
    prov.setdefault("redistribution_allowed", is_public)
    prov.setdefault("ai_training_allowed", is_public)
    prov["entitlement_tier"] = policy.tier
    return prov, is_public


def apply_event_entitlement(item: EventItem, policy: EntitlementPolicy) -> EventItem:
    prov, is_public = standardize_provenance(item.provenance_json, policy)
    snippet = item.summary_snippet
    if not is_public and not policy.allow_news_snippets and snippet is not None:
        snippet = None
        withheld = list(prov.get("withheld_fields") or [])
        if "summary_snippet" not in withheld:
            withheld.append("summary_snippet")
        prov["withheld_fields"] = withheld
    return item.model_copy(update={"summary_snippet": snippet, "provenance_json": prov})


def apply_events_entitlement(
    items: list[EventItem],
    policy: EntitlementPolicy,
    *,
    endpoint: str,
) -> list[EventItem]:
    filtered = [apply_event_entitlement(item, policy) for item in items]
    logger.info(
        "entitlement_audit",
        extra={
            "trace_id": get_trace_id(),
            "tenant_id": policy.tenant_id,
            "tier": policy.tier,
            "endpoint": endpoint,
            "count": len(filtered),
        },
    )
    return filtered


def apply_briefing_entitlement(
    resp: PremarketBriefingResponse,
    policy: EntitlementPolicy,
    *,
    endpoint: str,
) -> PremarketBriefingResponse:
    if not policy.allow_news_snippets:
        news_clusters = [
            {**entry, "summary_snippet": None, "entitlement_tier": policy.tier}
            for entry in resp.news_clusters_json
        ]
        us_themes = [
            {
                **entry,
                "entitlement_tier": policy.tier,
                "withheld_fields": ["summary_snippet"]
                if entry.get("event_kind") == "US_NEWS"
                else [],
            }
            for entry in resp.us_to_kr_themes_json
        ]
        status = dict(resp.input_status_json or {})
        status["entitlement_tier"] = policy.tier
        status["restricted_redaction_applied"] = True
        updated = resp.model_copy(
            update={
                "news_clusters_json": news_clusters,
                "us_to_kr_themes_json": us_themes,
                "input_status_json": status,
            }
        )
    else:
        status = dict(resp.input_status_json or {})
        status["entitlement_tier"] = policy.tier
        updated = resp.model_copy(update={"input_status_json": status})

    logger.info(
        "entitlement_audit",
        extra={
            "trace_id": get_trace_id(),
            "tenant_id": policy.tenant_id,
            "tier": policy.tier,
            "endpoint": endpoint,
            "trade_date": resp.trade_date.isoformat(),
        },
    )
    return updated
