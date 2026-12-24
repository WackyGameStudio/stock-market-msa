"""Unit tests for Phase 1 data quality: bt2 taxonomy loader and US watchlist CUSIPs."""

import json
from pathlib import Path

import pytest

from core.batch.sec_edgar import CORE_US_WATCHLIST
from core.batch.sync_master import load_taxonomy_groups


def test_core_us_watchlist_has_unique_9char_cusips() -> None:
    cusips = [entry.cusip for entry in CORE_US_WATCHLIST]
    assert all(c is not None and len(c) == 9 and c.isalnum() for c in cusips)
    assert len(set(cusips)) == len(CORE_US_WATCHLIST)


def test_load_taxonomy_groups_supports_flat_seed() -> None:
    seed_path = Path(__file__).resolve().parents[2] / "seeds" / "sample_groups.json"
    groups = load_taxonomy_groups(seed_path)
    assert len(groups) >= 3
    assert all("group_id" in g and "stocks" in g for g in groups)


def test_load_taxonomy_groups_supports_bt2_state_manifest(tmp_path: Path) -> None:
    versions_dir = tmp_path / "stock_group_versions"
    versions_dir.mkdir()
    release_file = versions_dir / "v0002-abc123.json"
    release_payload = {
        "catalog": {
            "group_names": {"semiconductor_chips": "반도체", "payments": "결제"},
            "group_order": ["payments", "semiconductor_chips"],
            "groups": {
                "005930": {
                    "group": "semiconductor_chips",
                    "memberships": ["semiconductor_chips"],
                    "stock_name_snapshot": "삼성전자",
                },
                "000660": {
                    "group": "semiconductor_chips",
                    "memberships": ["semiconductor_chips"],
                    "stock_name_snapshot": "SK하이닉스",
                },
                "060250": {
                    "group": "payments",
                    "memberships": ["payments"],
                    "stock_name_snapshot": "NHN KCP",
                },
            },
            "stock_aliases": {
                "005930": ["삼전", "삼성전자"],  # self-name should be deduplicated
                "060250": ["한국사이버결제"],
            },
        }
    }
    release_file.write_text(json.dumps(release_payload, ensure_ascii=False), encoding="utf-8")

    manifest_path = tmp_path / "stock_groups.json"
    manifest_payload = {
        "contract": "bt2.research.stock-group-state.v1",
        "active_release_id": "abc123",
        "releases": {"abc123": {"file": "v0002-abc123.json"}},
    }
    manifest_path.write_text(json.dumps(manifest_payload, ensure_ascii=False), encoding="utf-8")

    groups = load_taxonomy_groups(manifest_path)
    assert [g["group_id"] for g in groups] == ["payments", "semiconductor_chips"]
    assert groups[0]["group_name"] == "결제"
    assert groups[0]["stocks"] == [
        {"code": "060250", "name": "NHN KCP", "aliases": ["한국사이버결제"]}
    ]
    assert [s["code"] for s in groups[1]["stocks"]] == ["000660", "005930"]
    samsung = next(s for s in groups[1]["stocks"] if s["code"] == "005930")
    assert samsung["aliases"] == ["삼전"]


def test_load_taxonomy_groups_supports_standalone_bt2_catalog(tmp_path: Path) -> None:
    cat_path = tmp_path / "catalog.json"
    cat_path.write_text(
        json.dumps(
            {
                "group_names": {"robotics": "로봇"},
                "groups": {
                    "277810": {
                        "group": "robotics",
                        "stock_name_snapshot": "레인보우로보틱스",
                    }
                },
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    groups = load_taxonomy_groups(cat_path)
    assert groups == [
        {
            "group_id": "robotics",
            "group_name": "로봇",
            "stocks": [{"code": "277810", "name": "레인보우로보틱스", "aliases": []}],
        }
    ]


def test_load_taxonomy_groups_rejects_unknown_format(tmp_path: Path) -> None:
    bad = tmp_path / "bad.json"
    bad.write_text('{"foo": "bar"}', encoding="utf-8")
    with pytest.raises(ValueError, match="Unsupported taxonomy JSON format"):
        load_taxonomy_groups(bad)


def test_export_bt2_taxonomy_script_produces_flat_seed(tmp_path: Path) -> None:
    from scripts.export_bt2_taxonomy import export_taxonomy_file

    cat_path = tmp_path / "catalog.json"
    cat_path.write_text(
        json.dumps(
            {
                "group_names": {"ai_software": "AI·데이터분석"},
                "groups": {
                    "035420": {
                        "group": "ai_software",
                        "stock_name_snapshot": "NAVER",
                    }
                },
                "stock_aliases": {"035420": ["네이버"]},
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    out_path = tmp_path / "out" / "stock_groups.json"
    stats = export_taxonomy_file(cat_path, out_path)
    assert stats == {"groups": 1, "stocks": 1}

    exported = json.loads(out_path.read_text(encoding="utf-8"))
    assert exported["groups"] == [
        {
            "group_id": "ai_software",
            "group_name": "AI·데이터분석",
            "stocks": [{"code": "035420", "name": "NAVER", "aliases": ["네이버"]}],
        }
    ]
