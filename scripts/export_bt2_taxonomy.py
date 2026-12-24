"""Export a flat N100-ready stock_groups.json from bt2 taxonomy state or catalog JSON.

Usage:
    uv run python scripts/export_bt2_taxonomy.py \
        --input D:/Trading/bt2/Data/ResearchAnnotations/stock_groups.json \
        --output /tmp/stock_groups.json
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from core.batch.sync_master import load_taxonomy_groups  # noqa: E402


def export_taxonomy_file(input_path: Path, output_path: Path) -> dict[str, int]:
    """Read flat/bt2 manifest/bt2 catalog JSON and write a minimal flat seed JSON."""
    groups = load_taxonomy_groups(input_path)
    stock_count = sum(len(g.get("stocks") or []) for g in groups)
    payload = {
        "version": "1.0",
        "description": "Exported flat taxonomy groups for stock-market-msa sync_master",
        "groups": groups,
    }
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    return {"groups": len(groups), "stocks": stock_count}


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Export bt2 stock_groups.json (manifest or catalog) to flat seed format"
    )
    parser.add_argument("--input", required=True, type=Path, help="Source taxonomy JSON path")
    parser.add_argument("--output", required=True, type=Path, help="Destination flat JSON path")
    args = parser.parse_args()

    stats = export_taxonomy_file(args.input, args.output)
    print(f"Exported {stats['groups']} groups and {stats['stocks']} stocks -> {args.output}")


if __name__ == "__main__":
    main()
