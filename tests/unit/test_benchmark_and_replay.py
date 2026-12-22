from benchmarks.run_explain_benchmark import (
    QueryPlanResult,
    detect_primary_scan,
    parse_execution_time_ms,
    parse_planning_time_ms,
    render_markdown_report,
)
from scripts.replay_demo import build_parser as build_replay_parser


def test_explain_parsers_and_markdown_renderer() -> None:
    sample_plan = (
        "Index Scan using ix_market_events_primary_published_id_desc on market_events\n"
        "  (cost=0.42..12.50 rows=30 width=64) (actual time=0.031..0.112 rows=30 loops=1)\n"
        "  Buffers: shared hit=35\n"
        "Planning Time: 0.145 ms\n"
        "Execution Time: 0.189 ms"
    )
    assert parse_planning_time_ms(sample_plan) == 0.145
    assert parse_execution_time_ms(sample_plan) == 0.189
    assert detect_primary_scan(sample_plan) == "Index Scan"

    md = render_markdown_report(
        [
            QueryPlanResult(
                name="1. Pagination",
                variant="Keyset Cursor (partial idx)",
                execution_ms=0.189,
                planning_ms=0.145,
                primary_scan="Index Scan",
                plan_text=sample_plan,
            )
        ],
        events=60000,
        queue_rows=30000,
        dlq_rows=5000,
    )
    assert "60,000 events" in md
    assert "Keyset Cursor (partial idx)" in md
    assert "0.189" in md


def test_replay_demo_cli_parser() -> None:
    args = build_replay_parser().parse_args(
        ["--source", "dart", "--limit", "5", "--interval", "0.5"]
    )
    assert args.source == "dart"
    assert args.limit == 5
    assert args.interval == 0.5
