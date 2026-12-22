import os

import pytest

from benchmarks.run_explain_benchmark import (
    _cleanup,
    run_benchmarks,
    seed_synthetic_dataset,
)
from core.shared.db import create_engine, create_session_factory

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_PG_INTEGRATION") != "1",
    reason="Set RUN_PG_INTEGRATION=1 with a live PostgreSQL 16 database.",
)


async def test_explain_benchmark_runs_cleanly_on_postgres() -> None:
    engine = create_engine()
    factory = create_session_factory(engine)
    try:
        async with factory() as session, session.begin():
            entity_id = await seed_synthetic_dataset(
                session,
                events=2000,
                queue_rows=1000,
                dlq_rows=500,
            )
        async with factory() as session, session.begin():
            results = await run_benchmarks(
                session,
                target_entity_id=entity_id,
                offset_depth=1000,
            )
        assert len(results) == 10
        assert all(r.execution_ms >= 0.0 for r in results)
        # Ensure at least the keyset cursor query uses an index scan plan
        keyset_result = next(r for r in results if "Keyset Cursor" in r.variant)
        assert "Index" in keyset_result.primary_scan

        async with factory() as session, session.begin():
            await _cleanup(session)
    finally:
        await engine.dispose()
