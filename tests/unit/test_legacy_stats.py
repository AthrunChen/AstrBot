import asyncio
from datetime import datetime, timedelta

import pytest

from astrbot.core.db.sqlite import SQLiteDatabase


@pytest.mark.asyncio
async def test_sync_stats_during_lazy_initialization(temp_db: SQLiteDatabase):
    """Legacy readers must not wait for the loop performing the first migration."""
    readers = [asyncio.create_task(temp_db.count_platform_stats()) for _ in range(2)]
    await asyncio.sleep(0)
    try:
        with pytest.warns(DeprecationWarning):
            assert temp_db.get_total_message_count() == 0
    finally:
        await asyncio.gather(*readers)


@pytest.mark.asyncio
@pytest.mark.parametrize("in_memory", [False, True])
async def test_sync_stats_read_committed_platform_counts(tmp_path, in_memory):
    """Legacy totals span all time while both platform queries use the window."""
    path = ":memory:" if in_memory else str(tmp_path / "counts.db")
    db = SQLiteDatabase(path)
    now = datetime.now().replace(microsecond=0)
    try:
        for age, count in [(1, 2), (2, 3), (26, 7)]:
            await db.insert_platform_stats(
                "bot", "test", count, now - timedelta(hours=age)
            )

        # A new handle can read existing counters even before its first async call.
        reader = db if in_memory else SQLiteDatabase(path)
        with pytest.warns(DeprecationWarning):
            assert reader.get_total_message_count() == 12
            stats = reader.get_base_stats()
            grouped = reader.get_grouped_base_stats()
        assert sorted(p.count for p in stats.platform) == [2, 3]
        assert [(p.name, p.count) for p in grouped.platform] == [("bot", 5)]
    finally:
        await db.engine.dispose()
