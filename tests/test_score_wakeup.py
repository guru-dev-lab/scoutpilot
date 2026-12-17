"""Offline test with isolated SQLite database."""
import asyncio
import tempfile
from pathlib import Path
from unittest.mock import AsyncMock, patch
import database as db


async def check():
    await db.init_db()
    job = dict(title="Data Analyst", company_name="Example", location="United States",
               source="indeed", source_url="https://example.org/one")
    try:
        assert await db.insert_job(job)
        assert await db.insert_job(dict(job, title="Research Associate", source_url="https://example.org/two"))
        with patch.object(asyncio, "sleep", AsyncMock()) as pause:
            await asyncio.wait_for(db.wait_for_scoring(60), timeout=1)
            pause.assert_awaited_once_with(2)
            assert len(await db.get_unscored_jobs()) == 2
            assert not await db.insert_job(job)
            await db.wait_for_scoring(0.01)
            pause.assert_awaited_once()
    finally:
        await db.close_reader()


with tempfile.TemporaryDirectory() as tmp, patch.object(db, "DB_PATH", str(Path(tmp) / "test.db")):
    asyncio.run(check())
