"""Offline check for the recent Indeed pass. Run with PYTHONPATH=."""
import asyncio
from unittest.mock import AsyncMock, patch
import scraper as s


async def check():
    profiles = [
        dict(id=1, title="Data Analyst", remote_only=True, locations=["USA", "Ohio"]),
        dict(id=2, title="BI Analyst", remote_only=True),
    ]
    terms = {1: ["Data Analyst", "Reporting Analyst", "BI Analyst"], 2: ["BI Analyst"]}
    with patch.object(s, "get_enabled_sources", AsyncMock(return_value=set())) as enabled, \
         patch.object(s, "_build_profile_terms", lambda p: terms[p["id"]]), \
         patch.object(s, "scrape_jobspy", AsyncMock(return_value=[{}])) as fetch, \
         patch.object(s.asyncio, "sleep", AsyncMock()):
        assert await s.indeed_fast_pass(profiles, 0) == 0
        fetch.assert_not_called()
        enabled.return_value = {"indeed"}
        assert await s.indeed_fast_pass(profiles, 0) == 3
        calls = [c.kwargs for c in fetch.await_args_list]
        assert [c["search_term"] for c in calls] == ["Data Analyst", "BI Analyst", "Reporting Analyst"]
        assert all(c["hours_old"] == 1 and c["results_wanted"] == 100
                   and c["sites"] == ["indeed"] and c["is_remote"] and c["require_remote"] for c in calls)
        await s.indeed_fast_pass(profiles, 1)
        assert fetch.await_args.kwargs["location"] == "Ohio"
        assert await s.indeed_fast_pass(profiles, 2) == 2  # variant duplicates primary
        assert fetch.await_args.kwargs["profile_id"] == 2


        fetch.reset_mock()
        fetch.side_effect = asyncio.TimeoutError
        assert await s.indeed_fast_pass(profiles, 0) == 0
        fetch.assert_awaited_once()
        assert not s._get_jobspy_semaphore().locked()
        fetch.side_effect = None
        fetch.return_value = []
        for cycle in range(2):
            await s.indeed_fast_pass(profiles, cycle)
        fetch.reset_mock()
        await s.indeed_fast_pass(profiles, 0)
        fetch.assert_not_called()
        assert 1790 < s._indeed_resume_at - s.time.monotonic() <= 1800
        s._indeed_resume_at = 0

    import pandas as pd
    rows = pd.DataFrame([dict(site="indeed", title="Analyst", source_url="test", work_type=t)
                         for t in ("onsite", "remote", "hybrid")])
    with patch.object(s, "scrape_jobs", return_value=rows), \
         patch.object(s, "_normalize_job", lambda row, *args: row), \
         patch.object(s, "insert_job", AsyncMock(return_value=True)) as insert:
        raw = asyncio.Event()
        result = await s.scrape_jobspy("Analyst", sites=["indeed"], require_remote=True, raw_results=raw)
        assert raw.is_set()
        insert.assert_awaited_once()
        assert [j["work_type"] for j in result] == ["remote"]


asyncio.run(check())
