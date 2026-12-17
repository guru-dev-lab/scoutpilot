"""Freshness meter: minutes from posted to found, per source (v2.58.0).

Run:  PYTHONPATH=$PWD .venv/bin/python tests/test_freshness.py
"""
from datetime import datetime, timezone

import freshness as fr

# lag and exclusion reasons
assert fr.lag_minutes("2026-12-17T10:00:00+00:00", "2026-12-17T10:12:00+00:00") == (12.0, "")
assert fr.lag_minutes("2026-12-17T10:00:00Z", "2026-12-17 10:03:00") == (3.0, "")   # space format, naive = UTC
assert fr.lag_minutes("2026-12-16T00:00:00", "2026-12-17T10:00:00+00:00") == (None, "date_only")
assert fr.lag_minutes("", "2026-12-17T10:00:00+00:00") == (None, "no_posted")
assert fr.lag_minutes("2026-12-16", "2026-12-17T10:00:00+00:00") == (None, "date_only")   # bare date (Codex review)
assert fr.lag_minutes("yesterday", "2026-12-17T10:00:00+00:00") == (None, "unreadable")
assert fr.lag_minutes("2026-12-17T12:00:00+00:00", "2026-12-17T10:00:00+00:00") == (None, "future")
assert fr.lag_minutes("2026-12-17T10:02:00+00:00", "2026-12-17T10:00:00+00:00") == (0.0, "")  # skew, not future

rows = [
    ("greenhouse", "2026-12-17T10:00:00+00:00", "2026-12-17T10:04:00+00:00", "remote"),   # 4 min
    ("greenhouse", "2026-12-17T10:00:00+00:00", "2026-12-17T10:20:00+00:00", "onsite"),   # 20 min
    ("greenhouse", "2026-12-17T10:00:00+00:00", "2026-12-17T13:00:00+00:00", "remote"),   # 180 min
    ("indeed", "2026-12-17T00:00:00", "2026-12-17T10:00:00+00:00", "remote"),             # date-only
    ("ashby", "2026-12-17T10:00:00+00:00", "2026-12-17T10:01:00+00:00", "remote"),        # 1 min
    ("ashby", "2026-12-17T10:00:00+00:00", "2026-12-17T10:09:00+00:00", "onsite"),        # 9 min
    ("governmentjobs", "2026-12-17T10:00:00+00:00", "2026-12-17T10:00:01+00:00", "remote"),  # scrape time
]
out = fr.compute(rows)
gh = out["by_source"]["greenhouse"]
assert gh["n"] == 3 and gh["p50_min"] == 20.0 and gh["p90_min"] == 180.0, gh
assert gh["pct_le_5m"] == 33.3 and gh["pct_le_30m"] == 66.7 and gh["pct_le_120m"] == 66.7, gh
assert "updated_at" in gh["estimate"], gh
assert out["by_source"]["indeed"] == {"n": 0, "excluded": {"date_only": 1}}, out["by_source"]["indeed"]
assert list(out["by_source"])[0] == "ashby", list(out["by_source"])    # fastest first
# even count: true median (Codex review), not the lower middle value
assert out["by_source"]["ashby"]["p50_min"] == 5.0, out["by_source"]["ashby"]
assert out["by_source"]["governmentjobs"] == {"n": 0, "excluded": {"scrape_time_as_posted": 1}}
# remote total holds measured sources only (greenhouse is an estimate source)
rem = out["remote_all_sources"]
assert rem["n"] == 1 and rem["excluded"] == {"date_only": 1, "scrape_time_as_posted": 1}, rem
assert "greenhouse" in rem["note"], rem

# since-deploy cohort drops rows found earlier
late = fr.compute(rows, since=datetime(2026, 12, 17, 10, 10, tzinfo=timezone.utc))
assert set(late["by_source"]) == {"greenhouse"} and late["by_source"]["greenhouse"]["n"] == 2, late

print("OK: freshness lag, exclusions, percentiles, buckets, ordering, remote, since-deploy cohort")

# v2.58.1: posted-time cohort and found_late (agreed with Codex)
p = fr.compute(rows, since=datetime(2026, 12, 17, 9, 59, tzinfo=timezone.utc), since_field="posted")
assert p["by_source"]["greenhouse"]["n"] == 3, p
f = fr.compute(rows, late_after_min=60)
assert f["by_source"]["greenhouse"]["found_late"] == 1 and f["by_source"]["ashby"]["found_late"] == 0, f
assert "workday" in fr.ESTIMATE_NOTES

# the real route, through a real SQLite database (mixed ISO formats)
import asyncio, os
os.environ.setdefault("DATABASE_PATH", "/tmp/scoutpilot-test-freshness.db")
import database, main as app_main


async def _route():
    await database.init_db()
    db = await database.get_db()
    try:
        ins = ("INSERT INTO jobs (title, company_name, source, source_url, posted_at, first_seen_at, hash, "
               "relevance_score, scored_at, work_type) VALUES ('Data Analyst','c',?,?,?,?,?,90,'x','remote')")
        await db.execute(ins, ("ashby", "u1", "PLACEHOLDER", "PLACEHOLDER", "h1"))
        # fresh: posted 10 min ago (ISO with offset + micros), found now
        await db.execute("UPDATE jobs SET posted_at = strftime('%Y-%m-%dT%H:%M:%f+00:00','now','-10 minutes'), "
                         "first_seen_at = strftime('%Y-%m-%dT%H:%M:%f+00:00','now') WHERE hash='h1'")
        # old posting found now (posted 10 days ago, space format)
        await db.execute(ins, ("greenhouse", "u2", "PLACEHOLDER", "PLACEHOLDER", "h2"))
        await db.execute("UPDATE jobs SET posted_at = datetime('now','-10 days'), "
                         "first_seen_at = strftime('%Y-%m-%dT%H:%M:%f+00:00','now') WHERE hash='h2'")
        await db.commit()
    finally:
        await db.close()
    app_main._FRESHNESS_CACHE.clear()
    r = await app_main.api_debug_freshness(hours=48, min_relevance=50)
    assert set(r["posted"]["by_source"]) == {"ashby"}, r["posted"]
    a = r["posted"]["by_source"]["ashby"]
    assert a["n"] == 1 and 9.0 <= a["p50_min"] <= 11.0, a
    assert r["found"]["by_source"]["greenhouse"]["found_late"] == 1, r["found"]
    assert r["found"]["by_source"]["ashby"]["found_late"] == 0, r["found"]

asyncio.run(_route())
print("OK: posted cohort, found_late, route through SQLite")
