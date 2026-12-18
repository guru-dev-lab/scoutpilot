"""3-day retention (owner, 18 Dec: "more than 3 days... completely delete them").
A job goes when it was POSTED or FOUND more than 3 days ago; saved and applied
jobs stay; a posting older than 3 days is refused at insert so the next sweep
cannot bring it back as new.
Run: DATABASE_PATH=/tmp/sp/r.db PYTHONPATH=$PWD .venv/bin/python tests/test_retention.py"""
import asyncio
from datetime import datetime, timedelta, timezone
import database as d

now = datetime.now(timezone.utc)
iso = lambda dt: dt.isoformat()
day = lambda n: (now - timedelta(days=n)).strftime("%Y-%m-%dT00:00:00")
CASES = [  # title, posted_at, first_seen_at, status, kept?
    ("fresh posted 1d found now", iso(now - timedelta(days=1)), iso(now), "new", True),
    ("posted 4d found now", iso(now - timedelta(days=4)), iso(now), "new", False),
    ("posted 30d Z found now", (now - timedelta(days=30)).strftime("%Y-%m-%dT%H:%M:%SZ"), iso(now), "new", False),
    ("no posted, found 2d", "", iso(now - timedelta(days=2)), "new", True),
    ("no posted, found 4d", "", iso(now - timedelta(days=4)), "new", False),
    ("date-only 3 days ago (end of day < 3d)", day(3), iso(now), "new", True),
    ("date-only 5 days ago", day(5), iso(now), "new", False),
    ("bare date 5 days ago", day(5)[:10], iso(now), "new", False),
    ("unreadable posted, found now", "Posted 2 Days Ago", iso(now), "new", True),
    ("posted 10d but SAVED", iso(now - timedelta(days=10)), iso(now - timedelta(days=10)), "saved", True),
    ("posted 10d but APPLIED", iso(now - timedelta(days=10)), iso(now - timedelta(days=10)), "applied", True),
    ("posted 71h found now", iso(now - timedelta(hours=71)), iso(now), "new", True),
]


async def main():
    await d.init_db()
    db = await d.get_db()
    for i, (t, p, f, st, _) in enumerate(CASES):
        await db.execute(
            "INSERT INTO jobs (hash, title, company_name, location, work_type, source, source_url, "
            "posted_at, first_seen_at, relevance_score, status, scored_at) VALUES "
            "(?,?,?,?,?,?,?,?,?,?,?,?)",
            (f"r{i}", t, "Acme", "Remote, US", "remote", "greenhouse", f"https://x/{i}", p, f, 90, st, iso(now)))
    await db.commit(); await db.close()

    out = await d.cleanup_old_jobs()
    db = await d.get_db()
    left = {r[0] for r in await (await db.execute("SELECT title FROM jobs")).fetchall()}
    await db.close()
    bad = [(t, want) for t, _, _, _, want in CASES if (t in left) != want]
    assert not bad, bad
    assert out["deleted"] == sum(1 for c in CASES if not c[4]), out
    again = await d.cleanup_old_jobs()
    assert again["deleted"] == 0, "idempotent"

    # Insert gate, through insert_job itself.
    assert d.posted_too_old(iso(now - timedelta(days=4)))
    assert not d.posted_too_old(iso(now - timedelta(days=2)))
    assert not d.posted_too_old("") and not d.posted_too_old("garbage")
    before = d.REJECT_REASONS["posted_over_retention"]
    ok = await d.insert_job({"title": "Data Analyst", "company_name": "OldCo", "location": "Remote, US",
                             "source": "greenhouse", "source_url": "https://old/1",
                             "posted_at": iso(now - timedelta(days=9))})
    assert ok is False and d.REJECT_REASONS["posted_over_retention"] == before + 1
    print(f"OK: deleted {out['deleted']}, kept {len(left)} (saved/applied kept), old postings refused at insert")


asyncio.run(main())
