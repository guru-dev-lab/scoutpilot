"""Built In source: real cards captured from Railway 17 Dec 2026
(tests/fixtures/builtin_search.html: BAE x2 normal apply, Cin7 Easy Apply,
plus the page's JSON-LD ItemList). Run:
DATABASE_PATH=/tmp/sp/b.db PYTHONPATH=$PWD .venv/bin/python tests/test_builtin.py"""
import asyncio, os
from datetime import datetime, timezone, timedelta
import httpx
import builtin_source as b

HERE = os.path.dirname(__file__)
PAGE = open(os.path.join(HERE, "fixtures", "builtin_search.html")).read()

# 1. parse: Easy Apply skipped, fields read
rows, st = b.parse_page(PAGE, profile_id=7)
assert st["cards"] == 3 and st["easy_apply"] == 1 and st["unparsed"] == 0, st
assert len(rows) == 2, [r["title"] for r in rows]
assert all("Cin7" != r["company_name"] for r in rows), "Easy Apply card leaked"
by_id = {r["source_url"].rsplit("/", 1)[1]: r for r in rows}
r = by_id["13615343"]
assert r["title"] == "Business Intelligence Analyst", r["title"]
assert r["company_name"] == "BAE Systems, Inc.", r["company_name"]
assert r["source_url"] == "https://builtin.com/job/business-intelligence-analyst/13615343"
assert r["source"] == "builtin" and r["is_direct_apply"] is False and r["direct_apply_url"] == ""
assert r["search_profile_id"] == 7
assert r["location"].endswith("USA"), r["location"]
assert r["_posted_label"] == "Yesterday", r["_posted_label"]
assert r["posted_at"], "posted label not converted"
assert "Tableau" in r["description"], r["description"][:200]   # JSON-LD summary joined
r2 = by_id["10631752"]
assert r2["_workplace_label"] == "Remote or Hybrid", r2["_workplace_label"]
assert r2["work_type"] in ("remote", "hybrid"), r2["work_type"]
assert (r2["salary_min"], r2["salary_max"]) == (97000, 165000), (r2["salary_min"], r2["salary_max"])
assert r2["_posted_label"].startswith("Reposted"), r2["_posted_label"]

# 1b. "5 Locations" -> the places in the tooltip (real markup, 17 Dec)
MULTI = ('<div id="job-card-999" data-id="job-card">'
         '<a href="/company/x" data-id="company-title" class="a"><span>Acme</span></a>'
         '<a href="/job/data-analyst/999" target="_blank" data-id="job-card-title" class="b">Data Analyst</a>'
         '<span class="c"><i class="fa-regular fa-clock fs-xs"></i>2 Hours Ago</span>'
         '<div class="d-flex"><div class="e"><i class="fa-regular fa-location-dot fs-xs text-pretty-blue"></i></div>\n'
         '<div><span class="font-barlow text-gray-04 text-decoration-underline z-1 cursor-pointer" data-bs-toggle="tooltip" '
         'data-bs-placement="bottom" data-bs-html="true" role="tooltip" aria-label="Job locations" data-bs-title="'
         '&lt;div class=&#x27;text-truncate&#x27;&gt;Maryland, USA&lt;/div&gt;&lt;div class=&#x27;text-truncate&#x27;&gt;'
         'Wilmington (Delaware), DE, USA&lt;/div&gt;">2 Locations\n   </span></div></div></div>')
mrows, _ = b.parse_page(MULTI)
assert mrows and mrows[0]["location"] == "Maryland, USA; Wilmington (Delaware), DE, USA", mrows[0]["location"]

# 2. labels
now = datetime(2026, 12, 17, 12, 0, tzinfo=timezone.utc)
iso = lambda s: datetime.fromisoformat(b.posted_from_label(s, now))
assert iso("2 Hours Ago") == now - timedelta(hours=2)
assert iso("An Hour Ago") == now - timedelta(hours=1)
# Day-granular labels carry no clock time: stored date-only, like Indeed, so the
# board ranks them with every other site's "posted yesterday" (owner 17 Dec:
# "WHY ARE THEY DOWN WHEN YOU JUST FETCHED THEM").
assert b.posted_from_label("Reposted Yesterday", now) == "2026-12-16T00:00:00"
assert b.posted_from_label("Reposted 6 Days Ago", now) == "2026-12-11T00:00:00"
assert b.posted_from_label("30+ Days Ago", now) == "2026-11-17T00:00:00"
assert b.posted_from_label("2 Weeks Ago", now) == "2026-12-03T00:00:00"
# repair of rows stored before the fix: posted = found - whole days -> date-only
assert b.day_label_repair("2026-12-16T13:03:48.1+00:00", "2026-12-17T13:03:48.2+00:00") == "2026-12-16T00:00:00"
assert b.day_label_repair("2026-12-17T03:52:16+00:00", "2026-12-17T13:52:16+00:00") is None  # "10 Hours Ago" stays precise
assert b.day_label_repair("2026-12-16T00:00:00", "2026-12-17T13:52:16+00:00") is None       # already date-only
assert iso("34 Minutes Ago") == now - timedelta(minutes=34)
assert b.posted_from_label("Featured", now) == ""
assert b._salary("85K-100K Annually") == (85000, 100000)
assert b._salary("40-55 Hourly") == (0, 0)
assert b.work_type_from_label("Remote", "Austin, TX, USA", "x", "") == ("remote", True)
assert b.work_type_from_label("Hybrid", "Austin, TX, USA", "x", "") == ("hybrid", False)
assert b.work_type_from_label("In-Office", "Austin, TX, USA", "x", "") == ("onsite", False)
# mixed label, nothing in the text -> hybrid, never remote from the label alone
assert b.work_type_from_label("In-Office or Remote", "Denver, CO, USA", "Analyst", "") == ("hybrid", False)

# 3. rotation covers every term
terms = ["a", "b", "c", "d", "e", "f", "g"]
seen = set()
for cycle in range(1, 4):
    seen |= set(b.pick_terms(terms, cycle))
assert seen == set(terms), seen

# 4. scrape: inserts, paging stops on a short page, URL carries the day filter
calls, got = [], []
class FakeClient:
    async def get(self, url):
        calls.append(url)
        return httpx.Response(200, text=PAGE)

import database
async def fake_insert(j):
    got.append(j); return True
database.insert_job = fake_insert
res = asyncio.run(b.scrape_builtin("business intelligence analyst", 3, remote=True, client=FakeClient()))
assert res["inserted"] == 2 and res["pages"] == 1 and res["easy_apply"] == 1, res
assert len(calls) == 1 and "/jobs/remote?search=business%20intelligence%20analyst" in calls[0] \
       and "daysSinceUpdated=1" in calls[0] and "page=1" in calls[0], calls
assert not any(k.startswith("_") for k in got[0]), "private keys reached insert_job"

# 5. dry run inserts nothing
got.clear()
res = asyncio.run(b.scrape_builtin("x", 3, client=FakeClient(), dry_run=True))
assert not got and len(res["sample"]) == 2, res

# 6. an HTTP error stops the term and is reported
class Blocked:
    async def get(self, url):
        return httpx.Response(403, text="no")
res = asyncio.run(b.scrape_builtin("x", 3, client=Blocked()))
assert res["status"] == 403 and res["pages"] == 0 and res["inserted"] == 0, res
# 6. the boot repair, through the real database (rows saved before v2.57.3)
async def _repair_case():
    await database.init_db()
    db = await database.get_db()
    try:
        for jid, posted, seen in ((9001, "2026-12-16T13:03:48.143813+00:00", "2026-12-17T13:03:48.143900+00:00"),
                                  (9002, "2026-12-17T03:52:16+00:00", "2026-12-17T13:52:16+00:00")):
            await db.execute("INSERT INTO jobs (id, title, company_name, source, source_url, posted_at, "
                             "first_seen_at, hash) VALUES (?, 't', 'c', 'builtin', ?, ?, ?, ?)",
                             (jid, f"https://builtin.com/job/x/{jid}", posted, seen, f"h{jid}"))
        await db.commit()
    finally:
        await db.close()
    n = await b.repair_stored_day_labels()
    db = await database.get_db()
    try:
        got = dict(await (await db.execute("SELECT id, posted_at FROM jobs WHERE id IN (9001, 9002)")).fetchall())
    finally:
        await db.close()
    assert n == 1 and got[9001] == "2026-12-16T00:00:00" and got[9002] == "2026-12-17T03:52:16+00:00", (n, got)
    assert await b.repair_stored_day_labels() == 0   # idempotent
asyncio.run(_repair_case())
print("OK: Built In parse, Easy Apply skipped, labels, pay, rotation, paging, dry run, errors, day-label repair")
