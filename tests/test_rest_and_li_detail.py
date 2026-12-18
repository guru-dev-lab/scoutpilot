"""v2.66.0: rests survive a restart, and the free LinkedIn pass reads the job
pages of the best new LinkedIn rows inside its own budget and breaker.

Run: DATABASE_PATH=/tmp/sp/rd.db PYTHONPATH=$PWD .venv/bin/python tests/test_rest_and_li_detail.py"""
import asyncio
import time
from datetime import datetime, timezone
from unittest.mock import patch

import httpx

import database as d
import rest_store
import scraper as s

s.LI_FREE_GAP = 0

# 1. rest_store round trip: monotonic in, monotonic out, wall clock on disk.
rest_store.save("workday", {"acme.wd1.myworkdayjobs.com": {"until": time.monotonic() + 3600, "strikes": 2}})
back = rest_store.load("workday")["acme.wd1.myworkdayjobs.com"]
assert back["strikes"] == 2 and 3590 < back["until"] - time.monotonic() <= 3600, back
assert rest_store.load("nothing") == {}
print("OK: rest timers saved to disk and restored")

NOW = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
DESC = "We need an analyst who builds dashboards in Power BI and writes SQL every day. " * 3
OFFSITE_PAGE = ('<html><a class="apply-button" data-tracking-control-name="public_jobs_apply-link-offsite_sign-up-modal">'
                'Apply</a><div class="show-more-less-html__markup">%s</div></html>' % DESC)
EASY_PAGE = '<html><button>Easy Apply</button><div class="show-more-less-html__markup">%s</div></html>' % DESC


async def seed():
    await d.init_db()
    db = await d.get_db()
    await db.execute("DELETE FROM jobs")
    for i, (rel, url) in enumerate([(90, "https://www.linkedin.com/jobs/view/111"),
                                     (80, "https://www.linkedin.com/jobs/view/222"),
                                     (30, "https://www.linkedin.com/jobs/view/333")]):
        await db.execute(
            "INSERT INTO jobs (hash, title, company_name, location, work_type, source, source_url, "
            "first_seen_at, relevance_score, status, scored_at, description) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
            (f"li{i}", f"Data Analyst {i}", "Acme", "United States", "remote", "linkedin", url, NOW, rel,
             "new", NOW, ""))
    await db.commit()
    await db.close()


async def rows():
    db = await d.get_db()
    out = {r["source_url"][-3:]: dict(r) for r in await (await db.execute(
        "SELECT source_url, is_direct_apply, description, scored_at FROM jobs")).fetchall()}
    await db.close()
    return out


def run(handler):
    calls = []
    real = httpx.AsyncClient

    def client(**kw):
        kw.pop("proxy", None)
        def h(req):
            calls.append(str(req.url))
            return handler(req)
        return real(transport=httpx.MockTransport(h), **kw)

    with patch.object(s.httpx, "AsyncClient", client), \
         patch.object(s, "_build_profile_terms", lambda p: ["Data Analyst", "BI Analyst"]):
        out = asyncio.run(s.linkedin_free_pass([{"id": 1, "title": "Data Analyst"}]))
    return out, calls


def site(req):
    u = str(req.url)
    if "/jobs/view/111" in u:
        return httpx.Response(200, text=OFFSITE_PAGE)
    if "/jobs/view/222" in u:
        return httpx.Response(200, text=EASY_PAGE)
    return httpx.Response(200, text="")   # search: no cards


# 2. details first: the two best rows (90, 80) read; 30 is below the bar.
asyncio.run(seed())
s._LI_DETAIL_TRIED.clear()
s._LI_FREE.update(until=0.0, strikes=0, cycle=0)
out, calls = run(site)
views = [c for c in calls if "/jobs/view/" in c]
assert [v[-3:] for v in views] == ["111", "222"], views
assert out["requests"] == len(calls) <= out["budget"] and out["detail"] == 2, out
r = asyncio.run(rows())
assert r["111"]["is_direct_apply"] == 1 and r["111"]["description"].startswith("We need")
assert r["111"]["scored_at"] is None, "re-scored with the description"
assert r["222"]["is_direct_apply"] == 0 and r["222"]["description"], "Easy Apply stays a board row"
assert r["333"]["description"] == ""
assert out.get("detail_offsite") == 1 and out.get("detail_easy_apply") == 1
print("OK: job pages of the best new rows read, offsite -> direct apply, Easy Apply stays a board row")

# 3. a row is never read twice; nothing left -> searches get the whole budget.
out, calls = run(site)
assert not [c for c in calls if "/jobs/view/" in c], calls

# 4. a login wall on a job page stops the pass and rests LinkedIn.
asyncio.run(seed())
s._LI_DETAIL_TRIED.clear()
s._LI_FREE.update(until=0.0, strikes=0)
out, calls = run(lambda req: httpx.Response(200, text='<html><form id="authwall"></form></html>'))
assert len(calls) == 1 and out["blocked"] == "challenge" and out["rest_min"] == 30, (calls, out)
saved = rest_store.load("linkedin")["state"]
assert saved["until"] - time.monotonic() > 29 * 60, "LinkedIn rest written to disk"
print("OK: a login wall on a job page rests LinkedIn, and the rest is saved for the next boot")
