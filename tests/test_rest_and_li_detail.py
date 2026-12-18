"""v2.66.0: rests survive a restart, and the free LinkedIn pass reads the job
pages of the best new LinkedIn rows inside its own budget and breaker.

Run: DATABASE_PATH=/tmp/sp/rd.db PYTHONPATH=$PWD .venv/bin/python tests/test_rest_and_li_detail.py"""
import os
import tempfile
# Never touch a real database or real rests (Codex review): own temp folder,
# set before database/config are imported.
os.environ["DATABASE_PATH"] = os.path.join(tempfile.mkdtemp(), "t.db")
import asyncio
import time
from datetime import datetime, timezone
from unittest.mock import patch

import httpx

import database as d
import rest_store
import scraper as s

s.LI_FREE_GAP = 0
s.LI_FREE_PACE_MIN = s.LI_FREE_PACE_MAX = 0   # pacing tested in test_linkedin_free 16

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



def views_of(calls):
    return [c[-3:] for c in calls if "/jobs/view/" in c]


# 2. v2.67.0: the search runs first; when it was a single request, ONE job page
#    of the best new row (relevance >= 70) is read. 90 first, then 80; 30 never.
asyncio.run(seed())
s._LI_DETAIL_TRIED.clear()
s._LI_FREE.update(until=0.0, strikes=0, cycle=0)
out, calls = run(site)
assert views_of(calls) == ["111"] and "jobs-guest" in calls[0], calls
assert out["requests"] == len(calls) == 2 <= out["budget"] and out["detail"] == 1, out
out2, calls2 = run(site)
assert views_of(calls2) == ["222"], calls2
r = asyncio.run(rows())
assert r["111"]["is_direct_apply"] == 1 and r["111"]["description"].startswith("We need")
assert r["111"]["scored_at"] is None, "re-scored with the description"
assert r["222"]["is_direct_apply"] == 0 and r["222"]["description"], "Easy Apply stays a board row"
assert r["333"]["description"] == ""
assert out.get("detail_offsite") == 1 and out2.get("detail_easy_apply") == 1
print("OK: one job page per pass after the search, best rows first, offsite -> direct apply")

# 3. a row is never read twice, and a row under 70 is never read.
out, calls = run(site)
assert views_of(calls) == [], calls

# 4. a login wall stops the pass and rests LinkedIn; the rest is saved.
asyncio.run(seed())
s._LI_DETAIL_TRIED.clear()
s._LI_FREE.update(until=0.0, strikes=0)
out, calls = run(lambda req: httpx.Response(200, text='<html><form id="authwall"></form></html>'))
assert len(calls) == 1 and out["blocked"] == "challenge" and out["rest_min"] == 30, (calls, out)
saved = rest_store.load("linkedin")["state"]
assert saved["until"] - time.monotonic() > 29 * 60, "LinkedIn rest written to disk"
print("OK: a login wall rests LinkedIn, and the rest is saved for the next boot")

# 5. v2.66.1: a real job page carries a sign-in pop-up next to the description.
MODAL_PAGE = ('<html><form class="sign-in-modal"><input name="session_password"></form>'
              + OFFSITE_PAGE[6:])
asyncio.run(seed())
s._LI_DETAIL_TRIED.clear()
s._LI_FREE.update(until=0.0, strikes=0)
out, calls = run(lambda req: httpx.Response(200, text=MODAL_PAGE if "/jobs/view/" in str(req.url) else ""))
assert not out.get("blocked") and out.get("detail_offsite") == 1, out
print("OK: sign-in pop-up on a real job page is not a block")

# 6. redirects are never followed; another job page = skip (never hide on a
#    guess, Codex review of 2.66.2); only expired_jd_redirect hides; 404 hides.
def redirect_to(loc):
    def h(req):
        if "/jobs/view/" in str(req.url):
            return httpx.Response(301, headers={"location": loc})
        return httpx.Response(200, text="")
    return h
for loc, hidden in (("https://www.linkedin.com/jobs/view/111/x", False),
                    ("https://www.linkedin.com/jobs/search?somewhere=else", False),
                    ("https://www.linkedin.com/jobs/search?trk=expired_jd_redirect", True)):
    asyncio.run(seed())
    s._LI_DETAIL_TRIED.clear()
    s._LI_FREE.update(until=0.0, strikes=0)
    out, calls = run(redirect_to(loc))
    assert not any("/x" in c or "somewhere" in c or "expired" in c for c in calls), "never followed"
    assert out["requests"] == len(calls) == 2, (out, calls)
    assert (out.get("detail_gone") == 1) == hidden and (out.get("detail_moved") == 1) != hidden, (loc, out)

# 7. a redirect to the login wall is a block.
asyncio.run(seed())
s._LI_DETAIL_TRIED.clear()
s._LI_FREE.update(until=0.0, strikes=0)
out, calls = run(redirect_to("https://www.linkedin.com/authwall?trk=x"))
assert len(calls) == 2 and out["blocked"] == 302, (calls, out)
print("OK: redirects never followed, unknown target skipped, only expiry hides, login redirect = block")

# 8. Codex review: a 429 on a job page carries Retry-After too.
asyncio.run(seed())
s._LI_DETAIL_TRIED.clear()
s._LI_FREE.update(until=0.0, strikes=0)
out, calls = run(lambda req: httpx.Response(429, headers={"retry-after": "5400"})
                 if "/jobs/view/" in str(req.url) else httpx.Response(200, text=""))
assert out["blocked"] == 429 and out["rest_min"] == 90, out
print("OK: a job-page 429 honours Retry-After")
