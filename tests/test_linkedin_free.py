"""Free LinkedIn (v2.64.0, reshaped v2.67.0 "new only"): no proxy, remote only,
ONE OR-search for every profile title, newest first, last 15 minutes, stop at
the first known card, a tiny budget, and the first sign of a block rests
LinkedIn. Run through the real linkedin_free_pass -> scrape_linkedin_guest with
a fake LinkedIn.
Run: PYTHONPATH=$PWD .venv/bin/python tests/test_linkedin_free.py"""
import os
import tempfile
os.environ["DATABASE_PATH"] = os.path.join(tempfile.mkdtemp(), "t.db")
import asyncio
from datetime import datetime, timezone
from unittest.mock import patch

import httpx

import scraper as s

s.LI_FREE_GAP = 0
NOW = datetime.now(timezone.utc).strftime("%Y-%m-%d")
TERMS = ["Data Analyst", "BI Analyst", "Analytics Analyst", "Reporting Analyst"]


def card(i):
    return ('<li><h3 class="base-search-card__title">Data Analyst %d</h3>'
            '<h4 class="base-search-card__subtitle"><a href="#">Acme %d</a></h4>'
            '<span class="job-search-card__location">United States</span>'
            '<a href="https://www.linkedin.com/jobs/view/%d"></a>'
            '<time datetime="%s"></time></li>') % (i, i, 9000 + i, NOW)


def run(handler, profiles, insert_ok=lambda job: True, terms=TERMS):
    calls = []
    real = httpx.AsyncClient

    def client(**kw):
        kw.pop("proxy", None)
        def h(req):
            calls.append(req)
            return handler(req, len(calls))
        return real(transport=httpx.MockTransport(h), **kw)

    inserted = []
    async def fake_insert(job):
        if insert_ok(job):
            inserted.append(job)
            return True
        return False

    async def no_details(n, stats):
        return None

    with patch.object(s.httpx, "AsyncClient", client), patch.object(s, "insert_job", fake_insert), \
         patch.object(s, "_li_free_details", no_details), \
         patch.object(s, "_build_profile_terms", lambda p: terms):
        out = asyncio.run(s.linkedin_free_pass(profiles))
    return out, calls, inserted


PROFILES = [{"id": 1, "title": "Data Analyst"}, {"id": 2, "title": "BI Analyst"}]
page = lambda req, n: httpx.Response(200, text="".join(card(n * 10 + i) for i in range(10)))

# 1. one OR query for every title (deduped across profiles), remote, last 15 min,
#    newest first; an all-new page 1 earns page 2, never more.
import time
s._LI_FREE.update(until=0.0, strikes=0, cycle=0, last_ok_wall=time.time())
out, calls, ins = run(page, PROFILES)
assert out["blocked"] is None and out["inserted"] == 20, out
assert len(calls) == 2 <= s.LI_FREE_MAX_REQUESTS, len(calls)
p = calls[0].url.params
assert p["keywords"] == '"Data Analyst" OR "BI Analyst" OR "Analytics Analyst" OR "Reporting Analyst"', p
assert p["f_WT"] == "2" and p["f_TPR"] == "r900" and p["sortBy"] == "DD", p
assert [c.url.params["start"] for c in calls] == ["0", "10"]
assert all(j["source"] == "linkedin" and not j["is_direct_apply"] and j["search_profile_id"] == 1 for j in ins)
print("OK: one OR search for all titles, remote + last 15 min + newest first, page 2 only when page 1 all new")

# 2. Codex review: every card is read; a known card does NOT stop page 2 (order
#    is not proven strict). Page 2 is skipped only when page 1 was short or had
#    nothing new.
known = {"https://www.linkedin.com/jobs/view/9015"}
out, calls, ins = run(page, PROFILES, insert_ok=lambda j: j["source_url"] not in known)
assert len(calls) == 2 and out["inserted"] == 19, (len(calls), out)
out, calls, ins = run(page, PROFILES, insert_ok=lambda j: False)
assert len(calls) == 1 and out["inserted"] == 0, (len(calls), out)
out, calls, ins = run(lambda req, n: httpx.Response(200, text="".join(card(n * 10 + i) for i in range(7))),
                      PROFILES)
assert len(calls) == 1 and out["inserted"] == 7, (len(calls), out)
print("OK: page 2 only after a full page that still had new jobs")

# 2b. Codex review: after a rest the search reads back over the whole gap.
for gap, want in ((2 * 3600, 2 * 3600 + 300), (5 * 86400, s.LI_FREE_WINDOW_MAX), (60, 900)):
    s._LI_FREE.pop("title_ok", None)
    s._LI_FREE.update(until=0.0, strikes=0, last_ok_wall=time.time() - gap)
    out, calls, _ = run(lambda req, n: httpx.Response(200, text=""), PROFILES)
    got = int(calls[0].url.params["f_TPR"][1:])
    assert abs(got - want) <= 2, (gap, got, want)
s._LI_FREE.pop("last_ok_wall", None)
s._LI_FREE.pop("title_ok", None)
s._LI_FREE.update(until=0.0, strikes=0)
out, calls, _ = run(lambda req, n: httpx.Response(200, text=""), PROFILES)
assert calls[0].url.params["f_TPR"] == "r3600", "first ever pass: last hour"
assert s._LI_FREE["last_ok_wall"] > time.time() - 5, "a clean pass records its start"
print("OK: window covers the gap since the last good pass (15 min floor, 1 day cap)")

# 3. a 429 rests LinkedIn 30 min; Retry-After longer than that is honoured.
s._LI_FREE.update(until=0.0, strikes=0)
out, calls, _ = run(lambda req, n: httpx.Response(429), PROFILES)
assert out["blocked"] == 429 and len(calls) == 1 and out["rest_min"] == 30, out
s._LI_FREE.update(until=0.0, strikes=0)
out, calls, _ = run(lambda req, n: httpx.Response(429, headers={"retry-after": "7200"}), PROFILES)
assert out["rest_min"] == 120, out

# 4. resting: no request at all.
out, calls, _ = run(page, PROFILES)
assert calls == [] and out.get("resting_min", 0) > 0, out

# 5. a redirect off the guest endpoint (login wall) is a block; the rest doubles.
s._LI_FREE.update(until=0.0, strikes=1)
def authwall(req, n):
    return httpx.Response(302, headers={"location": "https://www.linkedin.com/authwall?trk=x"})
out, calls, _ = run(authwall, PROFILES)
assert out["blocked"] == 302 and out["rest_min"] == 60 and len(calls) == 1, out

# 6. a challenge page is a block.
s._LI_FREE.update(until=0.0, strikes=0)
out, calls, _ = run(lambda req, n: httpx.Response(
    200, text='<html><form action="/checkpoint/challenge"></form></html>'), PROFILES)
assert len(calls) == 1 and out["blocked"] == "challenge"

# 7. after a strike the budget is 1 request; a clean pass clears the strikes.
s._LI_FREE.update(until=0.0, strikes=1)
out, calls, _ = run(page, PROFILES)
assert len(calls) == 1 == out["budget"] and s._LI_FREE["strikes"] == 0, (len(calls), out)

# 8. a timeout never clears earlier strikes.
s._LI_FREE.update(until=0.0, strikes=1)
def timeout(req, n):
    raise httpx.ReadTimeout("offline")
out, calls, _ = run(timeout, PROFILES)
assert len(calls) == out["requests"] == 1 and s._LI_FREE["strikes"] == 1, out
print("OK: 429 / Retry-After / login redirect / challenge rest LinkedIn, budget 1 after a strike, timeout keeps strikes")

# 9. more titles than LI_FREE_MAX_TITLES rotate across passes; all get a turn.
many = [f"Title {i}" for i in range(20)]
asked = set()
for _ in range(3):
    s._LI_FREE.update(until=0.0, strikes=0)
    out, calls, _ = run(lambda req, n: httpx.Response(200, text=""), PROFILES, terms=many)
    q = calls[0].url.params["keywords"]
    assert q.count(" OR ") == s.LI_FREE_MAX_TITLES - 1, q
    asked |= {t.strip('"') for t in q.split(" OR ")}
assert asked == set(many), sorted(set(many) - asked)
print("OK: long title lists rotate, every title searched within a few passes")

# 10. Codex review of 2.67.0: Retry-After as seconds or HTTP date, honoured in
#     full even beyond our own 6 h cap.
from email.utils import format_datetime
from datetime import timedelta
r = httpx.Response(429, headers={"retry-after": format_datetime(datetime.now(timezone.utc) + timedelta(hours=3), usegmt=True)})
assert 3 * 3600 - 5 <= s._li_retry_after(r) <= 3 * 3600
assert s._li_retry_after(httpx.Response(429, headers={"retry-after": "90"})) == 90
assert s._li_retry_after(httpx.Response(429)) == 0
assert s._li_retry_after(httpx.Response(429, headers={"retry-after": "soon"})) == 0
s._LI_FREE.update(until=0.0, strikes=0)
out, calls, _ = run(lambda req, n: httpx.Response(429, headers={"retry-after": str(12 * 3600)}), PROFILES)
assert out["rest_min"] == 720, out
print("OK: Retry-After read as seconds or date, a 12 h request is honoured in full")

# 11. Codex review: rotating title groups each keep their own last good search;
#     a group's window reaches back to ITS last search, not the last pass.
many = [f"Title {i}" for i in range(24)]
for k in ("title_ok", "last_ok_wall"):
    s._LI_FREE.pop(k, None)
s._LI_FREE.update(until=0.0, strikes=0, cycle=-1)
empty = lambda req, n: httpx.Response(200, text="")
out, calls, _ = run(empty, PROFILES, terms=many)          # cycle 0: group A
group_a = [t.strip('"') for t in calls[0].url.params["keywords"].split(" OR ")]
for t in group_a:                                          # pretend A was searched 25 min ago
    s._LI_FREE["title_ok"][t.lower()] -= 25 * 60
out, calls, _ = run(empty, PROFILES, terms=many)          # cycle 1: group B
assert not set(group_a) & {t.strip('"') for t in calls[0].url.params["keywords"].split(" OR ")}
out, calls, _ = run(empty, PROFILES, terms=many)          # cycle 2: group A again
assert [t.strip('"') for t in calls[0].url.params["keywords"].split(" OR ")] == group_a
got = int(calls[0].url.params["f_TPR"][1:])
assert abs(got - (25 * 60 + 300)) <= 3, got
print("OK: rotating groups read back to their own last search")

# 12. Codex review: every allowed page full of new jobs is reported as saturated.
for k in ("title_ok",):
    s._LI_FREE.pop(k, None)
s._LI_FREE.update(until=0.0, strikes=0, last_ok_wall=time.time())
out, calls, _ = run(page, PROFILES)
assert out.get("saturated") == 1 and len(calls) == 2, out
out, calls, _ = run(lambda req, n: httpx.Response(200, text="".join(card(500 + n * 10 + i) for i in range(4))), PROFILES)
assert not out.get("saturated"), out
print("OK: a full budget of full pages is flagged as saturated")
