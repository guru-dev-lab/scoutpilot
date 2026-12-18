"""Free LinkedIn (v2.64.0): no proxy, remote only, last hour, a small request
budget, and the first sign of a block rests LinkedIn. Run through the real
linkedin_free_pass -> scrape_linkedin_guest with a fake LinkedIn.
Run: DATABASE_PATH=/tmp/sp/li.db PYTHONPATH=$PWD .venv/bin/python tests/test_linkedin_free.py"""
import asyncio
from datetime import datetime, timezone
from unittest.mock import patch

import httpx

import scraper as s

s.LI_FREE_GAP = 0
NOW = datetime.now(timezone.utc).strftime("%Y-%m-%d")


def card(i):
    return ('<li><h3 class="base-search-card__title">Data Analyst %d</h3>'
            '<h4 class="base-search-card__subtitle"><a href="#">Acme %d</a></h4>'
            '<span class="job-search-card__location">United States</span>'
            '<a href="https://www.linkedin.com/jobs/view/%d"></a>'
            '<time datetime="%s"></time></li>') % (i, i, 9000 + i, NOW)


def run(handler, profiles):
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
        inserted.append(job)
        return True
    with patch.object(s.httpx, "AsyncClient", client), patch.object(s, "insert_job", fake_insert), \
         patch.object(s, "_build_profile_terms", lambda p: ["Data Analyst", "BI Analyst", "Analytics Analyst",
                                                             "Reporting Analyst"]):
        out = asyncio.run(s.linkedin_free_pass(profiles))
    return out, calls, inserted


PROFILES = [{"id": 1, "title": "Data Analyst"}, {"id": 2, "title": "BI Analyst"}]

# 1. clean pass: rows inserted, only remote + last hour asked, budget respected
s._LI_FREE.update(until=0.0, strikes=0, cycle=0)
ok = lambda req, n: httpx.Response(200, text="".join(card(n * 10 + i) for i in range(10)))
out, calls, ins = run(ok, PROFILES)
assert out["blocked"] is None and out["inserted"] > 0, out
assert len(calls) <= s.LI_FREE_MAX_REQUESTS, len(calls)
assert all(c.url.params["f_WT"] == "2" and c.url.params["f_TPR"] == "r3600" for c in calls)
assert all(j["source"] == "linkedin" and not j["is_direct_apply"] for j in ins)

# 2. a 429 stops the pass at once and rests LinkedIn 30 min
s._LI_FREE.update(until=0.0, strikes=0)
out, calls, _ = run(lambda req, n: httpx.Response(200, text=card(n)) if n < 3 else httpx.Response(429), PROFILES)
assert out["blocked"] == 429 and len(calls) == 3, (out, len(calls))
assert out["rest_min"] == 30 and s._LI_FREE["strikes"] == 1

# 3. resting: no request at all
out, calls, _ = run(ok, PROFILES)
assert calls == [] and out.get("resting_min", 0) > 0, out

# 4. a redirect off the guest endpoint (login wall) counts as a block; rest doubles
s._LI_FREE["until"] = 0.0
def authwall(req, n):
    if "authwall" in str(req.url):
        return httpx.Response(200, text="<html>sign in</html>")
    return httpx.Response(302, headers={"location": "https://www.linkedin.com/authwall?trk=x"})
out, calls, _ = run(authwall, PROFILES)
assert out["blocked"] == 302 and out["rest_min"] == 60, out

# 5. a clean pass clears the strikes
s._LI_FREE["until"] = 0.0
out, _, _ = run(ok, PROFILES)
assert out["blocked"] is None and s._LI_FREE["strikes"] == 0
print("OK: free LinkedIn pass: budget, remote + last hour, 429/authwall rest (30 -> 60 min), clean pass clears")

def timeout_second(req, n):
    if n == 2:
        raise httpx.ReadTimeout("offline")
    return ok(req, n)

s._LI_FREE.update(until=0, strikes=1)
out, calls, _ = run(timeout_second, PROFILES)
print('timeout attempts',len(calls),out)
assert len(calls) == out["requests"] <= s.LI_FREE_MAX_REQUESTS
assert s._LI_FREE["strikes"] == 1
s._LI_FREE.update(until=0, strikes=0)
out, calls, _ = run(authwall, PROFILES)
assert len(calls) == 1
s._LI_FREE["until"] = 0
out, calls, _ = run(lambda req,n: httpx.Response(200,text='<html><form action="/checkpoint/challenge"></form></html>'), PROFILES)
assert len(calls) == 1 and out["blocked"] and out["rest_min"] == 60
print("OK: timeout accounting, redirect and challenge stop")

# v2.64.1: after a refusal the next pass spends half the budget.
s._LI_FREE.update(until=0, strikes=1)
out, calls, _ = run(ok, PROFILES)
assert len(calls) == s.LI_FREE_MAX_REQUESTS // 2 == out["budget"], (len(calls), out)
assert s._LI_FREE["strikes"] == 0
s._LI_FREE.update(until=0, strikes=5)
out, calls, _ = run(ok, PROFILES)
assert len(calls) == 2, len(calls)
print("OK: budget halves per strike (floor 2), clean pass restores it")
