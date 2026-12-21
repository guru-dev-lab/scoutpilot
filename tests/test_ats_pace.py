"""v2.68.0 (Codex review 21 Dec): Workable and Recruitee get a steady shared
rate; a refused Workable widget call fires no second request; the throttled
platforms start their list somewhere new so no board is always last.
Run: PYTHONPATH=$PWD .venv/bin/python tests/test_ats_pace.py"""
import os
import tempfile
os.environ["DATABASE_PATH"] = os.path.join(tempfile.mkdtemp(), "t.db")
import asyncio
from unittest.mock import patch

import httpx

import ats_scraper as a

# 1. Every Recruitee subdomain shares ONE limiter; Workable has its own.
l1 = a._limiter_for("https://acme.recruitee.com/api/offers/")
l2 = a._limiter_for("https://other.recruitee.com/api/offers/")
assert l1 is not None and l1 is l2, (l1, l2)
w = a._limiter_for("https://apply.workable.com/api/v1/widget/accounts/acme")
assert w is not None and w is not l1 and w.rate == 0.5 and w.max_inflight == 1, w
assert a._limiter_for("https://recruitee.com.evil.example/x") is None
print("OK: one shared limiter for all Recruitee boards, a 0.5/s one for Workable")

# 2. A 429 on the Workable widget makes NO second (v3) request.
calls = []
def handler(req):
    calls.append(str(req.url))
    return httpx.Response(429, headers={"retry-after": "30"})
async def go():
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
        return await a.fetch_workable(c, {"slug": "acme", "name": "Acme"}, 1, ["Data Analyst"])
rows = asyncio.run(go())
assert rows == [] and len(calls) == 1 and "/widget/" in calls[0], calls
print("OK: a refused Workable widget call is not followed by a v3 call")

# 3. The throttled platforms start somewhere new every 10 minutes; others don't.
companies = [{"ats": "workable", "slug": f"w{i}"} for i in range(50)] + \
            [{"ats": "greenhouse", "slug": f"g{i}"} for i in range(5)]
firsts = set()
for t in range(0, 6000, 600):
    with patch.object(a.time, "time", return_value=1_800_000_000 + t):
        got = a.get_rotation_slice(companies, 0, "workable")
        assert sorted(c["slug"] for c in got) == sorted(f"w{i}" for i in range(50))
        firsts.add(got[0]["slug"])
        assert [c["slug"] for c in a.get_rotation_slice(companies, 0, "greenhouse")] == [f"g{i}" for i in range(5)]
assert len(firsts) >= 5, firsts
print("OK: Workable's list starts somewhere new each 10 minutes, every board kept")
