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

# 4. v2.69.0: every Workday tenant shares ONE limiter: 2/s, 2 in flight, burst 1.
wa = a._limiter_for("https://lowes.wd5.myworkdayjobs.com/wday/cxs/lowes/X/jobs")
wb = a._limiter_for("https://pfizer.wd1.myworkdayjobs.com/wday/cxs/pfizer/Y/jobs")
assert wa is not None and wa is wb and wa.rate == 2.0 and wa.max_inflight == 2 and wa.burst == 1.0, wa
assert a._limiter_for("https://myworkdayjobs.com.evil.example/x") is None
wa._last_slowdown = -1e9
saved_start = a._PROCESS_START
a._PROCESS_START = -1e9
wa.on_rate_limited(1)
assert wa.rate == 1.5 and wa.burst == 1.0, (wa.rate, wa.burst)
wa.rate, wa.burst, wa.paused_until = 2.0, 1.0, 0.0
a._PROCESS_START = saved_start
print("OK: one shared Workday limiter, 2/s, burst 1, slows down on a 429")

# 5. A refused Workday tenant is NOT replayed at the end of the sweep.
def wd429(req):
    return httpx.Response(429)
async def go5():
    async with a.BoardClient(transport=httpx.MockTransport(wd429)) as c:
        a._CURRENT_COMPANY.set({"slug": "lowes"})
        await c.post("https://lowes.wd5.myworkdayjobs.com/wday/cxs/lowes/X/jobs", json={})
        return c.rate_limited
wa.paused_until = 0.0
assert asyncio.run(go5()) == []
wa.paused_until, wa.rate = 0.0, 2.0
print("OK: refused Workday tenants are rechecked next visit, not replayed")

# 6. A Workday sweep that overruns its slot takes the bucket that was due.
cos = [{"ats": "workday", "slug": f"t{i}"} for i in range(8)]
a._LAST_SLOT.clear()
T = 1_800_000_000 - (1_800_000_000 % a.ROTATION_SLOT_SECONDS)
order = []
for dt in (0, a.ROTATION_SLOT_SECONDS * 2 + 5, a.ROTATION_SLOT_SECONDS * 3 + 5):
    with patch.object(a.time, "time", return_value=T + dt):
        order.append(tuple(c["slug"] for c in a.get_rotation_slice(cos, 0, "workday")))
assert len(set(order)) == 3, order
b0 = (T // a.ROTATION_SLOT_SECONDS) % 4
assert order[1] == tuple(f"t{i}" for i in range(8) if i % 4 == (b0 + 1) % 4), order
a._LAST_SLOT.clear()
print("OK: a slow Workday sweep never skips a group of companies")

# 7. v2.69.1: a Cloudflare challenge rests only that site; it does NOT pause or
# slow the shared Workday pace (21 Dec: 41 challenges x 15 s stalled a sweep).
def wdch(req):
    return httpx.Response(429, headers={"cf-mitigated": "challenge", "content-type": "text/html"})
async def go7():
    async with a.BoardClient(transport=httpx.MockTransport(wdch)) as c:
        await c.post("https://sandvik.wd3.myworkdayjobs.com/wday/cxs/sandvik/X/jobs", json={})
        return c.stats
wa.paused_until, wa.rate = 0.0, 2.0
st7 = asyncio.run(go7())
assert st7["429_challenge"] == 1 and wa.paused_until == 0.0 and wa.rate == 2.0, (st7, wa.paused_until, wa.rate)
print("OK: a challenge does not pause the shared Workday pace")

# 8. v2.69.2 (Codex W6): the challenge exemption is Workday-only; a challenged
# Workable board still pauses Workable's own limiter as before.
def wkch(req):
    return httpx.Response(429, headers={"cf-mitigated": "challenge"})
async def go8():
    async with a.BoardClient(transport=httpx.MockTransport(wkch)) as c:
        await c.get("https://apply.workable.com/api/v1/widget/accounts/acme")
        return c.stats
wl = a._limiter_for("https://apply.workable.com/api/v1/widget/accounts/acme")
wl.paused_until = 0.0
st8 = asyncio.run(go8())
assert st8["429_challenge"] == 0 and wl.paused_until > 0, (st8, wl.paused_until)
wl.paused_until = 0.0
print("OK: challenge exemption applies to Workday only")
