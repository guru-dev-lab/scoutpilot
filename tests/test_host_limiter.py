"""Per-host limiter + 429 retry for the ATS sweep (v2.60.0).

Live 17 Dec: boards-api.greenhouse.io answered 429 to 24-41% of boards when four
shards fired together. Now every BoardClient shares one limiter per host, a 429
pauses the host, and a 429'd board is read once more at the end of the pass.

Run:  PYTHONPATH=$PWD .venv/bin/python tests/test_host_limiter.py
"""
import asyncio
import time
from unittest.mock import AsyncMock, patch

import httpx

import ats_scraper as a

a._HOST_LIMITS["boards-api.greenhouse.io"] = (200.0, 3)   # fast for the test, cap 3 in flight
a._HOST_LIMITERS.clear()
a._BOARD_STATE.clear()


async def check():
    boards = [dict(slug=f"b{i}", ats="greenhouse", name=f"B{i}") for i in range(12)]
    calls, inflight, peak = [], [0], [0]
    first_429 = {"b5", "b7"}

    async def respond(req):
        slug = req.url.path.split("/")[-2]
        calls.append((slug, time.monotonic()))
        inflight[0] += 1
        peak[0] = max(peak[0], inflight[0])
        await asyncio.sleep(0.01)
        inflight[0] -= 1
        if slug in first_429:
            first_429.discard(slug)
            return httpx.Response(429, headers={"retry-after": "1"})
        return httpx.Response(200, json={"jobs": []})

    clients = []
    original = a.BoardClient.__init__

    def init(self, **kw):
        original(self, transport=httpx.MockTransport(respond), **kw)
        clients.append(self)

    t0 = time.monotonic()
    with patch.object(a.BoardClient, "__init__", init), \
         patch.object(a, "get_enabled_sources", AsyncMock(return_value={"greenhouse"})), \
         patch.object(a, "load_companies_merged", AsyncMock(return_value=boards)):
        # two shards at once share ONE host limiter
        await asyncio.gather(a.scrape_all_ats(1, ["Analyst"], 1, ["greenhouse"], 0, 2),
                             a.scrape_all_ats(1, ["Analyst"], 1, ["greenhouse"], 1, 2))
    elapsed = time.monotonic() - t0

    slugs = [s for s, _ in calls]
    assert peak[0] <= 3, f"in-flight cap shared across shards: peak {peak[0]}"
    assert sorted(set(slugs)) == sorted(b["slug"] for b in boards), "every board read"
    assert slugs.count("b5") == 2 and slugs.count("b7") == 2, "429'd boards retried once"
    assert len(slugs) == 14, slugs
    retried = sum(c.stats["retried_429"] for c in clients)
    still = sum(c.stats["still_429"] for c in clients)
    assert retried == 2 and still == 0, (retried, still)
    assert elapsed >= 0.9, f"a 429 pauses the host for Retry-After: {elapsed:.2f}s"
    assert a._retry_after_seconds(httpx.Response(429)) == a.RATE_LIMIT_PAUSE_DEFAULT
    assert a._retry_after_seconds(httpx.Response(429, headers={"retry-after": "9999"})) == a.RATE_LIMIT_PAUSE_MAX
    assert a._limiter_for("https://example.com/x") is None


async def rate():
    lim = a.HostLimiter(rate=20.0, max_inflight=10)
    t0 = time.monotonic()
    for _ in range(40):
        await lim.acquire()
        lim.release()
    took = time.monotonic() - t0
    # burst 20 free, then 20 more at 20/s ~= 1s
    assert 0.8 <= took <= 2.0, took


async def slowdown():
    lim = a.HostLimiter(rate=12.0, max_inflight=6, host="boards-api.greenhouse.io")
    lim.on_rate_limited(0.01)
    assert lim.rate == 12.0 and lim.slowdowns == 0, "no slowdown in the cold round after a deploy"
    a._PROCESS_START -= a.RATE_SLOWDOWN_GRACE
    lim.on_rate_limited(0.01)
    assert lim.rate == 9.0 and lim.slowdowns == 1, "a 429 slows to 75%"
    lim.on_rate_limited(0.01)
    assert lim.rate == 9.0 and lim.slowdowns == 1, "in-flight 429s within 30s count once"
    for _ in range(10):
        lim._last_slowdown -= a.RATE_SLOWDOWN_GAP
        lim.on_rate_limited(0.01)
    assert lim.rate == 3.0, "floor is a quarter of the base rate"
    await asyncio.sleep(0.02)
    await lim.acquire(); lim.release()
    assert lim.rate == 3.0, "no step up before a clean 10 minutes"
    lim._last_change -= a.RATE_STEP_SECONDS
    await lim.acquire(); lim.release()
    assert lim.rate == 4.0, "clean 10 minutes: +1 req/s"
    for _ in range(20):
        lim._last_change -= a.RATE_STEP_SECONDS
        await lim.acquire(); lim.release()
    assert lim.rate == 12.0, "never above base"


asyncio.run(check())
asyncio.run(rate())
asyncio.run(slowdown())
print("OK: shared per-host cap, 429 pause, retry once at end of pass, steady rate, auto slowdown + recovery")
