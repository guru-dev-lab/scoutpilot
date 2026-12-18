"""Platform breaker (v2.65.0).

Live 18 Dec: Rippling answered 403 to 261 of 261 boards on every sweep. A sweep
that every board refused rests the platform (6 h, doubling to 24 h); a resting
platform makes no requests; any answered board clears the breaker.

Run:  PYTHONPATH=$PWD .venv/bin/python tests/test_platform_rest.py
"""
import asyncio
import time
from unittest.mock import AsyncMock, patch

import httpx

import ats_scraper as a

a._HOST_LIMITS["boards-api.greenhouse.io"] = (500.0, 6)
a._HOST_LIMITERS.clear()
a._BOARD_STATE.clear()
a._PLATFORM_REST.clear()

BOARDS = [dict(slug=f"b{i}", ats="greenhouse", name=f"B{i}") for i in range(30)]
STATUS = {"code": 403}
CALLS = []


async def respond(req):
    CALLS.append(req.url.path)
    if STATUS["code"] == 200:
        return httpx.Response(200, json={"jobs": []})
    return httpx.Response(STATUS["code"], text="<html>Attention Required! | Cloudflare</html>")


original = a.BoardClient.__init__


def init(self, **kw):
    original(self, transport=httpx.MockTransport(respond), **kw)


async def sweep():
    a._BOARD_STATE.clear()
    with patch.object(a.BoardClient, "__init__", init), \
         patch.object(a, "get_enabled_sources", AsyncMock(return_value={"greenhouse"})), \
         patch.object(a, "load_companies_merged", AsyncMock(return_value=BOARDS)):
        await a.scrape_all_ats(1, ["Analyst"], 1, ["greenhouse"], 0, 1)


async def main():
    # 1. every board refused -> platform rests 6 h
    await sweep()
    assert len(CALLS) == 30, len(CALLS)
    rest = a._PLATFORM_REST.get("greenhouse")
    assert rest and rest["strikes"] == 1, rest
    assert 5.9 * 3600 < rest["until"] - time.monotonic() <= 6 * 3600

    # 2. while resting: no requests at all
    CALLS.clear()
    await sweep()
    assert CALLS == [], CALLS

    # 3. rest over, refused again -> 12 h
    a._PLATFORM_REST["greenhouse"]["until"] = 0
    await sweep()
    rest = a._PLATFORM_REST["greenhouse"]
    assert rest["strikes"] == 2 and rest["until"] - time.monotonic() > 11.9 * 3600, rest

    # 4. rest over, boards answer -> breaker cleared
    a._PLATFORM_REST["greenhouse"]["until"] = 0
    STATUS["code"] = 200
    CALLS.clear()
    await sweep()
    assert len(CALLS) == 30 and "greenhouse" not in a._PLATFORM_REST

    # 5. a few 403s among answers never trips it
    a._PLATFORM_REST.clear()
    a._BOARD_STATE.clear()
    a._platform_breaker("greenhouse", {"200": 5, "403": 25}, 30)
    assert "greenhouse" not in a._PLATFORM_REST
    # 6. too few refusals to judge (small roster) never trips it
    a._platform_breaker("greenhouse", {"403": 10}, 10)
    assert "greenhouse" not in a._PLATFORM_REST
    print("OK: platform breaker rests on all-403 sweeps (6 h -> 12 h), skips while resting, clears on answer")


asyncio.run(main())
