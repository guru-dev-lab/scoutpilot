"""Offline Greenhouse status and cache accounting across four shards."""
import asyncio
import httpx
from unittest.mock import AsyncMock, patch
import ats_scraper as a


async def check():
    boards = [dict(slug=str(i), ats="greenhouse") for i in range(16)]
    calls = []
    def respond(req):
        n = int(req.url.path.split("/")[-2])
        calls.append(n)
        mode = n % 4
        if mode == 0:
            if req.headers.get("if-none-match") == "v1":
                return httpx.Response(304)
            return httpx.Response(200, json={"jobs": []}, headers={
                "etag":"v1","age":"38","cache-control":"public, max-age=60, s-maxage=90"})
        if mode == 1:
            return httpx.Response(404)
        if mode == 2:
            return httpx.Response(200, json={"jobs":[]})
        raise httpx.ReadTimeout("test")
    clients = []
    original = a.BoardClient.__init__
    def init(self, **kw):
        original(self, transport=httpx.MockTransport(respond), **kw)
        clients.append(self)
    with patch.object(a.BoardClient, "__init__", init), \
         patch.object(a, "get_enabled_sources", AsyncMock(return_value={"greenhouse"})), \
         patch.object(a, "load_companies_merged", AsyncMock(return_value=boards)):
        for cycle in [1,2]:
            for shard in range(4):
                await a.scrape_all_ats(1, ["Analyst"], cycle, ["greenhouse"], shard, 4)
    assert sorted(calls) == sorted(list(range(16))*2), calls
    assert clients[0].cache_seconds == {"age":38,"max-age":60,"s-maxage":90}
    assert clients[0].stats["parsed_boards"] == 4
    assert clients[4].stats["304"] == clients[4].unchanged == 4
    assert clients[5].stats["404"] == 4 and clients[5].unchanged == 0
    assert clients[6].stats["200"] == clients[6].unchanged == 4
    assert clients[7].stats["ReadTimeout"] == 4 and clients[7].unchanged == 0


asyncio.run(check())
