"""fetch_workday must SEARCH the board with the profile's titles and page each
query, not read the first 100 postings. Run:
DATABASE_PATH=/tmp/wd.db PYTHONPATH=$PWD .venv/bin/python tests/test_workday_search.py
"""
import asyncio
import time
from unittest.mock import patch
import ats_scraper as a

a.WORKDAY_GAP_SECONDS = 0

# A 2,000-posting board: 1,900 unrelated jobs first, then 100 data analyst jobs.
BOARD = ([{"title": f"Trade Sales Representative {i}", "externalPath": f"/job/x/{i}",
           "locationsText": "Vietnam - Can Tho", "postedOn": "Posted Today"} for i in range(1900)]
         + [{"title": f"Senior Data Analyst {i}", "externalPath": f"/job/d/{i}",
             "locationsText": "US - Remote", "postedOn": "Posted Today"} for i in range(100)])


class FakeResp:
    status_code = 200
    def __init__(self, d): self._d = d
    def json(self): return self._d


class FakeClient:
    def __init__(self): self.calls = []
    async def post(self, url, json):
        self.calls.append(json)
        q = (json.get("searchText") or "").lower()
        # Workday-style: relevance-ranked search — rows sharing a word first.
        rows = BOARD if not q else sorted(
            [r for r in BOARD if any(w in r["title"].lower() for w in q.split())],
            key=lambda r: -sum(w in r["title"].lower() for w in q.split()))
        o = json["offset"]
        return FakeResp({"total": len(rows), "jobPostings": rows[o:o + json["limit"]]})


inserted = []
async def fake_insert(job):
    inserted.append(job)
    return True
a.insert_job = fake_insert

client = FakeClient()
company = {"slug": "abbott", "name": "Abbott",
           "workday_url": "https://abbott.wd5.myworkdayjobs.com/wday/cxs/abbott/AbbottCareers"}
asyncio.run(a.fetch_workday(client, company, 1, ["Data Analyst", "BI Analyst"]))

titles = [j["title"] for j in inserted]
assert len(titles) == 100 and all("Data Analyst" in t for t in titles), (len(titles), titles[:3])
assert all(c["searchText"] for c in client.calls), "every call must carry a profile title"
assert len(client.calls) <= a.WORKDAY_QUERIES * a.WORKDAY_PAGES_PER_QUERY
assert inserted[0]["work_type"] == "remote"
print(f"OK: {len(titles)} analyst rows from a 2,000-row board in {len(client.calls)} calls")

assert all(j["posted_at"].endswith("T00:00:00") for j in inserted)
for label in ("Posted Yesterday", "Posted 2 days ago", "Posted 30+ Days Ago"):
    assert a._workday_posted_at(label).endswith("T00:00:00")
assert a._workday_posted_at("2026-12-17T11:42:00Z") == "2026-12-17T11:42:00Z"
assert a._workday_posted_at("") == ""


# v2.62.0: a 429 stops the tenant for this sweep and rests it; a resting tenant
# gets no request at all; a 200 later clears the strikes.
class Refusing(FakeClient):
    def __init__(self, codes):
        super().__init__(); self.codes = list(codes); self.stats = __import__("collections").Counter()
    async def post(self, url, json):
        self.calls.append(json)
        code = self.codes.pop(0) if self.codes else 200
        r = FakeResp({"total": 0, "jobPostings": []}); r.status_code = code; r.headers = {}
        return r

host = "abbott.wd5.myworkdayjobs.com"
a._WD_COOLDOWN.clear()
# v2.69.0: a FIRST refusal stops this visit only (no rest); the 2nd in a row
# rests 90 min, then doubles to the 6 h cap.
c1 = Refusing([429])
assert asyncio.run(a.fetch_workday(c1, company, 1, ["Data Analyst", "BI Analyst"])) == []
assert len(c1.calls) == 1, f"a 429 stops the other searches: {len(c1.calls)} calls"
assert c1.stats["wd_skipped_once"] == 1 and c1.stats["wd_rested"] == 0
st = a._WD_COOLDOWN[host]
assert st["strikes"] == 1 and not a._wd_resting(host), st
c2 = Refusing([429])
asyncio.run(a.fetch_workday(c2, company, 1, ["Data Analyst"]))
assert c2.stats["wd_rested"] == 1
assert a._WD_COOLDOWN[host]["until"] - time.monotonic() > a.WORKDAY_COOLDOWN_FIRST - 5, "2nd refusal rests 90 min"
c2b = Refusing([])
asyncio.run(a.fetch_workday(c2b, company, 1, ["Data Analyst"]))
assert c2b.calls == [] and c2b.stats["wd_resting"] == 1, "resting tenant gets no request"
a._WD_COOLDOWN[host]["until"] = 0
asyncio.run(a.fetch_workday(Refusing([429]), company, 1, ["Data Analyst"]))
assert a._WD_COOLDOWN[host]["until"] - time.monotonic() > 2 * a.WORKDAY_COOLDOWN_FIRST - 5, "rest doubles"
for _ in range(6):
    a._WD_COOLDOWN[host]["until"] = 0
    asyncio.run(a.fetch_workday(Refusing([429]), company, 1, ["Data Analyst"]))
assert a._WD_COOLDOWN[host]["until"] - time.monotonic() <= a.WORKDAY_COOLDOWN_MAX + 1, "rest capped"
# v2.69.3 (Codex W7-1): ladder 90 min, 90 min, 3 h, 6 h, 12 h, then 24 h cap.
assert a.WORKDAY_COOLDOWN_MAX == 24 * 3600
_ladder = []
for s in range(1, 9):
    a._WD_COOLDOWN["ladder.example"] = {"until": 0.0, "strikes": s - 1}
    _ladder.append(round(a._wd_refused("ladder.example", challenge=True) / 3600, 2))
assert _ladder == [1.5, 1.5, 3.0, 6.0, 12.0, 24.0, 24.0, 24.0], _ladder
# A server-asked wait still wins over the ladder (up to 7 days).
a._WD_COOLDOWN["ladder.example"] = {"until": 0.0, "strikes": 0}
assert a._wd_refused("ladder.example", retry_after=3 * 86400, challenge=True) == 3 * 86400
a._WD_COOLDOWN.pop("ladder.example", None)
# a good first page followed by a refusal does NOT clear the strikes (Codex)
a._WD_COOLDOWN[host]["until"] = 0
k = a._WD_COOLDOWN[host]["strikes"]
asyncio.run(a.fetch_workday(Refusing([200, 429]), company, 1, ["Data Analyst", "BI Analyst"]))
assert a._WD_COOLDOWN[host]["strikes"] == k + 1, "half-good visit keeps the strikes"
a._WD_COOLDOWN[host]["until"] = 0
asyncio.run(a.fetch_workday(Refusing([]), company, 1, ["Data Analyst"]))
assert host not in a._WD_COOLDOWN, "a clean visit clears the strikes"


# v2.69.0: a Cloudflare challenge or a server-asked wait is honoured at once.
class Hdr(FakeClient):
    def __init__(self, headers):
        super().__init__(); self.h = headers; self.stats = __import__("collections").Counter()
    async def post(self, url, json):
        self.calls.append(json)
        r = FakeResp({}); r.status_code = 429; r.headers = self.h
        return r
a._WD_COOLDOWN.clear()
ch = Hdr({"cf-mitigated": "challenge", "content-type": "text/html"})
asyncio.run(a.fetch_workday(ch, company, 1, ["Data Analyst"]))
assert a._wd_resting(host) and ch.stats["wd_challenge"] == 1, "challenge rests on the 1st refusal"
a._WD_COOLDOWN.clear()
asyncio.run(a.fetch_workday(Hdr({"retry-after": "36000"}), company, 1, ["Data Analyst"]))
assert a._WD_COOLDOWN[host]["until"] - time.monotonic() > 35000, "a 10 h server wait is kept in full"
from email.utils import format_datetime
from datetime import datetime, timezone, timedelta
a._WD_COOLDOWN.clear()
when = format_datetime(datetime.now(timezone.utc) + timedelta(hours=3), usegmt=True)
asyncio.run(a.fetch_workday(Hdr({"retry-after": when}), company, 1, ["Data Analyst"]))
assert a._WD_COOLDOWN[host]["until"] - time.monotonic() > 3 * 3600 - 60, "Retry-After as a date"
a._WD_COOLDOWN.clear()


# v2.69.0: each profile's own title is searched (page 1) before any other title.
a.set_primary_terms(["BI Analyst", "Data Analyst"])
cp = FakeClient()
asyncio.run(a.fetch_workday(cp, company, 1, ["BI Analyst", "Business Intelligence Analyst",
                                              "BI Developer", "Analytics Analyst", "Data Analyst"]))
first_two = [(c["searchText"], c["offset"]) for c in cp.calls[:2]]
assert first_two == [("BI Analyst", 0), ("Data Analyst", 0)], first_two
assert len({c["searchText"] for c in cp.calls}) <= a.WORKDAY_QUERIES
# outside the expand window only the primaries' first pages are sent
a._WD_SWEEP["expand_until"] = 0.0
cq = FakeClient()
asyncio.run(a.fetch_workday(cq, company, 1, ["BI Analyst", "Analytics Analyst", "Data Analyst"]))
assert [(c["searchText"], c["offset"]) for c in cq.calls] == [("BI Analyst", 0), ("Data Analyst", 0)], cq.calls
a._WD_SWEEP["expand_until"] = float("inf")
a.set_primary_terms([])
print("OK: primaries first; late in a sweep only their first pages")

# spacing: requests to one tenant are WORKDAY_GAP_SECONDS apart
a.WORKDAY_GAP_SECONDS = 0.05
t0 = time.monotonic()
cs = FakeClient()
asyncio.run(a.fetch_workday(cs, company, 1, ["Data Analyst", "BI Analyst"]))
assert time.monotonic() - t0 >= 0.05 * (len(cs.calls) - 1) * 0.9, "requests spaced"
a.WORKDAY_GAP_SECONDS = 0

# rotation by the clock: four consecutive 15-min slots cover all four buckets,
# whatever the cycle count (it restarts at 0 on every deploy).
cos = [{"ats": "workday", "slug": f"t{i}"} for i in range(8)]
seen = set()
for k in range(4):
    with patch.object(a.time, "time", return_value=1_800_000_000 + k * a.ROTATION_SLOT_SECONDS):
        seen.update(c["slug"] for c in a.get_rotation_slice(cos, 0, "workday"))
assert len(seen) == 8, seen
assert len(a.get_rotation_slice(cos, 0, "greenhouse")) == 0
print("OK: Workday 429 stops + rests the tenant (90 min doubling to 6 h), 200 clears, spaced requests, clock rotation")

# v2.69.2 (Codex W6): a good page then a 503 does NOT clear the strikes, and a
# challenge with a non-429 status is still a refusal.
a._WD_COOLDOWN.clear()
a._WD_COOLDOWN[host] = {"until": 0.0, "strikes": 1}
asyncio.run(a.fetch_workday(Refusing([200, 503]), company, 1, ["Data Analyst", "BI Analyst"]))
assert a._WD_COOLDOWN.get(host, {}).get("strikes") == 1, a._WD_COOLDOWN.get(host)
class Ch403(FakeClient):
    def __init__(self):
        super().__init__(); self.stats = __import__("collections").Counter()
    async def post(self, url, json):
        self.calls.append(json)
        r = FakeResp({}); r.status_code = 403; r.headers = {"cf-mitigated": "challenge"}
        return r
c403 = Ch403()
asyncio.run(a.fetch_workday(c403, company, 1, ["Data Analyst"]))
assert c403.stats["wd_challenge"] == 1 and a._wd_resting(host), c403.stats
a._WD_COOLDOWN.clear()
print("OK: strikes clear only on a fully clean visit; a 403 challenge is a refusal")
