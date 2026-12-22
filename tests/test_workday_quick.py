"""v2.70.0 (Codex W7-2): half-hour pilot for answering Workday tenants. Run:
DATABASE_PATH=/tmp/wdq.db PYTHONPATH=$PWD .venv/bin/python tests/test_workday_quick.py
"""
import asyncio
import collections
import time
import ats_scraper as a

a.WORKDAY_GAP_SECONDS = 0


class FakeResp:
    def __init__(self, d, code=200, headers=None):
        self._d, self.status_code, self.headers = d, code, headers or {}
    def json(self): return self._d


FULL = [{"title": f"Senior Data Analyst {i}", "externalPath": f"/job/d/{i}",
         "locationsText": "US - Remote", "postedOn": "Posted Today"} for i in range(20)]


class Client:
    def __init__(self, codes=()):
        self.calls, self.codes = [], list(codes)
        self.stats = collections.Counter()
    async def post(self, url, json):
        self.calls.append((json["searchText"], json["offset"]))
        code = self.codes.pop(0) if self.codes else 200
        hdr = {"cf-mitigated": "challenge"} if code == 403 else {}
        return FakeResp({"total": 200, "jobPostings": FULL if code == 200 else []}, code, hdr)


async def fake_insert(job):
    return True
a.insert_job = fake_insert
a.set_primary_terms(["Data Analyst", "BI Analyst"])

# 1. A clean visit marks the tenant answering; a refusal removes it.
a._WD_GOOD.clear(); a._WD_COOLDOWN.clear()
co = {"slug": "acme", "name": "Acme", "tenant": "acme", "wd": "wd1", "site": "Ext"}
h = a._wd_host_of(co)
assert h == "acme.wd1.myworkdayjobs.com", h
assert not a._wd_hot(h)
asyncio.run(a.fetch_workday(Client(), co, 1, ["Data Analyst", "BI Analyst", "Reporting Analyst"]))
assert a._wd_hot(h), "clean visit => answering"
asyncio.run(a.fetch_workday(Client([403]), co, 1, ["Data Analyst"]))
assert not a._wd_hot(h) and h not in a._WD_GOOD, "refusal => not answering"

# 2. A quick visit sends page 0 of the primaries only, even on a full matching page.
a._WD_COOLDOWN.clear(); a._WD_GOOD.clear()
c = Client()
asyncio.run(a.fetch_workday(c, dict(co, _wd_quick=True), 1, ["Data Analyst", "BI Analyst", "Reporting Analyst"]))
assert c.calls == [("Data Analyst", 0), ("BI Analyst", 0)], c.calls
assert c.stats["wd_quick"] == 1 and c.stats["wd_new_quick"] > 0, c.stats
# ...while an hourly visit still goes deeper.
c = Client()
asyncio.run(a.fetch_workday(c, co, 1, ["Data Analyst", "BI Analyst", "Reporting Analyst"]))
assert len(c.calls) > 2 and ("Data Analyst", 20) in c.calls, c.calls
# A refused quick visit is counted and rests the tenant like any refusal.
a._WD_COOLDOWN.clear()
c = Client([403])
asyncio.run(a.fetch_workday(c, dict(co, _wd_quick=True), 1, ["Data Analyst"]))
assert c.stats["wd_quick_refused"] == 1 and a._wd_resting(h), c.stats

# 3. Rotation: the answering pilot-half of the bucket 30 min away is added as quick.
a._WD_COOLDOWN.clear(); a._WD_GOOD.clear(); a._LAST_SLOT.clear()
roster = [{"slug": f"t{i}", "ats": "workday", "tenant": f"t{i}", "wd": "wd1", "site": "S"} for i in range(400)]
for c_ in roster:
    a._WD_GOOD[a._wd_host_of(c_)] = {"until": time.monotonic() + 3600}
b = a._PLATFORM_BUCKETS["workday"]
sl = a.get_rotation_slice(roster, 0, "workday")
slot = a._LAST_SLOT["workday"]
due = [c_ for c_ in sl if not c_.get("_wd_quick")]
quick = [c_ for c_ in sl if c_.get("_wd_quick")]
idx = {id(c_): i for i, c_ in enumerate(roster)}
assert all(idx[id(c_)] % b == slot % b for c_ in due), "hourly bucket unchanged"
assert len(due) == 100
half = (slot % b + b // 2) % b
exp = {c_["slug"] for i, c_ in enumerate(roster) if i % b == half and a._wd_pilot(a._wd_host_of(c_))}
assert {c_["slug"] for c_ in quick} == exp and 20 < len(exp) < 80, (len(exp), len(quick))
assert not any("_wd_quick" in c_ for c_ in roster), "roster entries are not modified"
assert all(a._wd_pilot(a._wd_host_of(c_)) for c_ in quick), "control half gets no quick visit"
a._WD_GOOD.clear(); a._LAST_SLOT.clear()
assert not any(c_.get("_wd_quick") for c_ in a.get_rotation_slice(roster, 0, "workday")), "not answering => none"
gh = [{"slug": "x", "ats": "greenhouse"}]
assert a.get_rotation_slice(gh, 0, "greenhouse") == gh, "other platforms untouched"

# 4. Gate: >10% of quick visits refused over 4 sweeps stops the pilot.
a._WD_QUICK.update(on=True, hist=[])
for _ in range(3):
    a._wd_quick_gate(40, 10)
assert a._WD_QUICK["on"], "needs 4 sweeps"
a._wd_quick_gate(40, 10)
assert not a._WD_QUICK["on"]
for c_ in roster:
    a._WD_GOOD[a._wd_host_of(c_)] = {"until": time.monotonic() + 3600}
a._LAST_SLOT.clear()
assert not any(c_.get("_wd_quick") for c_ in a.get_rotation_slice(roster, 0, "workday")), "stopped pilot adds none"
a._WD_QUICK.update(on=True, hist=[])
for _ in range(4):
    a._wd_quick_gate(40, 3)
assert a._WD_QUICK["on"], "7.5% stays on"
a._wd_quick_gate(0, 0)
assert len(a._WD_QUICK["hist"]) == 4, "a sweep with no quick visit is not counted"
print("OK: half-hour pilot")
