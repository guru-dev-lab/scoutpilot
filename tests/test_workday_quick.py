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
# v2.70.1: a refusal rests the tenant (no quick visit) but keeps it in the
# cohort, so the visits the pilot may cost it are still counted.
assert not a._wd_hot(h) and a._wd_cohort(h), "refusal => resting, still in cohort"
# A clean QUICK visit does not put a tenant in the cohort (Codex W8).
a._WD_GOOD.clear(); a._WD_COOLDOWN.clear()
asyncio.run(a.fetch_workday(Client(), dict(co, _wd_quick=True), 1, ["Data Analyst"]))
assert not a._wd_cohort(h), "quick visit cannot refresh the cohort"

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

# 4. Gate: >10% of quick visits refused or failed over 4 sweeps stops the pilot.
def g(**kw):
    a._wd_quick_gate(collections.Counter(kw))
def reset():
    a._WD_QUICK.update(on=True, hist=[], arms=[])
reset()
for _ in range(3):
    g(wd_quick=40, wd_quick_refused=5, wd_quick_bad=5)
assert a._WD_QUICK["on"], "needs 4 sweeps"
g(wd_quick=40, wd_quick_refused=5, wd_quick_bad=5)
assert not a._WD_QUICK["on"], "failures count with refusals"
saved = a._rest_store.load("workday_pilot").get("stopped")
assert saved and saved["until"] - time.monotonic() > 6 * 86400, "stop kept across restarts"
for c_ in roster:
    a._WD_GOOD[a._wd_host_of(c_)] = {"until": time.monotonic() + 3600}
a._LAST_SLOT.clear()
assert not any(c_.get("_wd_quick") for c_ in a.get_rotation_slice(roster, 0, "workday")), "stopped pilot adds none"
reset()
for _ in range(4):
    g(wd_quick=40, wd_quick_refused=3)
assert a._WD_QUICK["on"], "7.5% stays on"
g(wd_quick=10, wd_quick_refused=1)
assert a._WD_QUICK["on"], "exactly 10% stays on"
g()
assert len(a._WD_QUICK["hist"]) == 4, "a sweep with no quick visit is not counted; window keeps 4"
# Rolling window: old bad sweeps fall out.
reset()
g(wd_quick=10, wd_quick_refused=10)
for _ in range(4):
    g(wd_quick=40, wd_quick_refused=0)
assert a._WD_QUICK["on"] and sum(x for _, x in a._WD_QUICK["hist"]) == 0

# 5. Hourly gate: pilot half losing hourly visits clearly more than control stops it.
reset()
for _ in range(4):
    g(wd_sched_pilot=40, wd_lost_pilot=6, wd_sched_control=40, wd_lost_control=4)
assert a._WD_QUICK["on"], "15% vs 10% (5 points) stays on"
reset()
for _ in range(4):
    g(wd_sched_pilot=20, wd_lost_pilot=10, wd_sched_control=20, wd_lost_control=0)
assert a._WD_QUICK["on"], "under 100 scheduled visits per half: no decision"
reset()
for _ in range(4):
    g(wd_sched_pilot=40, wd_lost_pilot=8, wd_sched_control=40, wd_lost_control=2)
assert not a._WD_QUICK["on"], "20% vs 5% stops the pilot"

# 6. Arms: a cohort tenant's hourly visit counts as scheduled; refused or
# resting counts as lost; quick visits never enter the arms.
reset(); a._WD_GOOD.clear(); a._WD_COOLDOWN.clear()
a._WD_GOOD[h] = {"until": time.monotonic() + 3600}
arm = "pilot" if a._wd_pilot(h) else "control"
c = Client([403])
asyncio.run(a.fetch_workday(c, co, 1, ["Data Analyst"]))
assert c.stats[f"wd_sched_{arm}"] == 1 and c.stats[f"wd_lost_{arm}"] == 1, c.stats
c = Client()
asyncio.run(a.fetch_workday(c, co, 1, ["Data Analyst"]))
assert c.stats[f"wd_sched_{arm}"] == 1 and c.stats[f"wd_lost_{arm}"] == 1 and c.stats["wd_resting"] == 1, c.stats
c = Client()
asyncio.run(a.fetch_workday(c, dict(co, _wd_quick=True), 1, ["Data Analyst"]))
assert not any(k.startswith(("wd_sched", "wd_lost")) for k in c.stats), c.stats
a._WD_COOLDOWN.clear()
# A quick visit answering 503 counts as a failed quick visit.
c = Client([503])
asyncio.run(a.fetch_workday(c, dict(co, _wd_quick=True), 1, ["Data Analyst"]))
assert c.stats["wd_quick_bad"] == 1 and c.stats["wd_quick_refused"] == 0, c.stats
a._WD_COOLDOWN.clear()

# 7. Dedup: a job found by a quick visit is not counted again by the hourly one.
seen_urls = set()
async def dedup_insert(job):
    if job["source_url"] in seen_urls:
        return False
    seen_urls.add(job["source_url"])
    return True
a.insert_job = dedup_insert
c = Client()
asyncio.run(a.fetch_workday(c, dict(co, _wd_quick=True), 1, ["Data Analyst"]))
q_new = c.stats["wd_new_quick"]
c = Client()
asyncio.run(a.fetch_workday(c, co, 1, ["Data Analyst"]))
assert q_new == 20 and c.stats[f"wd_new_{arm}"] == 0, (q_new, c.stats)
a.insert_job = fake_insert

# 8. Real BoardClient (Codex W8): a quick visit must not store the page-0 print,
# or the next hourly visit gets the empty "unchanged" answer and skips the
# deeper pages it would read because page 0 changed since the last hourly visit.
import httpx
a._BOARD_STATE.clear(); a._WD_COOLDOWN.clear()
board = {"rows": [dict(r) for r in FULL]}
offsets = []
def handler(req):
    body = __import__("json").loads(req.content)
    offsets.append(body["offset"])
    rows = board["rows"] if body["offset"] == 0 else [dict(r, externalPath=r["externalPath"] + f"/p{body['offset']}") for r in FULL]
    return httpx.Response(200, json={"total": 200, "jobPostings": rows})
async def visit(quick):
    async with a.BoardClient(transport=httpx.MockTransport(handler)) as cl:
        await a.fetch_workday(cl, dict(co, _wd_quick=True) if quick else co, 1, ["Data Analyst"])
a.set_primary_terms(["Data Analyst"])
asyncio.run(visit(False))                       # hourly #1: stores page-0 print
board["rows"][0] = dict(board["rows"][0], externalPath="/job/new/1")   # page 0 changes
offsets.clear(); asyncio.run(visit(True))       # quick: sees the change
assert offsets == [0], offsets
offsets.clear(); asyncio.run(visit(False))      # hourly #2: page 0 differs from hourly #1
assert 20 in offsets, f"hourly visit after a quick one still pages deeper: {offsets}"
a.set_primary_terms(["Data Analyst", "BI Analyst"])
print("OK: half-hour pilot")
