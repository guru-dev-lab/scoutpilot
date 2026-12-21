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
s.LI_FREE_PACE_MIN = s.LI_FREE_PACE_MAX = 0   # pacing tested on its own (test 16)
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


# 13-15 (patch 14 rebased onto title_ok): each starts from a clean cursor state
# and a frozen wall clock, so none depends on the passes above.
def fresh(**kw):
    for k in ("title_ok", "last_ok_wall", "last_try_wall", "gap", "clean"):
        s._LI_FREE.pop(k, None)
    s._LI_FREE.update(until=0.0, strikes=0, cycle=-1, **kw)


def window_at(t, handler, terms=TERMS):
    s._LI_FREE.pop("last_try_wall", None)     # frozen clock: pacing not under test
    with patch("time.time", return_value=t):
        out, calls, _ = run(handler, PROFILES, terms=terms)
    return calls[0].url.params["f_TPR"], calls, out


def asked_titles(calls):
    return [t.strip('"') for t in calls[0].url.params["keywords"].split(" OR ")]


groups = [f"Role {i}" for i in range(2 * s.LI_FREE_MAX_TITLES)]
epoch = time.time()

# 13. a group never searched reads back one hour, not to the last pass of the
#     other group; mixed new and old titles keep the OLDEST gap.
fresh()
w1, c1, _ = window_at(epoch, empty, groups)                # group A
w2, c2, _ = window_at(epoch + 600, empty, groups)          # group B, never searched
w3, c3, _ = window_at(epoch + 1200, empty, groups)         # group A again
assert not set(asked_titles(c1)) & set(asked_titles(c2)) and asked_titles(c3) == asked_titles(c1)
assert [w1, w2, w3] == ["r3600", "r3600", "r1500"], [w1, w2, w3]
fresh(title_ok={"data analyst": epoch - 7200})             # one old title, three new
assert window_at(epoch, empty)[0] == "r7500"
fresh(title_ok={"data analyst": epoch - 60})               # one fresh title, three new
assert window_at(epoch, empty)[0] == "r3600"
print("OK: an unseen group reads back an hour; mixed titles keep the oldest gap")

# 14. legacy last_ok_wall with no title_ok: EVERY group (not just the one
#     searched) is seeded once, so the second group keeps the old gap too.
fresh(last_ok_wall=epoch - 7200)
w1, c1, _ = window_at(epoch, empty, groups)
assert w1 == "r7500", w1
assert set(s._LI_FREE["title_ok"]) == {g.lower() for g in groups}, sorted(s._LI_FREE["title_ok"])
w2, c2, _ = window_at(epoch + 600, empty, groups)
assert not set(asked_titles(c1)) & set(asked_titles(c2))
assert w2 == "r8100", w2                                    # not r3600, not r900
fresh(last_ok_wall=epoch - 60)                              # recent legacy, rotating titles
assert window_at(epoch, empty, groups)[0] == "r3600"
print("OK: legacy cursor seeds every rotating group once, never below the first-pass hour")

# 15. a saturated pass does not advance any title (a new title keeps the
#     first-pass hour), so the next pass reads back over the same gap.
fresh(title_ok={"data analyst": epoch - 7200, "bi analyst": epoch - 7200})
w, _, out = window_at(epoch, page)
assert w == "r7500" and out.get("saturated") == 1, (w, out)
ok = s._LI_FREE["title_ok"]
assert ok["data analyst"] == ok["bi analyst"] == epoch - 7200, ok
assert ok["analytics analyst"] == ok["reporting analyst"] == epoch - 3300, ok
assert "last_ok_wall" not in s._LI_FREE
w, _, out = window_at(epoch + 600, page)
assert w == "r8100" and out.get("saturated") == 1, (w, out)
w, _, out = window_at(epoch + 1200, empty)                  # not saturated: now covered
assert w == "r8700" and not out.get("saturated"), (w, out)
assert set(s._LI_FREE["title_ok"].values()) == {epoch + 1200}, s._LI_FREE["title_ok"]
assert window_at(epoch + 1800, empty)[0] == "r900"
print("OK: a saturated pass holds every title's cursor until a pass is not saturated")

# 16. v2.67.2 learned pace: a refusal doubles the gap between passes; a pass
#     inside the gap makes no request; 3 clean passes shrink it by a quarter.
s.LI_FREE_PACE_MIN, s.LI_FREE_PACE_MAX = 600.0, 3600.0
s._LI_FREE.update(until=0.0, strikes=0, gap=600.0, clean=0, last_try_wall=0)
out, calls, _ = run(lambda req, n: httpx.Response(429), PROFILES)
assert s._LI_FREE["gap"] == 1200.0 and out["next_gap_min"] == 20, out
s._LI_FREE["until"] = 0.0                      # rest over, but the gap is not
out, calls, _ = run(lambda req, n: httpx.Response(200, text=""), PROFILES)
assert calls == [] and out.get("pacing_min") == 20, out
for i in range(3):
    s._LI_FREE["last_try_wall"] = 0
    out, calls, _ = run(lambda req, n: httpx.Response(200, text=""), PROFILES)
    assert len(calls) == 1, out
assert s._LI_FREE["gap"] == 900.0, s._LI_FREE["gap"]
s._LI_FREE.update(gap=3600.0, last_try_wall=0)
run(lambda req, n: httpx.Response(429), PROFILES)
assert s._LI_FREE["gap"] == 3600.0                   # capped at 60 min
s.LI_FREE_PACE_MIN = s.LI_FREE_PACE_MAX = 0
print("OK: learned pace slows on refusal, waits, and speeds up after 3 clean passes")

# 17. v2.68.0 (Codex 21 Dec): "12 minutes ago" on a card gives the minute;
#     "3 hours ago" is too coarse and keeps the date.
def timed_card(i, text):
    return card(i).replace('<time datetime="%s"></time>' % NOW,
                           '<time datetime="%s">\n   %s\n  </time>' % (NOW, text))
for k in ("gap", "last_try_wall", "clean"):
    s._LI_FREE.pop(k, None)
s._LI_FREE.update(until=0.0, strikes=0)
out, calls, ins = run(lambda req, n: httpx.Response(200, text=timed_card(701, "12 minutes ago")
                      + timed_card(702, "3 hours ago")), PROFILES)
got = {j["source_url"].rstrip("/").rsplit("/", 1)[-1]: j["posted_at"] for j in ins}
age = (datetime.now(timezone.utc) - datetime.fromisoformat(got["9701"])).total_seconds()
assert 11 * 60 <= age <= 13 * 60, (got, age)
assert got["9702"].endswith("T00:00:00+00:00"), got
assert out["minute_times"] == 1, out
print("OK: minute-level card text sets the posting minute; hour text does not")

# 18. v2.68.0: the window is capped at twice the learned gap (+5 min), never
#     below an hour; saturation is judged on the last page only.
s.LI_FREE_PACE_MIN, s.LI_FREE_PACE_MAX = 600.0, 3600.0
for k in ("title_ok",):
    s._LI_FREE.pop(k, None)
s._LI_FREE.update(until=0.0, strikes=0, gap=2700.0, clean=0, last_try_wall=0,
                  last_ok_wall=time.time() - 11 * 3600)
out, calls, _ = run(lambda req, n: httpx.Response(200, text=""), PROFILES)
assert calls[0].url.params["f_TPR"] == "r5700", calls[0].url.params["f_TPR"]
s._LI_FREE.update(until=0.0, strikes=0, gap=600.0, clean=0, last_try_wall=0,
                  last_ok_wall=time.time() - 11 * 3600, title_ok={})
out, calls, _ = run(lambda req, n: httpx.Response(200, text=""), PROFILES)
assert calls[0].url.params["f_TPR"] == "r3600", calls[0].url.params["f_TPR"]
# page 1 full of new, page 2 full of KNOWN jobs: not saturated
s._LI_FREE.update(until=0.0, strikes=0, gap=600.0, clean=0, last_try_wall=0, title_ok={})
known = {str(9000 + 800 + i) for i in range(10)}
out, calls, _ = run(lambda req, n: httpx.Response(200, text="".join(card(800 + (n - 1) * 0 + i + (0 if n == 2 else 100)) for i in range(10))),
                    PROFILES, insert_ok=lambda job: job["source_url"].rsplit("/", 1)[-1] not in known)
assert len(calls) == 2 and not out.get("saturated"), (len(calls), out)
s.LI_FREE_PACE_MIN = s.LI_FREE_PACE_MAX = 0
print("OK: window capped at 2x the learned gap; saturation judged on the last page")
