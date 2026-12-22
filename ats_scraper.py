"""
ATS scraper — direct fetches from company Applicant Tracking Systems.

Supports Greenhouse, Lever, and Ashby public job board APIs. These endpoints
return jobs directly from the company (no aggregator middleman), with real
direct-apply URLs. No API keys required.

Company lists live in sources/ats_companies.json and are hot-reloaded each
cycle. Companies are sliced into rotation buckets so we only hit a subset
per 5-min cycle, spreading load across ~30 minutes.

Ships fully isolated from the rest of scraper.py — failures here cannot
break existing sources.
"""
from __future__ import annotations

import asyncio
from collections import Counter
import json
import logging
import os
import re
import time
from pathlib import Path
from typing import Optional

import httpx

from config import settings
from database import insert_job, get_enabled_sources
from scraper import _is_direct_url, _is_blocked_company, _normalize_posted_at
from ats_more import FETCHERS as _MORE_FETCHERS, URLS as _MORE_URLS

logger = logging.getLogger("scoutpilot.ats")

# ─────────────────────────────────────────────────────────────────────────────
# Configuration
# ─────────────────────────────────────────────────────────────────────────────

COMPANIES_FILE = Path(__file__).parent / "sources" / "ats_companies.json"

# Rotation buckets PER PLATFORM. Each platform has its own worker now, so the
# well-behaved public APIs sweep ALL their companies every run (buckets=1 = no
# rotation). Only Workday rotates, because its WAF rate-limits aggressively and
# we share the IP with discovery — so we spread its companies over a few runs.
ROTATION_BUCKETS = 1  # default for any platform not listed below
ROTATION_SLOT_SECONDS = 900  # = the Workday worker's start-to-start interval
_PLATFORM_BUCKETS = {
    "greenhouse": 1,       # public API, no rotation — scrape all every run
    "ashby": 1,
    "lever": 1,
    "smartrecruiters": 1,
    "workday": 4,          # WAF-sensitive — cover the roster over 4 runs
}

# Max concurrent HTTP fetches per ATS platform
PLATFORM_CONCURRENCY = 8   # was 32: 32 in-flight boards x 22 shards held ~5 GB (3 Oct 2026 cost audit)

# ─────────────────────────────────────────────────────────────────────────────
# Unchanged boards are not read twice (3 Oct 2026 cost audit)
# ─────────────────────────────────────────────────────────────────────────────
# Measured: every sweep re-downloaded every board every 1-3 minutes with full
# descriptions and inserted 0 rows; TLS + gunzip + JSON parse of unchanged
# boards was 58% of CPU, and the per-item pre-check kept the write lock busy
# 95% of the time. Greenhouse, Ashby, Lever and SmartRecruiters all honour
# If-None-Match (verified: 304, 0 bytes). BoardClient remembers each board's
# ETag + a print of its bytes; an unchanged board comes back as an EMPTY
# payload of the same shape ({} / [] / ''), so the fetcher's item loop runs on
# nothing. A print older than BOARD_PRINT_TTL is ignored, so every board is
# read in full a few times a day and nothing can stay invisible.
import hashlib as _hashlib

BOARD_PRINT_TTL = 24 * 3600   # 4 Oct: the 6 h full re-reads were the only CPU left (0.7 vCPU bursts); 304s catch changes between
_BOARD_STATE: dict[str, dict] = {}   # key → {"etag", "print", "shape", "ts"}
_BOARD_STATE_MAX = 200_000


def _board_key(method: str, url: str, body: bytes | None) -> str:
    k = f"{method} {url}"
    if body:
        k += " " + _hashlib.sha1(body).hexdigest()[:16]
    return k


def _shape_of(content: bytes) -> str:
    head = content.lstrip()[:1]
    return "{" if head == b"{" else "[" if head == b"[" else ""


class HostLimiter:
    """One per API host, shared by every BoardClient in the process (v2.60.0).

    Measured 17 Dec on Railway: four Greenhouse shards started together with 8
    requests in flight each, ~2,600 requests in ~10s, and boards-api answered
    HTTP 429 to 24-41% of boards. A 429'd board was not read that round, so a
    new job waited for a later round: the 38-minute median. A steady rate plus
    a shared in-flight cap reads every board; a 429 pauses the whole host."""

    def __init__(self, rate: float, max_inflight: int, host: str = "", burst: float | None = None):
        self.host = host
        self.base_rate = rate
        self.rate = rate
        self.burst_cap = burst
        self.burst = self._burst_for(rate)
        self._last_change = -1e9
        self._last_slowdown = -1e9
        self.slowdowns = 0
        self.tokens = self.burst
        self.last = time.monotonic()
        self.max_inflight = max_inflight
        self._sem: asyncio.Semaphore | None = None
        self._lock: asyncio.Lock | None = None
        self._loop = None
        self.paused_until = 0.0

    def _burst_for(self, rate: float) -> float:
        b = max(1.0, rate)
        return b if self.burst_cap is None else min(b, max(1.0, self.burst_cap))

    def _prims(self):
        # Created inside the running loop (tests run several loops in turn).
        loop = asyncio.get_running_loop()
        if self._sem is None or self._loop is not loop:
            self._sem, self._lock, self._loop = asyncio.Semaphore(self.max_inflight), asyncio.Lock(), loop
        return self._sem, self._lock

    async def acquire(self):
        sem, lock = self._prims()
        await sem.acquire()
        try:
            while True:
                async with lock:
                    now = time.monotonic()
                    if now < self.paused_until:
                        wait = self.paused_until - now
                    else:
                        if self.rate < self.base_rate and now - self._last_change >= RATE_STEP_SECONDS:
                            self._last_change = now
                            self.rate = min(self.base_rate, self.rate + RATE_STEP_UP)
                            self.burst = self._burst_for(self.rate)
                            logger.info(f"[HostLimiter] {self.host} clean {RATE_STEP_SECONDS / 60:.0f} min: "
                                        f"up to {self.rate:g} req/s")
                        self.tokens = min(self.burst, self.tokens + (now - self.last) * self.rate)
                        self.last = now
                        if self.tokens >= 1:
                            self.tokens -= 1
                            return
                        wait = (1 - self.tokens) / self.rate
                await asyncio.sleep(wait)
        except BaseException:
            sem.release()
            raise

    def release(self):
        if self._sem is not None:
            self._sem.release()

    def pause(self, seconds: float):
        self.paused_until = max(self.paused_until, time.monotonic() + seconds)

    def on_rate_limited(self, seconds: float):
        """A 429: pause the host and slow our own rate (v2.61.1). Live 17 Dec:
        Greenhouse took 8/s cleanly and refused 11 boards in a burst at 12/s, so
        the limit sits in between. Down to 75% on a refusal (one step per 30s,
        so a burst of in-flight 429s counts once; floor a quarter of base), then
        +1 req/s after every clean 10 minutes: the rate settles just under the
        host's limit instead of swinging between too slow and too fast."""
        self.pause(seconds)
        now = time.monotonic()
        if now - _PROCESS_START < RATE_SLOWDOWN_GRACE:
            return
        if now - self._last_slowdown < RATE_SLOWDOWN_GAP:
            return
        self._last_slowdown = now
        self.slowdowns += 1
        self._last_change = now
        self.rate = round(max(self.base_rate / 4, self.rate * RATE_STEP_DOWN), 2)
        self.burst = self._burst_for(self.rate)
        self.tokens = min(self.tokens, self.burst)
        logger.warning(f"[HostLimiter] {self.host} 429: down to {self.rate:g} req/s")


# requests/second and in-flight cap per host, shared across shards and lanes.
_HOST_LIMITS = {
    # Greenhouse measured live 17 Dec: 8/s = 0 refusals for an hour; 12/s and
    # 9/s both drew 429 bursts within minutes (limit looks like ~500/min). Cap
    # at the proven 8/s: a warm round is ~330s, so rounds start every ~6 min.
    "boards-api.greenhouse.io": (8.0, 6),
    "api.lever.co": (6.0, 6),
    "api.ashbyhq.com": (10.0, 6),
    # v2.68.0 (Codex review 21 Dec). Neither had any rate limit, only a
    # concurrency cap, and a refusal comes back in milliseconds, so once
    # throttled the sweep raced through the rest of the list: 21 Dec Workable
    # refused 73 boards (p..z) in under 2 s, Recruitee 71 in 20 s. A steady
    # rate, self-tuning down on a 429 like Greenhouse. Starting points, to be
    # measured: Workable 1 per 2 s, Recruitee 1 per s.
    "apply.workable.com": (0.5, 1),
    "recruitee.com": (1.0, 2),
    # v2.69.0 (agreed with Codex 21 Dec). Workday had NO shared pace: every
    # tenant is its own host, so 16 tenants in parallel sent ~16 req/s from one
    # IP. Measured 21 Dec 15:09 UTC: 438 requests in 28 s; after ~2.7 s the
    # refusals hit 10-20 unrelated tenants within half a second, and Lowes,
    # refused there, answered a single request 12 min later. Public reports date
    # a Workday-wide 429 change to 16-17 Nov. One shared rate for every tenant:
    # 2 starts/s, 2 in flight, burst 1; a 429 pauses all of Workday.
    "myworkdayjobs.com": (2.0, 2, 1.0),
}
# Hosts that share one limiter: every Recruitee board (and every Workday
# tenant) has its own subdomain, but the throttle sits in front of them all.
_HOST_LIMIT_SUFFIX = {".recruitee.com": "recruitee.com",
                      ".myworkdayjobs.com": "myworkdayjobs.com"}
WORKDAY_LIMIT_HOST = "myworkdayjobs.com"
# v2.69.0 trial: the paced sweep is the ONLY Workday traffic. Workday-Discovery,
# Workday-Seed (main.py) and Harvest's Workday verification (ats_discovery)
# stay off while this is True: they bypass the shared limiter and tenant rests.
WORKDAY_TRIAL_QUIET = True
RATE_STEP_DOWN = 0.75
RATE_STEP_UP = 1.0
RATE_STEP_SECONDS = 600.0
RATE_SLOWDOWN_GAP = 30.0
# The first round after a deploy is cold (no ETags, every board a full 200), and
# v2.60.0 saw a few 429s there even at 8/s: pause + retry, but no rate step-down.
RATE_SLOWDOWN_GRACE = 600.0
_PROCESS_START = time.monotonic()
_HOST_LIMITERS: dict = {}
RATE_LIMIT_PAUSE_DEFAULT = 15.0
RATE_LIMIT_PAUSE_MAX = 120.0

# The company a fetch is for, so a 429'd board can be retried at the end of the pass.
import contextvars as _contextvars
_CURRENT_COMPANY: _contextvars.ContextVar = _contextvars.ContextVar("ats_company", default=None)
# v2.70.1 (Codex W8): a Workday quick visit neither reads nor writes the board
# print. Otherwise the hourly visit 30 min later compared page 0 against the
# quick visit's copy, got the empty "unchanged" answer and skipped the deeper
# pages it would have read when page 0 changed since the last hourly visit.
_NO_BOARD_CACHE: _contextvars.ContextVar = _contextvars.ContextVar("ats_no_board_cache", default=False)


def _limiter_for(url):
    host = httpx.URL(str(url)).host
    for suffix, key in _HOST_LIMIT_SUFFIX.items():
        if host.endswith(suffix):
            host = key
            break
    spec = _HOST_LIMITS.get(host)
    if spec is None:
        return None
    lim = _HOST_LIMITERS.get(host)
    if lim is None:
        lim = _HOST_LIMITERS[host] = HostLimiter(spec[0], spec[1], host=host,
                                                 burst=(spec[2] if len(spec) > 2 else None))
    return lim


def _retry_after_seconds(resp: httpx.Response) -> float:
    raw = (resp.headers.get("retry-after") or "").strip()
    try:
        secs = float(raw)
    except ValueError:
        secs = RATE_LIMIT_PAUSE_DEFAULT
    return max(1.0, min(secs, RATE_LIMIT_PAUSE_MAX))


class BoardClient(httpx.AsyncClient):
    """httpx client that answers an unchanged board with an empty payload."""

    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self.unchanged = 0
        self.stats = Counter()
        self.cache_seconds = {}
        self.rate_limited: list[dict] = []

    def _observe_response(self, resp: httpx.Response):
        self.stats[str(resp.status_code)] += 1
        self.stats["bytes"] += resp.num_bytes_downloaded
        if resp.status_code == 429:
            ra = (resp.headers.get("retry-after") or "").strip()
            self.stats["429_retry_after" if ra else "429_no_retry_after"] += 1
            if ra.isdigit():
                self.cache_seconds["retry-after"] = max(int(ra), self.cache_seconds.get("retry-after", 0))
        if resp.status_code not in (200, 304):
            return
        # Capture aggregate cache evidence only, never URLs or response bodies.
        cc = resp.headers.get("cache-control", "")
        for name, raw in (("age", resp.headers.get("age", "")), ("max-age", cc), ("s-maxage", cc)):
            match = re.search(r"(?i)(?:^|,\s*)" + name + r'="?([0-9]{1,10})', raw) if name != "age" else re.fullmatch(r"([0-9]{1,10})", raw)
            if match:
                value = int(match.group(1))
                self.cache_seconds[name] = max(value, self.cache_seconds.get(name, 0))
        if "no-cache" in cc.lower() or "no-store" in cc.lower():
            self.stats["no_cache"] += 1

    async def _board_request(self, method: str, url, **kw):
        body = None
        if "json" in kw and kw["json"] is not None:
            body = json.dumps(kw["json"], sort_keys=True, default=str).encode()
        elif kw.get("content") is not None:
            body = kw["content"] if isinstance(kw["content"], bytes) else str(kw["content"]).encode()
        key = _board_key(method, str(url), body)
        nocache = _NO_BOARD_CACHE.get()
        st = None if nocache else _BOARD_STATE.get(key)
        fresh = st is not None and (time.monotonic() - st["ts"]) < BOARD_PRINT_TTL
        if fresh and st.get("etag"):
            h = dict(kw.get("headers") or {})
            h["If-None-Match"] = st["etag"]
            kw["headers"] = h
        self.stats["warm" if fresh else "cold"] += 1
        lim = _limiter_for(url)
        if lim is not None:
            await lim.acquire()
        try:
            resp = await super().request(method, url, **kw)
        except Exception as exc:
            self.stats[type(exc).__name__] += 1
            raise
        finally:
            if lim is not None:
                lim.release()
        self._observe_response(resp)
        # v2.69.2 (Codex W6): Workday only; other hosts keep their 2.68 handling.
        challenge = (lim is not None and lim.host == WORKDAY_LIMIT_HOST
                     and (resp.headers.get("cf-mitigated") or "").strip().lower() == "challenge")
        if resp.status_code == 429 and lim is not None and challenge:
            # v2.69.1: a Cloudflare challenge is about that one site, not our
            # pace. Measured 21 Dec 21:27-21:41 UTC: all 41 Workday refusals were
            # cf-mitigated: challenge, and pausing ALL of Workday 15 s for each
            # stretched the sweep to 819 s for 312 requests. The caller rests
            # that host; the shared pace and the other hosts carry on.
            self.stats["429_challenge"] += 1
        elif resp.status_code == 429 and lim is not None:
            # Only limited hosts are retried, and never when the host asks for a
            # longer wait than we will pause for (Workable once sent 86,287s).
            lim.on_rate_limited(_retry_after_seconds(resp))
            try:
                asked = float((resp.headers.get("retry-after") or "0").strip())
            except ValueError:
                asked = 0.0
            company = _CURRENT_COMPANY.get()
            # v2.69.0 (Codex): never replay a refused Workday tenant in the same
            # sweep; it is rechecked on its next visit instead.
            if company is not None and asked <= RATE_LIMIT_PAUSE_MAX and lim.host != WORKDAY_LIMIT_HOST:
                self.rate_limited.append(company)
        if resp.status_code == 304 and st is not None:
            self.unchanged += 1
            st["ts"] = st["ts"] if fresh else time.monotonic()
            return self._empty(resp, st["shape"])
        if resp.status_code != 200 or nocache:
            return resp
        content = resp.content
        pr = _hashlib.sha1(content).hexdigest()
        if fresh and st.get("print") == pr:
            self.unchanged += 1
            return self._empty(resp, st["shape"])
        if len(_BOARD_STATE) >= _BOARD_STATE_MAX:
            _BOARD_STATE.clear()
        _BOARD_STATE[key] = {"etag": resp.headers.get("ETag") or "", "print": pr,
                             "shape": _shape_of(content), "ts": time.monotonic()}
        return resp

    @staticmethod
    def _empty(resp: httpx.Response, shape: str) -> httpx.Response:
        body = b"{}" if shape == "{" else b"[]" if shape == "[" else b""
        out = httpx.Response(200, content=body, request=resp.request)
        out.extensions["board_unchanged"] = True
        return out

    async def get(self, url, **kw):
        return await self._board_request("GET", url, **kw)

    async def post(self, url, **kw):
        return await self._board_request("POST", url, **kw)

# Workday is searched per profile title (fetch_workday): this many titles,
# each paged at most this many 20-row pages.

def no_cookie_jar():
    """A cookie jar that refuses every cookie. Measured on Railway 24 Sep with
    /api/debug/profile: ~70% of the event loop's CPU was the shared discovery
    client's cookie jar (set_cookie / deepvalues / is_expired), because a client
    that touches thousands of company hosts keeps every cookie they set and
    rescans the whole jar on each request. The box sat pinned at one core and
    every sweep and write starved behind it. The public job APIs need none."""
    import http.cookiejar
    return http.cookiejar.CookieJar(
        policy=http.cookiejar.DefaultCookiePolicy(allowed_domains=[]))

WORKDAY_QUERIES = 4
WORKDAY_PAGES_PER_QUERY = 5

# v2.62.0 Workday cool-down. Measured on Railway 17 Dec: each sweep sent ~2,240
# requests and got ~1,800 HTTP 429; 113 of 135 refused tenants were refused on
# all 4 searches, and a single request to a refused tenant minutes after the
# sweep was still 429 while other tenants on the same wd cluster answered 200.
# So the block is per tenant and every hourly visit (4 searches, up to 5 pages
# each, back to back) renewed it. Now: one request per tenant at a time, spaced
# WORKDAY_GAP_SECONDS; a 429 stops that tenant for this sweep and rests it
# (90 min, doubling to 6 h, cleared by a 200) so the block can expire.
WORKDAY_GAP_SECONDS = 1.0
WORKDAY_COOLDOWN_FIRST = 90 * 60.0
# v2.69.3 (Codex W7-1): cap 6 h -> 24 h. Railway 22 Dec: 424 of 500 challenges
# came on a tenant's FIRST request of the visit and 457 of 500 were at strike 4+,
# so chronic tenants were asked again every 6 h only to be challenged again.
# Doubling is kept: strike 4 = 6 h, 5 = 12 h, 6+ = 24 h; a clean visit resets.
WORKDAY_COOLDOWN_MAX = 24 * 3600.0
_WD_COOLDOWN: dict = {}   # tenant host -> {"until": monotonic, "strikes": int}
import rest_store as _rest_store
_WD_COOLDOWN.update(_rest_store.load("workday"))   # v2.66.0: survives restarts


def _wd_resting(host: str) -> bool:
    st = _WD_COOLDOWN.get(host)
    return bool(st) and time.monotonic() < st["until"]


WORKDAY_RETRY_AFTER_MAX = 7 * 86400.0
# v2.69.0: deeper pages and extra titles only in the first part of a sweep, so
# the two primary titles of every tenant are always read before the next slot.
WORKDAY_EXPAND_SECONDS = 360.0
_WD_SWEEP = {"expand_until": float("inf")}
_PRIMARY_TERMS: list = []


def set_primary_terms(terms) -> None:
    """The profiles' own titles (Data Analyst, BI Analyst...). Workday searches
    each of them on every visit before any expansion title (v2.69.0: the first
    4 flattened terms were all one profile's, so 'Data Analyst' was never sent)."""
    seen, out = set(), []
    for t in terms or []:
        t = (t or "").strip()
        if t and t.lower() not in seen:
            seen.add(t.lower())
            out.append(t)
    _PRIMARY_TERMS[:] = out


def _wd_retry_after(resp) -> float:
    """Retry-After as seconds (a number or an HTTP date); 0 if absent."""
    raw = ((getattr(resp, "headers", None) or {}).get("retry-after") or "").strip()
    if not raw:
        return 0.0
    try:
        return max(0.0, float(raw))
    except ValueError:
        pass
    try:
        from email.utils import parsedate_to_datetime
        return max(0.0, parsedate_to_datetime(raw).timestamp() - time.time())
    except Exception:
        return 0.0


def _wd_refused(host: str, retry_after: float = 0.0, challenge: bool = False) -> float:
    """v2.69.0 (agreed with Codex): a FIRST refusal only ends this visit; the
    tenant is rechecked on its next hourly visit, because the refusal was most
    likely the shared pace, not this tenant. A second refusal in a row rests it
    90 min, doubling to 6 h. A Cloudflare challenge or a server-asked wait is
    always honoured (the wait in full, up to 7 days)."""
    st = _WD_COOLDOWN.setdefault(host, {"until": 0.0, "strikes": 0})
    st["strikes"] += 1
    rest = 0.0
    if st["strikes"] >= 2 or challenge:
        rest = min(WORKDAY_COOLDOWN_MAX, WORKDAY_COOLDOWN_FIRST * (2 ** max(0, st["strikes"] - 2)))
    rest = max(rest, min(retry_after, WORKDAY_RETRY_AFTER_MAX))
    st["until"] = time.monotonic() + rest if rest > 0 else 0.0
    return rest


def _wd_answered(host: str, hourly: bool = True):
    """Called once a visit has finished with no refusal: clears the strikes.
    A good first page followed by a refusal does not count (Codex, 21 Dec).
    v2.70.0: marks the tenant as answering for the next 24 h.
    v2.70.1 (Codex W8): only a clean HOURLY visit does that, so quick visits
    cannot keep a tenant in the pilot on their own."""
    _WD_COOLDOWN.pop(host, None)
    if hourly:
        _WD_GOOD[host] = {"until": time.monotonic() + WORKDAY_GOOD_SECONDS}


# v2.70.0 (Codex W7-2) half-hour pilot. Railway 22 Dec: only ~350 of 2,212
# tenants answer per hour and a sweep uses 200-330 s of its 900 s slot. Tenants
# with a clean hourly visit in the last 24 h (the cohort) are split in two fixed
# halves by hash. The pilot half gets an extra quick visit 30 min after its
# hourly one: page 0 of the primary titles only, same shared 2/s limiter, no
# board cache. The control half stays hourly.
# v2.70.1 (Codex W8) gates, checked after every sweep; either one stops the
# pilot for 7 days (kept across restarts):
#  - quick: more than 10% of quick visits refused or failed over 4 sweeps;
#  - hourly: over the last 4 sweeps, the pilot half loses (refused or skipped
#    while resting) a share of its scheduled hourly visits more than 8 points
#    above the control half's, with at least 100 scheduled visits in each.
WORKDAY_GOOD_SECONDS = 24 * 3600.0
WORKDAY_QUICK_GATE = 0.10
WORKDAY_QUICK_GATE_SWEEPS = 4
WORKDAY_HOURLY_GATE_MARGIN = 0.08
WORKDAY_HOURLY_GATE_MIN = 100
WORKDAY_PILOT_STOP_SECONDS = 7 * 86400.0
_WD_QUICK = {"on": True, "hist": [], "arms": []}
_WD_GOOD: dict = {}   # tenant host -> {"until": monotonic}: in the cohort until then
_WD_GOOD.update(_rest_store.load("workday_good"))
_stopped = _rest_store.load("workday_pilot").get("stopped")
if _stopped and time.monotonic() < _stopped.get("until", 0.0):
    _WD_QUICK["on"] = False


def _wd_host_of(c: dict) -> str:
    """The tenant host fetch_workday will call, from the roster entry."""
    base = c.get("workday_url") or ""
    if not base and c.get("tenant") and c.get("wd") and c.get("site"):
        base = f"https://{c['tenant']}.{c['wd']}.myworkdayjobs.com/wday/cxs/{c['tenant']}/{c['site']}"
    try:
        return httpx.URL(base.rstrip("/") + "/jobs").host if base else ""
    except Exception:
        return ""


def _wd_pilot(host: str) -> bool:
    """Fixed half of the tenants (same answer on every boot)."""
    return int(_hashlib.sha256(host.encode()).hexdigest()[:8], 16) % 2 == 0


def _wd_cohort(host: str) -> bool:
    """A clean hourly visit in the last 24 h (resting or not)."""
    st = _WD_GOOD.get(host)
    return bool(host) and bool(st) and time.monotonic() < st["until"]


def _wd_hot(host: str) -> bool:
    """In the cohort and not resting: may get a quick visit now."""
    return _wd_cohort(host) and not _wd_resting(host)


def _wd_stop_pilot(why: str) -> None:
    _WD_QUICK["on"] = False
    _rest_store.save("workday_pilot", {"stopped": {"until": time.monotonic() + WORKDAY_PILOT_STOP_SECONDS}})
    logger.warning(f"[workday] half-hour pilot STOPPED for 7 days: {why}")


def _wd_quick_gate(stats) -> None:
    """After each Workday sweep: the quick gate and the hourly gate."""
    att = stats.get("wd_quick", 0)
    bad = stats.get("wd_quick_refused", 0) + stats.get("wd_quick_bad", 0)
    if att:
        h = _WD_QUICK["hist"]
        h.append((att, bad))
        del h[:-WORKDAY_QUICK_GATE_SWEEPS]
        tot_a, tot_r = sum(x for x, _ in h), sum(y for _, y in h)
        if _WD_QUICK["on"] and len(h) >= WORKDAY_QUICK_GATE_SWEEPS and tot_r > WORKDAY_QUICK_GATE * tot_a:
            _wd_stop_pilot(f"{tot_r} of {tot_a} quick visits refused or failed over {len(h)} sweeps")
    arms = _WD_QUICK["arms"]
    arms.append(tuple(stats.get(k, 0) for k in
                      ("wd_sched_pilot", "wd_lost_pilot", "wd_sched_control", "wd_lost_control")))
    del arms[:-WORKDAY_QUICK_GATE_SWEEPS]
    sp, lp, sc, lc = (sum(x[i] for x in arms) for i in range(4))
    if (_WD_QUICK["on"] and len(arms) >= WORKDAY_QUICK_GATE_SWEEPS
            and sp >= WORKDAY_HOURLY_GATE_MIN and sc >= WORKDAY_HOURLY_GATE_MIN
            and lp / sp > lc / sc + WORKDAY_HOURLY_GATE_MARGIN):
        _wd_stop_pilot(f"hourly visits lost: pilot {lp}/{sp}, control {lc}/{sc} over {len(arms)} sweeps")


# Per-platform overrides. Workable/Recruitee/Breezy sit behind Cloudflare and
# rate-limit far more aggressively than the open Greenhouse/Lever/Ashby APIs —
# Workable returned `retry-after: 86287` (24h) after roughly 40 quick requests.
_PLATFORM_CONCURRENCY = {
    "workable": 3,
    "recruitee": 4,
    "breezy": 4,
    # v2.43.0 platforms (ats_more.py). Enterprise hosts (UKG, Oracle, ADP)
    # front every tenant on one domain, so a burst looks like one client
    # hammering one site; keep them modest. iCIMS and Jobvite are rendered HTML.
    "ukg": 6, "oracle": 6, "adp": 6, "rippling": 8, "bamboohr": 6,
    "jobvite": 4, "icims": 4, "jazzhr": 4,
    # v2.62.0: Workday requests are spaced 1s per tenant inside the slot.
    # v2.69.0: the real cap is now the shared myworkdayjobs.com limiter
    # (2 req/s, 2 in flight); 16 tenants just queue behind it.
    "workday": 16,
}

# Platforms to route through the residential proxy when one is configured, so a
# single datacenter IP cannot be banned for a day. Their payloads are compact
# JSON, so the bandwidth cost is negligible compared with rendered job pages.
_PROXIED_PLATFORMS = {"workable", "recruitee", "breezy"}

# Hard cap on inserts per ATS platform per cycle (safety net)
MAX_INSERTS_PER_PLATFORM_PER_CYCLE = 1200

# Per-request timeout (seconds)
HTTP_TIMEOUT = 25

HTTP_HEADERS = {
    "User-Agent": "Mozilla/5.0 ScoutPilot/1.0 (job aggregator; +https://scoutpilot.app)",
    "Accept": "application/json",
}

# ─────────────────────────────────────────────────────────────────────────────
# US + remote detection
# ─────────────────────────────────────────────────────────────────────────────

# Strings that indicate the role is US-eligible (case-insensitive substring match)
_US_TOKENS = [
    " us", " us ", "u.s.", "u.s ", "usa", "united states", "america",
    "north america", "americas", "remote - us", "remote, us", "remote (us",
    "worldwide", "anywhere", "global",
]

# US state names and abbreviations (for locations like "Remote, NY")
_US_STATES = {
    "alabama", "alaska", "arizona", "arkansas", "california", "colorado",
    "connecticut", "delaware", "florida", "georgia", "hawaii", "idaho",
    "illinois", "indiana", "iowa", "kansas", "kentucky", "louisiana", "maine",
    "maryland", "massachusetts", "michigan", "minnesota", "mississippi",
    "missouri", "montana", "nebraska", "nevada", "new hampshire", "new jersey",
    "new mexico", "new york", "north carolina", "north dakota", "ohio",
    "oklahoma", "oregon", "pennsylvania", "rhode island", "south carolina",
    "south dakota", "tennessee", "texas", "utah", "vermont", "virginia",
    "washington", "west virginia", "wisconsin", "wyoming",
}
_US_STATE_ABBR = {
    " al", " ak", " az", " ar", " ca", " co", " ct", " de", " fl", " ga",
    " hi", " id", " il", " in", " ia", " ks", " ky", " la", " me", " md",
    " ma", " mi", " mn", " ms", " mo", " mt", " ne", " nv", " nh", " nj",
    " nm", " ny", " nc", " nd", " oh", " ok", " or", " pa", " ri", " sc",
    " sd", " tn", " tx", " ut", " vt", " va", " wa", " wv", " wi", " wy",
    " dc",
}

# Tokens that clearly disqualify a location as NOT US
_NON_US_TOKENS = [
    "emea", "apac", "latam", "india", "pakistan", "bangladesh", "vietnam",
    "philippines", "indonesia", "malaysia", "thailand", "singapore",
    "hong kong", "taiwan", "japan", "korea", "china", "australia",
    "new zealand", "united kingdom", "uk only", "england", "scotland",
    "wales", "ireland", "germany", "france", "spain", "italy", "portugal",
    "netherlands", "belgium", "switzerland", "austria", "poland", "sweden",
    "norway", "finland", "denmark", "greece", "turkey", "israel", "uae",
    "saudi", "egypt", "south africa", "nigeria", "kenya", "brazil",
    "argentina", "chile", "colombia", "mexico", "canada only", "canada,",
]


# US location detection lives in database.py — ONE implementation. Two copies
# previously drifted: the ats_scraper one was corrected while database.py's
# still let "London" through insert_job's us_only gate. ATS boards can list any
# country, so an unrecognisable location must NOT be assumed US here.
from database import is_us_location as _db_is_us_location


def is_us_location(location: str) -> bool:
    """Strict US check for ATS company boards."""
    return _db_is_us_location(location, strict=True)


def is_remote_string(s: str) -> bool:
    """Does a location/title/tag string signal 'remote'?"""
    if not s:
        return False
    sl = s.lower()
    return "remote" in sl or "anywhere" in sl or "work from home" in sl


# ─────────────────────────────────────────────────────────────────────────────
# Company list loader
# ─────────────────────────────────────────────────────────────────────────────

def _derive_work_type(platform_field: str, location: str, title: str = "",
                      description: str = "") -> tuple[str, bool]:
    """Return (work_type, is_remote) for an ATS row.

    Every ATS fetcher used to hardcode work_type="remote" because they only
    ever kept remote jobs. Now that onsite and hybrid rows are kept too, the
    label has to come from real data. Lever/Ashby/Workable/Recruitee/Breezy
    publish an explicit workplace field and it is trusted outright.

    Greenhouse, Workday and SmartRecruiters publish NO workplace field — that is
    over 25,000 of the board's rows — and this used to classify them from the
    location string and title alone, ignoring the description entirely. The old
    comment justified that by saying descriptions are full of "remote-friendly
    culture" boilerplate that would mislabel onsite roles as remote.

    Measured on 5,917 live Greenhouse jobs, that concern does not hold, because
    scraper._detect_work_type was built for exactly this problem: it demands
    strong phrases ("this role is fully remote", "US - Remote Eligible"), kills
    even a strong phrase when a conditional sits next to it ("remote may be
    available"), and refuses to let prose alone override a concrete "City, ST".
    Against the old rule it disagreed on 136 of 4,390 US rows:
        onsite -> hybrid  115    (a real gain; hybrid was undercounted 38 -> 168)
        remote -> hybrid   15    (mislabelled as remote, hybrid in the JD)
        onsite -> remote    6    (genuinely remote, missed by location alone)
    So the net effect on the remote feed is small — minus 15, plus 6 out of 484,
    about 3% — and every flip inspected was correct. The big win is hybrid.

    Never guess "remote" from silence: _detect_work_type's own fallback is
    onsite, so an unlabelled row with a city in it stays onsite.
    """
    f = (platform_field or "").strip().lower().replace("_", "").replace("-", "")
    if f in ("remote", "fullyremote", "remotefirst"):
        return "remote", True
    if f in ("hybrid", "flexible"):
        return "hybrid", False
    if f in ("onsite", "inoffice", "office", "inperson"):
        return "onsite", False

    # No workplace field. Read everything, including the description.
    from scraper import _detect_work_type
    wt = _detect_work_type({
        "title": title or "",
        "location": location or "",
        "description": description or "",
        "source": "ats",
    })
    return wt, wt == "remote"


def load_companies() -> list[dict]:
    """Load the ATS company list from disk. Returns empty list on any failure."""
    try:
        if not COMPANIES_FILE.exists():
            logger.warning(f"[ATS] Company file not found: {COMPANIES_FILE}")
            return []
        with open(COMPANIES_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, list):
            logger.error(f"[ATS] Company file is not a list")
            return []
        return [c for c in data if isinstance(c, dict) and "slug" in c and "ats" in c]
    except Exception as e:
        logger.error(f"[ATS] Failed to load company file: {e}")
        return []


async def load_companies_merged() -> list[dict]:
    """File roster + companies found by the discovery bot (DB), de-duped by
    (slug, ats). This is what the scraper uses so the roster grows persistently
    without a code deploy."""
    companies = load_companies()
    seen = {(c["slug"].lower(), c["ats"].lower()) for c in companies}
    try:
        from database import get_discovered_companies
        for c in await get_discovered_companies():
            key = (c["slug"].lower(), c["ats"].lower())
            if key not in seen:
                seen.add(key)
                companies.append(c)
    except Exception as e:
        logger.error(f"[ATS] Failed to merge discovered companies: {e}")
    return companies


def company_pages(c: dict) -> Optional[dict]:
    """The exact public URLs for one roster company: `page` is the careers page
    a person (or a browser agent) opens, `api` is the JSON feed the fetcher
    reads. Returns None when the entry can't be turned into a URL."""
    ats = (c.get("ats") or "").lower()
    slug = c.get("slug") or ""
    if ats == "workday":
        base = c.get("workday_url") or ""
        if not base:
            tenant, wd, site = c.get("tenant"), c.get("wd"), c.get("site")
            if not (tenant and wd and site):
                return None
            base = f"https://{tenant}.{wd}.myworkdayjobs.com/wday/cxs/{tenant}/{site}"
        m = re.match(r"(https?://[^/]+)/wday/cxs/([^/]+)/([^/]+)", base)
        if not m:
            return None
        page, api = f"{m.group(1)}/{m.group(3)}", base.rstrip("/") + "/jobs"
    elif not slug and ats not in _MORE_URLS:
        return None
    elif ats == "greenhouse":
        page, api = f"https://job-boards.greenhouse.io/{slug}", f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs"
    elif ats == "lever":
        page, api = f"https://jobs.lever.co/{slug}", f"https://api.lever.co/v0/postings/{slug}?mode=json"
    elif ats == "ashby":
        page, api = f"https://jobs.ashbyhq.com/{slug}", f"https://api.ashbyhq.com/posting-api/job-board/{slug}"
    elif ats == "smartrecruiters":
        page, api = f"https://careers.smartrecruiters.com/{slug}", f"https://api.smartrecruiters.com/v1/companies/{slug}/postings"
    elif ats == "workable":
        page, api = f"https://apply.workable.com/{slug}/", f"https://apply.workable.com/api/v3/accounts/{slug}/jobs"
    elif ats == "recruitee":
        page, api = f"https://{slug}.recruitee.com/", f"https://{slug}.recruitee.com/api/offers/"
    elif ats == "breezy":
        page, api = f"https://{slug}.breezy.hr/", f"https://{slug}.breezy.hr/json"
    elif ats in _MORE_URLS:
        page, api = _MORE_URLS[ats](c)
    else:
        return None
    return {"name": c.get("name") or slug, "ats": ats, "page": page, "api": api}


def save_companies(companies: list[dict]) -> bool:
    """Persist the company list back to disk (for admin endpoint use)."""
    try:
        COMPANIES_FILE.parent.mkdir(parents=True, exist_ok=True)
        with open(COMPANIES_FILE, "w", encoding="utf-8") as f:
            json.dump(companies, f, indent=2, ensure_ascii=False)
        return True
    except Exception as e:
        logger.error(f"[ATS] Failed to save company file: {e}")
        return False


_ROTATE_START = ("workable", "recruitee", "breezy")


def get_rotation_slice(companies: list[dict], cycle_number: int, platform: str) -> list[dict]:
    """Companies for this platform to fetch this run. buckets=1 (the fast public
    APIs) => the whole list every run, no rotation. buckets>1 (Workday) => spread
    over that many runs so we stay under its WAF limits."""
    platform_companies = [c for c in companies if c.get("ats") == platform]
    if not platform_companies:
        return []
    buckets = _PLATFORM_BUCKETS.get(platform, ROTATION_BUCKETS)
    if buckets <= 1:
        if platform in _ROTATE_START and len(platform_companies) > 1:
            # v2.68.0: a throttled host refuses the END of the list every sweep,
            # so the same companies were never read. Start somewhere new each
            # 10 minutes so no board is always last.
            k = (int(time.time() // 600) * 7919) % len(platform_companies)
            platform_companies = platform_companies[k:] + platform_companies[:k]
        return platform_companies
    # v2.62.0: by the clock, not the cycle count. The count restarts at 0 on
    # every deploy, so a night of deploys kept sweeping the same first quarter
    # of Workday (and kept renewing its blocks) while the rest went unread.
    slot = int(time.time() // ROTATION_SLOT_SECONDS)
    # v2.69.0 (Codex): a paced Workday sweep can overrun its 15-min slot; the
    # next run then takes the bucket that was due, never silently skipping one.
    last = _LAST_SLOT.get(platform)
    if last is not None and slot > last + 1:
        logger.warning(f"[{platform}] slot overrun: sweeping bucket {(last + 1) % buckets} "
                       f"(clock says {slot % buckets}), none skipped")
        slot = last + 1
    _LAST_SLOT[platform] = slot
    bucket_idx = slot % buckets
    due = [c for i, c in enumerate(platform_companies) if i % buckets == bucket_idx]
    if platform == "workday" and _WD_QUICK["on"] and buckets >= 2:
        # v2.70.0 pilot: the answering pilot-half of the bucket that is half an
        # hour away gets a quick visit now, after the hourly ones.
        half = (bucket_idx + buckets // 2) % buckets
        for i, c in enumerate(platform_companies):
            if i % buckets == half:
                h = _wd_host_of(c)
                if _wd_pilot(h) and _wd_hot(h):
                    due.append(dict(c, _wd_quick=True))
    return due


_LAST_SLOT: dict = {}


# ─────────────────────────────────────────────────────────────────────────────
# Title matching (reuse same fuzzy matching approach as existing sources)
# ─────────────────────────────────────────────────────────────────────────────

def _title_matches_profile(title: str, search_terms: list[str]) -> bool:
    """True if at least one core search word appears in title (ANY-word matching)."""
    if not search_terms:
        return True  # No terms = accept everything
    title_lower = title.lower()
    for term in search_terms:
        # ANY-word matching — at least one search word must appear
        search_words = [w.lower() for w in term.split() if len(w) > 2]  # skip tiny words like "a", "of"
        if not search_words:
            continue
        if any(w in title_lower for w in search_words):
            return True
    return False


# ─────────────────────────────────────────────────────────────────────────────
# Greenhouse adapter
# ─────────────────────────────────────────────────────────────────────────────

async def fetch_greenhouse(
    client: httpx.AsyncClient,
    company: dict,
    profile_id: Optional[int],
    search_terms: list[str],
) -> list[dict]:
    """Fetch jobs from a single Greenhouse company board."""
    slug = company["slug"]
    company_name = company.get("name", slug)

    url = f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs?content=true"
    try:
        resp = await client.get(url)
        if resp.status_code == 404:
            return []  # Company doesn't use Greenhouse anymore
        if resp.status_code != 200:
            logger.warning(f"[Greenhouse:{slug}] HTTP {resp.status_code}")
            return []
        data = resp.json()
    except Exception as e:
        if isinstance(client, BoardClient) and isinstance(e, ValueError):
            client.stats["parse_error"] += 1
        logger.warning(f"[Greenhouse:{slug}] fetch error: {e}")
        return []

    if isinstance(client, BoardClient) and not resp.extensions.get("board_unchanged"):
        if not isinstance(data, dict) or not isinstance(data.get("jobs"), list):
            client.stats["bad_shape"] += 1
        else:
            client.stats["parsed_boards"] += 1
            client.stats["listed_jobs"] += len(data["jobs"])
    jobs_raw = data.get("jobs", []) or []
    inserted: list[dict] = []

    for item in jobs_raw:
        try:
            title = (item.get("title") or "").strip()
            if not title:
                continue

            loc_name = ((item.get("location") or {}).get("name") or "").strip()

            # Remote + US filter
            # Keep onsite and hybrid too — the remote-only gate here was
            # discarding most of every company board.
            if not is_us_location(loc_name):
                continue

            # Title relevance
            if not _title_matches_profile(title, search_terms):
                continue

            if _is_blocked_company(company_name):
                continue

            apply_url = item.get("absolute_url") or ""
            if not apply_url:
                continue

            content_html = item.get("content") or ""
            # Greenhouse content is HTML-encoded HTML — decode + strip tags
            content_html = content_html.replace("&lt;", "<").replace("&gt;", ">").replace("&amp;", "&")
            clean_desc = re.sub(r"<[^>]+>", " ", content_html)
            clean_desc = re.sub(r"\s+", " ", clean_desc).strip()

            # Greenhouse publishes no workplace field. The description IS used
            # now — see _derive_work_type for the measurement that overturned
            # the old "boilerplate would mislabel onsite roles" reasoning.
            # Greenhouse is the largest source on the board at ~16,000 rows, so
            # it is where this is worth the most.
            _gh_wt, _gh_remote = _derive_work_type("", loc_name, title, clean_desc)

            job = {
                "title": title,
                "company_name": company_name,
                "company_domain": "",
                "location": loc_name,
                "is_remote": _gh_remote,
                "work_type": _gh_wt,
                "description": clean_desc[:10000],
                "salary_min": 0,
                "salary_max": 0,
                "source": "greenhouse",
                "source_url": apply_url,
                "direct_apply_url": apply_url,  # Greenhouse boards are direct apply
                "posted_at": _normalize_posted_at(item.get("first_published") or item.get("updated_at") or ""),
                "is_direct_apply": True,
                "search_profile_id": profile_id,
            }

            was_inserted = await insert_job(job)
            if was_inserted:
                inserted.append(job)
        except Exception as e:
            if isinstance(client, BoardClient):
                client.stats["item_error"] += 1
            logger.debug(f"[Greenhouse:{slug}] item skip: {e}")
            continue

    if inserted:
        logger.info(f"[Greenhouse:{slug}] +{len(inserted)} new jobs ({len(jobs_raw)} total on board)")
    return inserted


# ─────────────────────────────────────────────────────────────────────────────
# Lever adapter
# ─────────────────────────────────────────────────────────────────────────────

async def fetch_lever(
    client: httpx.AsyncClient,
    company: dict,
    profile_id: Optional[int],
    search_terms: list[str],
) -> list[dict]:
    """Fetch jobs from a single Lever company board."""
    slug = company["slug"]
    company_name = company.get("name", slug)

    url = f"https://api.lever.co/v0/postings/{slug}?mode=json"
    try:
        resp = await client.get(url)
        if resp.status_code == 404:
            return []
        if resp.status_code != 200:
            logger.warning(f"[Lever:{slug}] HTTP {resp.status_code}")
            return []
        data = resp.json()
    except Exception as e:
        logger.warning(f"[Lever:{slug}] fetch error: {e}")
        return []

    if not isinstance(data, list):
        return []

    inserted: list[dict] = []

    for item in data:
        try:
            title = (item.get("text") or "").strip()
            if not title:
                continue

            workplace_type = (item.get("workplaceType") or "").lower()
            categories = item.get("categories") or {}
            loc = (categories.get("location") or "").strip()
            all_locations = categories.get("allLocations") or []

            # Lever publishes workplaceType (remote / hybrid / on-site) — use it
            # instead of dropping everything that is not remote.
            work_type, is_remote = _derive_work_type(workplace_type, loc, title)

            # US filter: check primary location and all secondary locations
            all_loc_str = " | ".join([loc] + list(all_locations))
            if not is_us_location(all_loc_str):
                continue

            if not _title_matches_profile(title, search_terms):
                continue
            if _is_blocked_company(company_name):
                continue

            apply_url = item.get("applyUrl") or item.get("hostedUrl") or ""
            if not apply_url:
                continue

            desc = item.get("descriptionPlain") or ""
            additional = item.get("additionalPlain") or ""
            full_desc = (desc + "\n\n" + additional).strip()

            posted_ts = item.get("createdAt")
            if isinstance(posted_ts, (int, float)):
                from datetime import datetime as dt, timezone as tz
                posted_at = dt.fromtimestamp(posted_ts / 1000, tz=tz.utc).isoformat()
            else:
                posted_at = ""

            job = {
                "title": title,
                "company_name": company_name,
                "company_domain": "",
                "location": loc or "Remote",
                "is_remote": is_remote,
                "work_type": work_type,
                "description": full_desc[:10000],
                "salary_min": 0,
                "salary_max": 0,
                "source": "lever",
                "source_url": apply_url,
                "direct_apply_url": apply_url,
                "posted_at": posted_at,
                "is_direct_apply": True,
                "search_profile_id": profile_id,
            }

            was_inserted = await insert_job(job)
            if was_inserted:
                inserted.append(job)
        except Exception as e:
            logger.debug(f"[Lever:{slug}] item skip: {e}")
            continue

    if inserted:
        logger.info(f"[Lever:{slug}] +{len(inserted)} new jobs ({len(data)} total on board)")
    return inserted


# ─────────────────────────────────────────────────────────────────────────────
# Ashby adapter
# ─────────────────────────────────────────────────────────────────────────────

async def fetch_ashby(
    client: httpx.AsyncClient,
    company: dict,
    profile_id: Optional[int],
    search_terms: list[str],
) -> list[dict]:
    """Fetch jobs from a single Ashby company board."""
    slug = company["slug"]
    company_name = company.get("name", slug)

    url = f"https://api.ashbyhq.com/posting-api/job-board/{slug}?includeCompensation=true"
    try:
        resp = await client.get(url)
        if resp.status_code == 404:
            return []
        if resp.status_code != 200:
            logger.warning(f"[Ashby:{slug}] HTTP {resp.status_code}")
            return []
        data = resp.json()
    except Exception as e:
        logger.warning(f"[Ashby:{slug}] fetch error: {e}")
        return []

    jobs_raw = data.get("jobs", []) or []
    inserted: list[dict] = []

    for item in jobs_raw:
        try:
            title = (item.get("title") or "").strip()
            if not title:
                continue

            if not item.get("isListed", True):
                continue

            workplace_type = (item.get("workplaceType") or "").lower()
            loc = (item.get("location") or "").strip()
            secondary = item.get("secondaryLocations") or []
            sec_locs = []
            for s in secondary:
                if isinstance(s, dict):
                    sec_locs.append(s.get("location", ""))
                elif isinstance(s, str):
                    sec_locs.append(s)

            # Ashby publishes workplaceType (remote / hybrid / onsite). It used
            # to be used only to reject non-remote rows; now it labels them.
            work_type, is_remote = _derive_work_type(workplace_type, loc, title)

            all_loc_str = " | ".join([loc] + sec_locs)
            if not is_us_location(all_loc_str):
                continue

            if not _title_matches_profile(title, search_terms):
                continue
            if _is_blocked_company(company_name):
                continue

            apply_url = item.get("applyUrl") or item.get("jobUrl") or ""
            if not apply_url:
                continue

            desc = item.get("descriptionPlain") or ""

            # Extract comp (Ashby actually provides it!)
            salary_min = 0
            salary_max = 0
            comp = item.get("compensation") or {}
            if isinstance(comp, dict):
                summary = comp.get("compensationTierSummary") or ""
                # Parse strings like "$150K – $200K" or "150000 - 200000 USD"
                nums = re.findall(r"\$?(\d+(?:\.\d+)?)\s*[Kk]?", summary)
                if len(nums) >= 2:
                    def _to_int(s):
                        try:
                            v = float(s)
                            if "k" in summary.lower() or "K" in summary:
                                v *= 1000
                            return int(v)
                        except Exception:
                            return 0
                    salary_min = _to_int(nums[0])
                    salary_max = _to_int(nums[1])

            job = {
                "title": title,
                "company_name": company_name,
                "company_domain": "",
                "location": loc or "Remote",
                "is_remote": is_remote,
                "work_type": work_type,
                "description": desc[:10000],
                "salary_min": salary_min,
                "salary_max": salary_max,
                "source": "ashby",
                "source_url": apply_url,
                "direct_apply_url": apply_url,
                "posted_at": _normalize_posted_at(item.get("publishedAt") or ""),
                "is_direct_apply": True,
                "search_profile_id": profile_id,
            }

            was_inserted = await insert_job(job)
            if was_inserted:
                inserted.append(job)
        except Exception as e:
            logger.debug(f"[Ashby:{slug}] item skip: {e}")
            continue

    if inserted:
        logger.info(f"[Ashby:{slug}] +{len(inserted)} new jobs ({len(jobs_raw)} total on board)")
    return inserted


# ─────────────────────────────────────────────────────────────────────────────
# Workday adapter
# ─────────────────────────────────────────────────────────────────────────────

def _workday_posted_at(label: str) -> str:
    """Workday relative day labels carry no time of day."""
    stamp = _normalize_posted_at(label)
    if stamp and re.fullmatch(
        r"(?i)(?:posted\s+)?(?:today|yesterday|\d+\+?\s*(?:day|week|month)s?\s+ago)",
        label.strip(),
    ):
        return stamp[:10] + "T00:00:00"
    return stamp


async def fetch_workday(client, company: dict, profile_id, search_terms: list[str]) -> list[dict]:
    """v2.70.1: a quick (pilot) visit runs with the board cache off (Codex W8)."""
    tok = _NO_BOARD_CACHE.set(bool(company.get("_wd_quick")))
    try:
        return await _fetch_workday(client, company, profile_id, search_terms)
    finally:
        _NO_BOARD_CACHE.reset(tok)


async def _fetch_workday(
    client: httpx.AsyncClient,
    company: dict,
    profile_id: Optional[int],
    search_terms: list[str],
) -> list[dict]:
    """Fetch jobs from a Workday tenant's public CxS jobs endpoint.

    Workday entries in ats_companies.json must include either:
      - ``workday_url``: full base (e.g. https://nvidia.wd5.myworkdayjobs.com/wday/cxs/nvidia/NVIDIAExternalCareerSite)
      - OR the three parts ``tenant``, ``wd``, ``site``.

    The public list endpoint returns 'postings' with title, locationsText,
    externalPath, postedOn. We pull the whole board (no searchText) and
    results to remote-eligible roles, then filter locationsText for US markers.
    """
    slug = company.get("slug") or company.get("tenant") or ""
    company_name = company.get("name", slug)

    # Build the base URL
    base = company.get("workday_url") or ""
    if not base:
        tenant = company.get("tenant")
        wd = company.get("wd")
        site = company.get("site")
        if not (tenant and wd and site):
            logger.warning(f"[Workday:{slug}] missing workday_url or (tenant,wd,site)")
            return []
        base = f"https://{tenant}.{wd}.myworkdayjobs.com/wday/cxs/{tenant}/{site}"

    list_url = base.rstrip("/") + "/jobs"

    # Derive the user-facing apply URL root (no /wday/cxs prefix)
    # e.g. https://nvidia.wd5.myworkdayjobs.com/en-US/NVIDIAExternalCareerSite{externalPath}
    apply_root = ""
    m = re.match(r"(https?://[^/]+)/wday/cxs/([^/]+)/([^/]+)", base)
    if m:
        host = m.group(1)
        site_name = m.group(3)
        apply_root = f"{host}/en-US/{site_name}"

    # The board used to be read as its first 100 postings, unsearched. Big
    # tenants carry 600-2,000 (Abbott 2,000, 3M 694, Adobe 579 measured from
    # Railway 24 Sep), so ~95% of every large board was never seen — the first
    # 100 at Abbott were Vietnam sales jobs. Now the board is SEARCHED with the
    # profile's own titles; Workday ranks results by relevance ("data analyst"
    # at Abbott leads with Senior Data Analytics Analyst), so each query is
    # paged until a page stops yielding title matches.
    # v2.69.0: the profiles' own titles first (page 1 each), then deeper pages
    # and the other titles only while the sweep is inside its expand window.
    all_q = [t for t in (search_terms or []) if t.strip()]
    primaries = [t for t in _PRIMARY_TERMS if t.strip()] or all_q[:1] or [""]
    prim_low = {t.lower() for t in primaries}
    extras = [t for t in all_q if t.lower() not in prim_low][:max(0, WORKDAY_QUERIES - len(primaries))]
    match_terms = list(dict.fromkeys(list(search_terms or []) + primaries))
    postings_raw: list[dict] = []
    seen_paths: set = set()
    wd_host = httpx.URL(list_url).host
    stats = getattr(client, "stats", None)
    quick = bool(company.get("_wd_quick"))
    # v2.70.1 (Codex W8): fixed arms. An hourly visit of a cohort tenant counts
    # for its half (pilot/control by hash) whether it is resting or not, so a
    # visit lost to a rest the pilot caused is seen. Quick visits count apart.
    arm = "" if quick else (("pilot" if _wd_pilot(wd_host) else "control") if _wd_cohort(wd_host) else "")
    if arm and stats is not None:
        stats[f"wd_sched_{arm}"] += 1
    if _wd_resting(wd_host):
        if stats is not None:
            stats["wd_resting"] += 1
            if arm:
                stats[f"wd_lost_{arm}"] += 1
        return []
    group = "quick" if quick else arm
    if quick and stats is not None:
        stats["wd_quick"] += 1
    state = {"sent": 0, "refused": False, "ok": 0, "bad": False}

    async def _page(q: str, offset: int):
        """One list page. (rows, title hits), or None when the query stops."""
        if state["sent"]:
            await asyncio.sleep(WORKDAY_GAP_SECONDS)
        state["sent"] += 1
        resp = await client.post(
            list_url,
            json={"appliedFacets": {}, "limit": 20, "offset": offset, "searchText": q},
        )
        hdrs = getattr(resp, "headers", None) or {}
        cf = (hdrs.get("cf-mitigated") or "").strip().lower()
        # v2.69.2 (Codex W6): a challenge is a refusal whatever its status code.
        if resp.status_code == 429 or cf == "challenge":
            ra = _wd_retry_after(resp)
            rest = _wd_refused(wd_host, ra, challenge=(cf == "challenge"))
            if stats is not None:
                stats["wd_rested" if rest > 0 else "wd_skipped_once"] += 1
                if cf == "challenge":
                    stats["wd_challenge"] += 1
                if quick:
                    stats["wd_quick_refused"] += 1
                if arm:
                    stats[f"wd_lost_{arm}"] += 1
            logger.warning(
                # v2.69.3 (Codex W7-3): the real status, not always "429".
                f"[Workday:{slug}] HTTP {resp.status_code} refused q={q!r} offset={offset} n={state['sent']} "
                f"cf={cf or '-'} ct={(hdrs.get('content-type') or '-').split(';')[0]} "
                f"ra={(hdrs.get('retry-after') or '-')}: "
                + (f"resting {rest / 60:.0f} min" if rest > 0 else "first refusal, recheck next visit"))
            state["refused"] = True
            return None
        if resp.status_code != 200:
            if offset == 0:
                logger.warning(f"[Workday:{slug}] HTTP {resp.status_code} q={q!r}")
            state["bad"] = True   # v2.69.2: a 403/503 visit is not a clean one
            return None
        state["ok"] += 1
        batch = resp.json().get("jobPostings", []) or []
        hits = 0
        for p in batch:
            path = p.get("externalPath") or ""
            if path and path not in seen_paths:
                seen_paths.add(path)
                postings_raw.append(p)
            if _title_matches_profile(p.get("title") or "", match_terms):
                hits += 1
        return len(batch), hits

    try:
        deep = []
        for q in primaries:
            r = await _page(q, 0)
            if state["refused"]:
                break
            # Relevance-ranked: a full page with matching titles may go on.
            if r and r[0] >= 20 and r[1] > 0:
                deep.append(q)
        if not state["refused"] and not quick:   # v2.70.0: quick = page 0 only
            for q in deep + extras:
                start = 20 if q in deep else 0
                for offset in range(start, WORKDAY_PAGES_PER_QUERY * 20, 20):
                    if time.monotonic() >= _WD_SWEEP["expand_until"]:
                        if stats is not None:
                            stats["wd_expand_late"] += 1
                        break
                    r = await _page(q, offset)
                    # A page with no matching title means the rest of this
                    # query's results are other professions.
                    if r is None or r[0] < 20 or r[1] == 0:
                        break
                if state["refused"] or time.monotonic() >= _WD_SWEEP["expand_until"]:
                    break
        # Strikes clear only when every page we asked for came back 200 (Codex W6).
        if state["ok"] and not state["refused"] and not state["bad"]:
            _wd_answered(wd_host, hourly=not quick)
        elif quick and not state["refused"] and stats is not None:
            stats["wd_quick_bad"] += 1   # 403/503 or nothing answered
    except Exception as e:
        if quick and not state["refused"] and stats is not None:
            stats["wd_quick_bad"] += 1
        logger.warning(f"[Workday:{slug}] fetch error: {e}")
        if not postings_raw:
            return []

    inserted: list[dict] = []

    for item in postings_raw:
        try:
            title = (item.get("title") or "").strip()
            if not title:
                continue

            loc_text = (item.get("locationsText") or "").strip()
            loc_low = loc_text.lower()

            # Accept if any of: locationsText says 'remote'/'united states'/state,
            # OR it's a multi-location posting (then we assume US-based Workday
            # customers include US as one of the locations, since we already
            # searchText='Remote' filtered).
            is_multi_loc = "location" in loc_low and any(ch.isdigit() for ch in loc_low)
            # Onsite and hybrid roles are kept now; the label comes from the
            # location text rather than this having been a remote-only feed.
            _wd_wt, _wd_remote = _derive_work_type("", loc_text, title)
            if not (is_multi_loc or is_us_location(loc_text)):
                continue

            if not _title_matches_profile(title, search_terms):
                continue
            if _is_blocked_company(company_name):
                continue

            ext_path = item.get("externalPath") or ""
            if not ext_path:
                continue
            apply_url = (apply_root + ext_path) if apply_root else ""
            if not apply_url:
                continue

            # Description isn't in the list endpoint — leave minimal but non-empty
            # so downstream systems don't drop it for blankness.
            desc = f"{title} at {company_name}. Apply directly on Workday."

            posted_on = (item.get("postedOn") or "").strip()

            job = {
                "title": title,
                "company_name": company_name,
                "company_domain": "",
                "location": loc_text or "",
                "is_remote": _wd_remote,
                "work_type": _wd_wt,
                "description": desc,
                "salary_min": 0,
                "salary_max": 0,
                "source": "workday",
                "source_url": apply_url,
                "direct_apply_url": apply_url,
                "posted_at": _workday_posted_at(posted_on),
                "is_direct_apply": True,
                "search_profile_id": profile_id,
            }

            was_inserted = await insert_job(job)
            if was_inserted:
                inserted.append(job)
        except Exception as e:
            logger.debug(f"[Workday:{slug}] item skip: {e}")
            continue

    if inserted:
        logger.info(f"[Workday:{slug}] +{len(inserted)} new jobs ({len(postings_raw)} remote postings on board)"
                    + (" [quick]" if quick else ""))
        if group and stats is not None:
            stats[f"wd_new_{group}"] += len(inserted)
    return inserted


# ─────────────────────────────────────────────────────────────────────────────
# SmartRecruiters adapter
# ─────────────────────────────────────────────────────────────────────────────

async def fetch_smartrecruiters(
    client: httpx.AsyncClient,
    company: dict,
    profile_id: Optional[int],
    search_terms: list[str],
) -> list[dict]:
    """Fetch jobs from a SmartRecruiters company public posting API.

    Uses the public ``/v1/companies/{slug}/postings`` endpoint, filtered to
    ``country=us`` to cut down volume. Only items with ``location.remote=True``
    are kept.
    """
    slug = company["slug"]
    company_name = company.get("name", slug)

    url = f"https://api.smartrecruiters.com/v1/companies/{slug}/postings"
    params = {"country": "us", "limit": 100, "offset": 0}

    all_items: list[dict] = []
    try:
        for _ in range(3):  # up to 300 postings per company per cycle
            resp = await client.get(url, params=params)
            if resp.status_code != 200:
                if params["offset"] == 0:
                    logger.warning(f"[SmartRecruiters:{slug}] HTTP {resp.status_code}")
                break
            data = resp.json()
            batch = data.get("content", []) or []
            all_items.extend(batch)
            if len(batch) < params["limit"]:
                break
            params["offset"] += params["limit"]
    except Exception as e:
        logger.warning(f"[SmartRecruiters:{slug}] fetch error: {e}")
        return []

    inserted: list[dict] = []

    for item in all_items:
        try:
            title = (item.get("name") or "").strip()
            if not title:
                continue

            loc = item.get("location") or {}
            _sr_remote_flag = bool(loc.get("remote"))

            country = (loc.get("country") or "").lower()
            full_loc = loc.get("fullLocation") or f"{loc.get('city','')}, {loc.get('region','')}"
            # Accept only if country is us OR full location is US-eligible
            if country != "us" and not is_us_location(full_loc):
                continue

            if not _title_matches_profile(title, search_terms):
                continue
            if _is_blocked_company(company_name):
                continue

            # SmartRecruiters postings no longer expose applyUrl/postingUrl.
            # Build the public apply URL from company identifier + posting id:
            #   https://jobs.smartrecruiters.com/{identifier}/{id}
            company_obj = item.get("company") or {}
            company_identifier = (company_obj.get("identifier") or slug or "").strip()
            posting_id = str(item.get("id") or "").strip()
            if not (company_identifier and posting_id):
                continue
            apply_url = f"https://jobs.smartrecruiters.com/{company_identifier}/{posting_id}"

            _sr_wt, _sr_remote = _derive_work_type(
                "remote" if _sr_remote_flag else "", full_loc, title)
            desc = f"{title} at {company_name}. {_sr_wt.title()} role in {full_loc}."

            job = {
                "title": title,
                "company_name": company_name,
                "company_domain": "",
                "location": full_loc or "",
                "is_remote": _sr_remote,
                "work_type": _sr_wt,
                "description": desc,
                "salary_min": 0,
                "salary_max": 0,
                "source": "smartrecruiters",
                "source_url": apply_url,
                "direct_apply_url": apply_url,
                "posted_at": _normalize_posted_at(item.get("releasedDate") or ""),
                "is_direct_apply": True,
                "search_profile_id": profile_id,
            }

            was_inserted = await insert_job(job)
            if was_inserted:
                inserted.append(job)
        except Exception as e:
            logger.debug(f"[SmartRecruiters:{slug}] item skip: {e}")
            continue

    if inserted:
        logger.info(f"[SmartRecruiters:{slug}] +{len(inserted)} new jobs ({len(all_items)} US postings on board)")
    return inserted


# ─────────────────────────────────────────────────────────────────────────────
# Platform dispatcher
# ─────────────────────────────────────────────────────────────────────────────

_WORKABLE_SHAPE_LOGGED = {"done": False}


async def _workable_widget_rows(data: dict, slug: str, company_name: str,
                                profile_id: Optional[int], search_terms: list[str]) -> list[dict]:
    """Rows from Workable's widget payload {name, description, jobs:[...]}.
    A job carries title, shortcode, telecommuting, country/state/city,
    locations[{countryCode,...}], published_on/created_at, url/application_url,
    and with details=true its description."""
    jobs = (data or {}).get("jobs") or []
    if jobs and not _WORKABLE_SHAPE_LOGGED["done"]:
        _WORKABLE_SHAPE_LOGGED["done"] = True
        logger.info(f"[Workable] widget SHAPE top={sorted((data or {}).keys())} job={sorted(jobs[0].keys())}")
    inserted: list[dict] = []
    for item in jobs:
        try:
            title = (item.get("title") or "").strip()
            if not title or not _title_matches_profile(title, search_terms):
                continue
            if _is_blocked_company(company_name):
                continue
            locs = item.get("locations") or []
            codes = {(l.get("countryCode") or "").upper() for l in locs if isinstance(l, dict)}
            country = (item.get("country") or "").strip()
            if country.lower() in ("united states", "usa", "us"):
                codes.add("US")
            loc_str = ", ".join(p for p in (item.get("city"), item.get("state"), country) if p)
            import html as _html
            desc = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", _html.unescape(item.get("description") or ""))).strip()
            platform_field = "remote" if item.get("telecommuting") else ""
            wt, is_remote = _derive_work_type(platform_field, loc_str, title, desc[:3000])
            if "US" not in codes and not is_us_location(loc_str):
                continue
            apply_url = (item.get("application_url") or item.get("url") or
                         (f"https://apply.workable.com/{slug}/j/{item.get('shortcode')}/"
                          if item.get("shortcode") else ""))
            if not apply_url:
                continue
            job = {
                "title": title, "company_name": company_name, "company_domain": "",
                "location": loc_str or ("Remote, US" if is_remote else ""),
                "is_remote": is_remote, "work_type": wt,
                "description": desc[:10000], "salary_min": 0, "salary_max": 0,
                "source": "workable", "source_url": apply_url, "direct_apply_url": apply_url,
                "posted_at": _normalize_posted_at(item.get("published_on") or item.get("created_at") or ""),
                "is_direct_apply": True, "search_profile_id": profile_id,
            }
            if await insert_job(job):
                inserted.append(job)
        except Exception as e:
            logger.debug(f"[Workable:{slug}] widget item skip: {e}")
    if inserted:
        logger.info(f"[Workable:{slug}] +{len(inserted)} new jobs ({len(jobs)} on board, widget)")
    return inserted


async def fetch_workable(
    client: httpx.AsyncClient,
    company: dict,
    profile_id: Optional[int],
    search_terms: list[str],
) -> list[dict]:
    """Fetch jobs from a single Workable board.

    Workable is the largest ATS we were not reading (~27k companies). The v3
    endpoint is a POST returning {total, results, nextPage}. Each row carries a
    structured location.countryCode and a `workplace` field
    (remote/hybrid/on_site), so the US gate and work-type come from real fields
    instead of being guessed from free text.
    """
    slug = company["slug"]
    company_name = company.get("name", slug)
    url = f"https://apply.workable.com/api/v3/accounts/{slug}/jobs"

    # 24 Sep: the v3 POST answers 429 (Cloudflare) to every request from
    # Railway, so Workable produced nothing. The public widget API
    # (/api/v1/widget/accounts/{slug}?details=true) answers 200 JSON from the
    # same box and carries the description too. Widget first, v3 as fallback.
    try:
        w = await client.get(
            f"https://apply.workable.com/api/v1/widget/accounts/{slug}",
            params={"details": "true"})
        if w.status_code == 404:
            return []
        if w.status_code == 200:
            return await _workable_widget_rows(w.json(), slug, company_name,
                                               profile_id, search_terms)
        if w.status_code == 429:
            # Codex 21 Dec: a refused widget call must not fire a second request
            # at the same throttled host. The limiter pauses; the board is
            # retried at the end of the pass or on the next sweep.
            return []
        logger.info(f"[Workable:{slug}] widget HTTP {w.status_code}, trying v3")
    except Exception as e:
        logger.info(f"[Workable:{slug}] widget error {e}, trying v3")

    items: list[dict] = []
    token = None
    try:
        for _ in range(5):  # page cap — these boards are small
            payload = {"token": token} if token else {}
            resp = await client.post(url, json=payload)
            if resp.status_code == 404:
                return []
            if resp.status_code != 200:
                logger.warning(f"[Workable:{slug}] HTTP {resp.status_code}")
                break
            data = resp.json()
            items.extend(data.get("results") or [])
            token = data.get("nextPage")
            if not token:
                break
    except Exception as e:
        logger.warning(f"[Workable:{slug}] fetch error: {e}")
        return []

    inserted: list[dict] = []
    for item in items:
        try:
            title = (item.get("title") or "").strip()
            if not title:
                continue
            if (item.get("state") or "published") != "published":
                continue
            if item.get("isInternal"):
                continue

            loc = item.get("location") or {}
            locs = item.get("locations") or [loc]
            codes = {(l.get("countryCode") or "").upper() for l in locs if l}
            loc_str = ", ".join(
                p for p in (loc.get("city"), loc.get("region"), loc.get("country")) if p
            )
            workplace = (item.get("workplace") or "").lower()
            is_remote = bool(item.get("remote")) or workplace == "remote"

            # US gate: accept if any listed location is US. A remote role with
            # no US location is NOT assumed to be US.
            if "US" not in codes and not (is_remote and is_us_location(loc_str)):
                continue

            if not _title_matches_profile(title, search_terms):
                continue
            if _is_blocked_company(company_name):
                continue

            shortcode = item.get("shortcode")
            if not shortcode:
                continue
            apply_url = f"https://apply.workable.com/{slug}/j/{shortcode}/"

            work_type = ("remote" if is_remote
                         else "hybrid" if workplace == "hybrid"
                         else "onsite")

            job = {
                "title": title,
                "company_name": company_name,
                "company_domain": "",
                "location": loc_str or ("Remote, US" if is_remote else ""),
                "is_remote": is_remote,
                "work_type": work_type,
                "description": "",  # not in the list payload
                "salary_min": 0,
                "salary_max": 0,
                "source": "workable",
                "source_url": apply_url,
                "direct_apply_url": apply_url,
                "posted_at": _normalize_posted_at(item.get("published") or ""),
                "is_direct_apply": True,
                "search_profile_id": profile_id,
            }
            if await insert_job(job):
                inserted.append(job)
        except Exception as e:
            logger.debug(f"[Workable:{slug}] item skip: {e}")
            continue

    if inserted:
        logger.info(f"[Workable:{slug}] +{len(inserted)} new jobs ({len(items)} on board)")
    return inserted


async def fetch_recruitee(
    client: httpx.AsyncClient,
    company: dict,
    profile_id: Optional[int],
    search_terms: list[str],
) -> list[dict]:
    """Fetch jobs from a single Recruitee board (public offers endpoint)."""
    slug = company["slug"]
    company_name = company.get("name", slug)
    url = f"https://{slug}.recruitee.com/api/offers/"

    try:
        resp = await client.get(url)
        if resp.status_code == 404:
            return []
        if resp.status_code != 200:
            logger.warning(f"[Recruitee:{slug}] HTTP {resp.status_code}")
            return []
        offers = (resp.json() or {}).get("offers") or []
    except Exception as e:
        logger.warning(f"[Recruitee:{slug}] fetch error: {e}")
        return []

    inserted: list[dict] = []
    for item in offers:
        try:
            title = (item.get("title") or "").strip()
            if not title:
                continue
            if (item.get("status") or "published") != "published":
                continue

            country = (item.get("country_code") or "").upper()
            loc_str = ", ".join(
                p for p in (item.get("city"),
                            item.get("state_name") or item.get("state_code"),
                            item.get("country")) if p
            )
            _rc_wt, is_remote = _derive_work_type(
                "remote" if item.get("remote") else "", loc_str, title)
            if country != "US" and not (is_remote and is_us_location(loc_str)):
                continue

            if not _title_matches_profile(title, search_terms):
                continue
            if _is_blocked_company(company_name):
                continue

            apply_url = item.get("careers_url") or item.get("careers_apply_url") or ""
            if not apply_url:
                continue

            desc = re.sub(r"<[^>]+>", " ", str(item.get("description") or ""))
            desc = re.sub(r"\s+", " ", desc).strip()

            job = {
                "title": title,
                "company_name": company_name,
                "company_domain": "",
                "location": loc_str or ("Remote, US" if is_remote else ""),
                "is_remote": is_remote,
                "work_type": _rc_wt,
                "description": desc[:4000],
                "salary_min": 0,
                "salary_max": 0,
                "source": "recruitee",
                "source_url": apply_url,
                "direct_apply_url": apply_url,
                "posted_at": _normalize_posted_at(item.get("published_at") or ""),
                "is_direct_apply": True,
                "search_profile_id": profile_id,
            }
            if await insert_job(job):
                inserted.append(job)
        except Exception as e:
            logger.debug(f"[Recruitee:{slug}] item skip: {e}")
            continue

    if inserted:
        logger.info(f"[Recruitee:{slug}] +{len(inserted)} new jobs ({len(offers)} on board)")
    return inserted


async def fetch_breezy(
    client: httpx.AsyncClient,
    company: dict,
    profile_id: Optional[int],
    search_terms: list[str],
) -> list[dict]:
    """Fetch jobs from a single Breezy HR board (public /json endpoint)."""
    slug = company["slug"]
    company_name = company.get("name", slug)
    url = f"https://{slug}.breezy.hr/json"

    try:
        resp = await client.get(url)
        if resp.status_code == 404:
            return []
        if resp.status_code != 200:
            logger.warning(f"[Breezy:{slug}] HTTP {resp.status_code}")
            return []
        items = resp.json()
    except Exception as e:
        logger.warning(f"[Breezy:{slug}] fetch error: {e}")
        return []

    if not isinstance(items, list):
        return []

    inserted: list[dict] = []
    for item in items:
        try:
            title = (item.get("name") or "").strip()
            if not title:
                continue

            loc = item.get("location") or {}
            country_obj = loc.get("country") or {}
            country = str(country_obj.get("id") or country_obj.get("name") or "")
            state = (loc.get("state") or {}).get("name") or ""
            loc_str = ", ".join(
                p for p in ((loc.get("city") or "").strip(), state, country) if p
            )
            _bz_wt, is_remote = _derive_work_type(
                "remote" if loc.get("is_remote") else "", loc_str, title)

            us_country = country.upper() in ("US", "USA", "UNITED STATES")
            if not us_country and not is_us_location(loc_str):
                continue

            if not _title_matches_profile(title, search_terms):
                continue
            if _is_blocked_company(company_name):
                continue

            apply_url = item.get("url") or ""
            if not apply_url:
                friendly = item.get("friendly_id") or item.get("id")
                if not friendly:
                    continue
                apply_url = f"https://{slug}.breezy.hr/p/{friendly}"

            desc = re.sub(r"<[^>]+>", " ", str(item.get("description") or ""))
            desc = re.sub(r"\s+", " ", desc).strip()

            job = {
                "title": title,
                "company_name": company_name,
                "company_domain": "",
                "location": loc_str or ("Remote, US" if is_remote else ""),
                "is_remote": is_remote,
                "work_type": _bz_wt,
                "description": desc[:4000],
                "salary_min": 0,
                "salary_max": 0,
                "source": "breezy",
                "source_url": apply_url,
                "direct_apply_url": apply_url,
                "posted_at": _normalize_posted_at(item.get("published_date") or ""),
                "is_direct_apply": True,
                "search_profile_id": profile_id,
            }
            if await insert_job(job):
                inserted.append(job)
        except Exception as e:
            logger.debug(f"[Breezy:{slug}] item skip: {e}")
            continue

    if inserted:
        logger.info(f"[Breezy:{slug}] +{len(inserted)} new jobs ({len(items)} on board)")
    return inserted


_PLATFORM_FETCHERS = {
    "greenhouse": fetch_greenhouse,
    "lever": fetch_lever,
    "ashby": fetch_ashby,
    "workday": fetch_workday,
    "smartrecruiters": fetch_smartrecruiters,
    "workable": fetch_workable,
    "recruitee": fetch_recruitee,
    "breezy": fetch_breezy,
    **_MORE_FETCHERS,   # ukg, oracle, adp, rippling, bamboohr, jobvite, icims
}


# v2.65.0 platform breaker. Measured 18 Dec: Rippling answered 403 (a Cloudflare
# block page, the same for our identity, desktop Chrome and bare Python) to 261
# of 261 boards on every sweep all day: 261 wasted requests every ~15 minutes to
# Cloudflare, which also fronts Workable. A sweep that every board refused (no
# 200/304 at all, and at least PLATFORM_REST_MIN_REFUSED refusals) rests that
# platform 6 h, doubling to 24 h; any answered board clears it.
PLATFORM_REST_FIRST = 6 * 3600.0
PLATFORM_REST_MAX = 24 * 3600.0
PLATFORM_REST_MIN_REFUSED = 20
_PLATFORM_REST: dict = {}
_PLATFORM_REST.update(_rest_store.load("platform"))   # v2.66.0


def platform_resting(platform: str) -> bool:
    """True while the breaker rests this platform (sweeps and discovery both skip it)."""
    rest = _PLATFORM_REST.get(platform)
    return bool(rest) and time.monotonic() < rest["until"]


def _platform_breaker(platform: str, stats, boards: int) -> None:
    answered = stats.get("200", 0) + stats.get("304", 0)
    refused = stats.get("403", 0)
    prev = _PLATFORM_REST.get(platform)
    if answered:
        if prev:
            _PLATFORM_REST.pop(platform, None)
            logger.info(f"[{platform}] answered again: breaker cleared")
            _rest_store.save("platform", _PLATFORM_REST)
        return
    # Counts responses, and one board can answer 403 twice (Workable: widget
    # then v3), so require as many refusals as boards: at worst that is half
    # the boards refusing, with none answering (Codex review of v2.65.0).
    if refused >= max(PLATFORM_REST_MIN_REFUSED, boards):
        strikes = (prev or {}).get("strikes", 0)
        rest = min(PLATFORM_REST_MAX, PLATFORM_REST_FIRST * (2 ** strikes))
        _PLATFORM_REST[platform] = {"until": time.monotonic() + rest, "strikes": strikes + 1,
                                    "why": f"{refused}/{boards} answered 403"}
        logger.warning(f"[{platform}] every board refused ({refused} x 403, 0 answered): "
                       f"platform rests {rest / 3600:.0f} h")
        _rest_store.save("platform", _PLATFORM_REST)


async def _fetch_platform(
    platform: str,
    companies: list[dict],
    profile_id: Optional[int],
    search_terms: list[str],
    *, sweep: str = "manual",
) -> int:
    """Fetch all companies for one ATS platform with concurrency limit and cap."""
    if not companies:
        return 0

    fetcher = _PLATFORM_FETCHERS.get(platform)
    if not fetcher:
        return 0

    _rest = _PLATFORM_REST.get(platform)
    if platform_resting(platform):
        logger.info(f"[{platform}] resting {(_rest['until'] - time.monotonic()) / 60:.0f} more min: "
                    f"last sweep was refused by every board ({_rest['why']})")
        return 0

    sem = asyncio.Semaphore(_PLATFORM_CONCURRENCY.get(platform, PLATFORM_CONCURRENCY))
    total_inserted = 0

    # Cloudflare-fronted platforms ban a single IP hard: Workable answered ~40
    # probe requests with HTTP 429 and `retry-after: 86287` — a 24-hour block.
    # One datacenter IP cannot sweep them. Their payloads are small JSON (a few
    # KB per board, not rendered pages), so routing them through the rotating
    # residential proxy costs almost no bandwidth and avoids the ban entirely.
    # Without a proxy configured they still run, just slowly and few at a time.
    client_kwargs: dict = {
        "timeout": HTTP_TIMEOUT,
        "headers": HTTP_HEADERS,
        "follow_redirects": True,
        "cookies": no_cookie_jar(),
    }
    if platform in _PROXIED_PLATFORMS and settings.proxy_url:
        client_kwargs["proxy"] = settings.proxy_url
        logger.info(f"[{platform}] routing via residential proxy")

    async with BoardClient(**client_kwargs) as client:

        # A sweep that starts and never ends reports nothing, so it says how far
        # it got every 2 minutes and how long it took at the end (24 Sep: every
        # platform logged cycle#1 at 10:29 and none reached cycle#2 by 10:49).
        _t0 = time.monotonic()
        _prog = {"started": 0, "done": 0, "rows": 0}
        if platform == "workday":
            _WD_SWEEP["expand_until"] = _t0 + WORKDAY_EXPAND_SECONDS

        async def _one(company):
            async with sem:
                _prog["started"] += 1
                _CURRENT_COMPANY.set(company)
                try:
                    r = await fetcher(client, company, profile_id, search_terms)
                    _prog["rows"] += len(r or [])
                    return r
                except Exception as e:
                    logger.warning(f"[{platform}:{company.get('slug')}] crashed: {e}")
                    return []
                finally:
                    _prog["done"] += 1

        async def _progress():
            while True:
                await asyncio.sleep(120)
                logger.info(f"[{platform}] sweep progress {_prog['done']}/{len(companies)} done, "
                            f"{_prog['started']} started, {_prog['rows']} inserted, "
                            f"{time.monotonic() - _t0:.0f}s")

        _pt = asyncio.create_task(_progress())
        try:
            results = await asyncio.gather(*[_one(c) for c in companies], return_exceptions=True)
            # A board answered 429 was not read: try each once more, now that the
            # host limiter has paused and refilled (v2.60.0). insert_job dedups,
            # so a board that half-succeeded cannot double-insert.
            seen_ids, retry = set(), []
            for c in client.rate_limited:
                if id(c) not in seen_ids:
                    seen_ids.add(id(c))
                    retry.append(c)
            client.rate_limited = []
            if retry:
                client.stats["retried_429"] += len(retry)
                again = await asyncio.gather(*[_one(c) for c in retry], return_exceptions=True)
                client.stats["still_429"] += len({id(c) for c in client.rate_limited})
                results = list(results) + list(again)
        finally:
            _pt.cancel()
        logger.info(f"[{platform}] sweep done {len(companies)} companies, "
                    f"{_prog['rows']} inserted, {client.unchanged} unchanged, {time.monotonic() - _t0:.0f}s "
                    f"{sweep} counters={dict(client.stats)}")
        _platform_breaker(platform, client.stats, len(companies))
        if platform == "workday":
            _rest_store.save("workday", _WD_COOLDOWN)
            _rest_store.save("workday_good", _WD_GOOD)
            _wd_quick_gate(client.stats)
        if platform == "greenhouse":
            roster = "\n".join(str(c.get("slug", "")) for c in companies)
            _gl = _HOST_LIMITERS.get("boards-api.greenhouse.io")
            logger.info("[GH-health] %s roster=%s boards=%d unchanged=%d inserted=%d "
                        "elapsed=%.1fs cache_max_seconds=%s host_rate=%s slowdowns=%s",
                        sweep, _hashlib.sha256(roster.encode()).hexdigest()[:10],
                        len(companies), client.unchanged, _prog["rows"], time.monotonic() - _t0,
                        client.cache_seconds, getattr(_gl, "rate", None), getattr(_gl, "slowdowns", None))
        # A platform that sweeps hundreds of boards and inserts nothing is the
        # signature of a silent failure, not a quiet day — fetch_greenhouse once
        # raised NameError on every single item into a per-item debug handler
        # and returned 0 for every board without a word in the logs.
        _ok = sum(1 for r in results if isinstance(r, list))
        _crashed = sum(1 for r in results if isinstance(r, Exception))
        if _crashed:
            logger.warning(
                f"[{platform}] {_crashed}/{len(companies)} companies raised")
        for r in results:
            if isinstance(r, list):
                total_inserted += len(r)
                if total_inserted >= MAX_INSERTS_PER_PLATFORM_PER_CYCLE:
                    logger.warning(
                        f"[{platform}] hit per-cycle cap "
                        f"({MAX_INSERTS_PER_PLATFORM_PER_CYCLE}), stopping early"
                    )
                    break

    if companies and total_inserted == 0:
        logger.warning(
            f"[{platform}] swept {len(companies)} companies and inserted 0 — "
            f"expected for a quiet cycle, but check for a silent fetcher error "
            f"if it persists")
    return total_inserted


async def scrape_all_ats(
    profile_id: Optional[int],
    search_terms: list[str],
    cycle_number: int,
    platforms: Optional[list[str]] = None,
    shard: int = 0,
    shards: int = 1,
) -> dict:
    """Run ATS platforms for one profile, one cycle.

    `platforms` (optional) restricts to specific platforms (e.g. ["greenhouse"]),
    which lets each platform run as its own independent worker.
    Returns {platform: insert_count} dict. Never raises — caller can rely on
    this function being safe. Any per-company failures are swallowed and logged.
    """
    results: dict[str, int] = {}
    try:
        enabled = await get_enabled_sources()
    except Exception as e:
        logger.error(f"[ATS] Failed to read enabled sources: {e}")
        return results

    active_platforms = [p for p in _PLATFORM_FETCHERS.keys() if p in enabled]
    if platforms is not None:
        active_platforms = [p for p in active_platforms if p in platforms]
    if not active_platforms:
        return results

    companies = await load_companies_merged()
    if not companies:
        logger.info(f"[ATS] No companies configured — skipping")
        return results

    for platform in active_platforms:
        slice_ = get_rotation_slice(companies, cycle_number, platform)
        # Sharding: one worker per slice so a 1,693-company roster is swept by
        # several workers in parallel instead of one sequentially. Time to
        # discovery drops by roughly the shard count.
        if shards > 1:
            slice_ = [c for i, c in enumerate(slice_) if i % shards == shard]
        if not slice_:
            results[platform] = 0
            continue
        logger.info(
            f"[ATS] cycle#{cycle_number} {platform}: "
            f"fetching {len(slice_)} companies"
            + (f" [shard {shard + 1}/{shards}]" if shards > 1 else "")
        )
        try:
            count = await _fetch_platform(
                platform, slice_, profile_id, search_terms,
                sweep=f"cycle={cycle_number} shard={shard+1}/{shards}")
            results[platform] = count
        except Exception as e:
            logger.error(f"[ATS] {platform} dispatcher crashed: {e}")
            results[platform] = 0

    return results


# ─────────────────────────────────────────────────────────────────────────────
# Description backfill for ATS rows that arrive without one
# ─────────────────────────────────────────────────────────────────────────────
#
# Two of the eight platforms hand back a job LIST that carries no description
# at all, and the code was reading a field that is never present:
#   - Workable: the v3 list payload has no description key. `fetch_workable`
#     literally sets `"description": ""`. All 199 rows were blind.
#   - Breezy: `{slug}.breezy.hr/json` returns
#     ['company','department','friendly_id','id','location','locations','name',
#      'published_date','salary','type','url'] — no description key, so
#     `item.get("description")` was always "". All 287 rows were blind.
#
# A blind row cannot be scored on its content, which means the skill-signature
# rescue — the whole mechanism for catching a role whose TITLE hides it — can
# never fire for it. These are direct-apply employer jobs, the most valuable
# kind on the board, so they are exactly the rows worth a second request.
#
# Verified live 2026-09-02:
#   Workable  GET  apply.workable.com/api/v1/accounts/{slug}/jobs/{shortcode}
#             -> 200, ~6KB JSON with description + requirements + benefits.
#             (the v3 per-job path 404s — v1 is the one that works)
#   Breezy    GET  the job page; it embeds a JSON-LD JobPosting whose
#             `description` was 3814 chars on the probe. Parsing the standard
#             schema.org block is far steadier than chasing Breezy's CSS.

_JSONLD_RE = re.compile(
    r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>(.*?)</script>',
    re.S | re.I,
)


def _jsonld_job_description(html: str) -> str:
    """Pull the description out of a page's schema.org JobPosting block."""
    for m in _JSONLD_RE.finditer(html):
        try:
            data = json.loads(m.group(1))
        except Exception:
            continue
        for node in (data if isinstance(data, list) else [data]):
            if not isinstance(node, dict):
                continue
            if node.get("@type") != "JobPosting":
                continue
            desc = node.get("description") or ""
            if desc:
                return desc
    return ""


def _plain(html_or_text: str) -> str:
    """Strip markup and collapse whitespace."""
    text = re.sub(r"<[^>]+>", " ", str(html_or_text or ""))
    text = text.replace("&nbsp;", " ").replace("&amp;", "&")
    text = text.replace("&lt;", "<").replace("&gt;", ">").replace("&#39;", "'")
    return re.sub(r"\s+", " ", text).strip()


def _workable_shortcode(url: str) -> str:
    """apply.workable.com/{slug}/j/{SHORTCODE}/ -> SHORTCODE."""
    m = re.search(r"apply\.workable\.com/([^/]+)/j/([A-Za-z0-9]+)", url or "")
    return m.group(2) if m else ""


def _workable_slug(url: str) -> str:
    m = re.search(r"apply\.workable\.com/([^/]+)/j/", url or "")
    return m.group(1) if m else ""


async def _enrich_workable_row(client: httpx.AsyncClient, url: str) -> str:
    slug, shortcode = _workable_slug(url), _workable_shortcode(url)
    if not slug or not shortcode:
        return ""
    api = f"https://apply.workable.com/api/v1/accounts/{slug}/jobs/{shortcode}"
    lim = _limiter_for(api)          # descriptions share the sweep's Workable budget
    if lim is not None:
        await lim.acquire()
    try:
        resp = await client.get(api)
    finally:
        if lim is not None:
            lim.release()
    if resp.status_code != 200:
        raise RuntimeError(f"HTTP {resp.status_code}")
    data = resp.json()
    # Workable splits the posting across three fields; the requirements block is
    # where the skills the scorer matches on actually live, so join all three.
    parts = [data.get("description"), data.get("requirements"), data.get("benefits")]
    return _plain("\n\n".join(p for p in parts if p))


# Breezy does NOT emit JSON-LD on every board — probed 2026-09-02, one Duolingo
# posting carried a JobPosting block (3814 chars) and the very next posting
# carried none at all. Every page does render the body into
# `<div class="description">`, so that div is the fallback.
#
# Two traps, both hit on the first attempt:
#  1. `\bdescription\b` also matches INSIDE `class="container position-description"`
#     — a hyphen is a word boundary — and that outer container opens 2KB earlier
#     with the breadcrumbs and a Google Maps iframe in it. The class has to be
#     matched as a whole token in a space-separated list.
#  2. A `</div>` terminator regex stops at the first nested close. The body is
#     arbitrary employer HTML, so the close has to be found by counting depth.
_BREEZY_DESC_OPEN_RE = re.compile(
    r'<div[^>]*\sclass="(?:[^"]*\s)?description(?:\s[^"]*)?"[^>]*>',
    re.I,
)
_DIV_TAG_RE = re.compile(r'<(/?)div\b[^>]*>', re.I)


def _div_inner_html(html: str, open_match: re.Match) -> str:
    """Return the inner HTML of a div by counting nested open/close tags."""
    depth = 1
    pos = open_match.end()
    for tag in _DIV_TAG_RE.finditer(html, pos):
        depth += -1 if tag.group(1) else 1
        if depth == 0:
            return html[pos:tag.start()]
    return html[pos:]


async def _enrich_breezy_row(client: httpx.AsyncClient, url: str) -> str:
    resp = await client.get(url)
    if resp.status_code != 200:
        raise RuntimeError(f"HTTP {resp.status_code}")
    text = _plain(_jsonld_job_description(resp.text))
    if len(text) < 80:
        m = _BREEZY_DESC_OPEN_RE.search(resp.text)
        if m:
            text = _plain(_div_inner_html(resp.text, m))
    return text


_ATS_ENRICHERS = {
    "workable": _enrich_workable_row,
    "breezy": _enrich_breezy_row,
}


async def enrich_ats_descriptions(limit: int = 60) -> int:
    """Backfill descriptions on visible Workable/Breezy rows that lack one.

    Deliberately mirrors the LinkedIn enricher in scraper.py: only rows still
    visible, only rows whose score sits in the band where a description can
    change the verdict, a hard per-pass cap, and `scored_at = NULL` on write so
    the Scoring worker re-judges the row WITH the description.

    The cap is far more generous than LinkedIn's 12 because these payloads are
    ~6KB (Workable JSON) and ~22KB (Breezy page) rather than a ~300KB LinkedIn
    render, and Breezy is not behind Cloudflare so it needs no proxy.
    """
    from database import get_db, MAX_DESCRIPTION_CHARS, _write_lock

    platforms = tuple(_ATS_ENRICHERS)
    placeholders = ",".join("?" for _ in platforms)
    db = await get_db()
    try:
        # Deliberately NOT restricted to visible rows, unlike the LinkedIn
        # enricher. Raising the relevance floor to 50 created a catch-22 for
        # these two platforms: the row arrives with no description, is therefore
        # scored on its title alone, that puts it under the floor, it gets
        # hidden — and a visible-only queue would then never fetch the very
        # description that could rescue it. A Workable payload is ~6KB and a
        # Breezy page ~22KB unproxied, so reaching into the hidden band costs
        # little.
        #
        # No lower score bound either, which is the opposite of the LinkedIn
        # enricher. A sub-25 score normally means the gate or the family fence
        # rejected the role structurally — but that verdict was reached on a BARE
        # TITLE, because these platforms never sent a description. The
        # skill-signature rescue exists precisely to catch a role its title
        # hides, and it cannot run on a row that has no text. Refusing to fetch
        # the description because the description-less score is low is circular.
        # Measured: of 480 description-less Workable and Breezy rows, only 29 sat
        # in the old 25-95 window — the band was excluding 94% of the queue.
        # 480 one-time fetches of a 6KB and a 22KB payload is affordable; the
        # upper bound stays because above 95 there is nothing left to prove.
        cur = await db.execute(
            "SELECT id, source, source_url FROM jobs "
            "WHERE (description IS NULL OR description = '') "
            f"  AND source IN ({placeholders}) "
            "  AND status != 'archived' "
            "  AND relevance_score <= 95 "
            "ORDER BY first_seen_at DESC LIMIT ?",
            (*platforms, limit),
        )
        rows = [dict(r) for r in await cur.fetchall()]
    finally:
        await db.close()

    if not rows:
        # Say so out loud. A silent 0 is indistinguishable from a worker that
        # never ran — the failure mode that hid fetch_greenhouse for weeks.
        logger.info("[Enrich-ATS] no candidate rows "
                    f"({'/'.join(platforms)} + no description + relevance <= 95)")
        return 0
    logger.info(f"[Enrich-ATS] {len(rows)} candidates this pass")

    # Workable is Cloudflare-fronted and already proxied for the sweep; Breezy
    # is not, and a residential hop would only cost bandwidth. Two clients.
    # 12s, not the sweep's 25s. These are single small payloads, and a pass that
    # cannot finish tells us nothing: the worker logged "80 candidates" twice and
    # never once logged a result, so every failure mode was invisible.
    ENRICH_TIMEOUT = 12
    base: dict = {"timeout": ENRICH_TIMEOUT, "headers": HTTP_HEADERS,
                  "follow_redirects": True}
    proxied = dict(base)
    if settings.proxy_url:
        proxied["proxy"] = settings.proxy_url

    updated = 0
    reasons: dict[str, int] = {"http": 0, "empty": 0, "too_short": 0,
                               "error": 0, "no_url": 0}
    per_source: dict[str, int] = {}

    # Fetch concurrently, per platform. The first version walked the queue
    # strictly one row at a time with a 0.6s sleep between each; a pass of 80
    # rows never finished, because a Workable fetch goes through the rotating
    # residential proxy and takes seconds. The live worker logged "80 candidates
    # this pass" and no completion line 7 minutes later.
    #
    # Concurrency is per platform and deliberately low for Workable: its
    # Cloudflare answered ~40 quick probes with `retry-after: 86287`, a 24-hour
    # IP ban. Breezy is neither proxied nor Cloudflare-fronted, so it can go
    # wider. These match the sweep's own _PLATFORM_CONCURRENCY.
    _ENRICH_CONCURRENCY = {"workable": 3, "breezy": 4}
    sems = {plat: asyncio.Semaphore(n) for plat, n in _ENRICH_CONCURRENCY.items()}
    attempted: dict[str, int] = {}
    slowest: dict[str, float] = {}
    # started counts coroutines that got as far as the semaphore; attempted
    # counts those that got THROUGH it and issued a request. The gap between
    # them is the whole diagnosis: 80 started and 10 attempted means requests
    # are hanging and holding slots, while 10 started means the event loop
    # itself is starved and the coroutines never ran at all.
    started: dict[str, int] = {}

    async def _one(row, direct_client, proxy_client):
        """Fetch one description. Does NOT write — see the note below."""
        source = row.get("source") or ""
        started[source] = started.get(source, 0) + 1
        url = row.get("source_url") or ""
        enricher = _ATS_ENRICHERS.get(source)
        if not url or not enricher:
            reasons["no_url"] += 1
            return None
        sem = sems.get(source)
        client = proxy_client if source in _PROXIED_PLATFORMS else direct_client
        async with (sem or asyncio.Semaphore(1)):
            attempted[source] = attempted.get(source, 0) + 1
            _t = time.monotonic()
            try:
                text = await enricher(client, url)
                _dt = round(time.monotonic() - _t, 1)
                if _dt > slowest.get(source, 0):
                    slowest[source] = _dt
                if not text:
                    reasons["empty"] += 1
                    if reasons["empty"] == 1:
                        logger.warning(
                            f"[Enrich-ATS] {source} job {row['id']} returned no "
                            f"description text (url={url[:90]}) — payload shape "
                            "may have changed")
                    return None
                if len(text) < 80:
                    reasons["too_short"] += 1
                    return None
                return (row["id"], source, text)
            except Exception as e:
                reasons["error"] += 1
                logger.debug(f"[Enrich-ATS] {source} job {row['id']}: {e}")
                return None
            finally:
                # Politeness delay held INSIDE the semaphore, so it throttles a
                # platform's own request rate without stalling the whole pass.
                await asyncio.sleep(0.4)

    # Hard deadline on the whole pass. Without it a slow platform silently eats
    # the worker's interval and the pass never reports at all — which is exactly
    # what happened, twice.
    PASS_DEADLINE = 240
    t0 = time.monotonic()
    timed_out = False
    fetched: list = []
    async with httpx.AsyncClient(**base, cookies=no_cookie_jar()) as direct_client, \
               httpx.AsyncClient(**proxied, cookies=no_cookie_jar()) as proxy_client:
        try:
            results = await asyncio.wait_for(
                asyncio.gather(
                    *[_one(r, direct_client, proxy_client) for r in rows],
                    return_exceptions=True),
                timeout=PASS_DEADLINE)
            fetched = [r for r in results if isinstance(r, tuple)]
        except asyncio.TimeoutError:
            timed_out = True
    fetch_secs = time.monotonic() - t0

    # WRITE AFTER THE FETCHES, IN ONE LOCK ACQUISITION.
    #
    # The write used to happen inline, still holding the platform semaphore. But
    # _write_lock() is process-wide and ~18 ATS insert workers queue on it, so a
    # coroutine that had finished its 8-second fetch then sat on its semaphore
    # slot waiting its turn to write. Measured: a 20-row pass issued 9 requests
    # in 242s — all 20 coroutines started, so the event loop was fine and the
    # slots were simply blocked — while the slowest completed fetch was 8.2s.
    # Network throughput was never the problem; write-lock contention was, and
    # it was being paid per row.
    async with _write_lock():
        wdb = await get_db()
        try:
            for jid, source, text in fetched:
                # status is restored to 'new' alongside scored_at, not just
                # cleared: get_unscored_jobs() filters on status='new', so a
                # hidden row with scored_at NULL is invisible to the Scoring
                # worker and would sit with a fresh description and a stale
                # score forever. The next scoring pass re-hides it if the
                # description does not in fact rescue it.
                await wdb.execute(
                    "UPDATE jobs SET description = ?, scored_at = NULL, "
                    "status = CASE WHEN status = 'hidden' THEN 'new' "
                    "ELSE status END WHERE id = ?",
                    (text[:MAX_DESCRIPTION_CHARS], jid),
                )
                updated += 1
                per_source[source] = per_source.get(source, 0) + 1
            await wdb.commit()
        finally:
            await wdb.close()
    elapsed = time.monotonic() - t0

    # Always report, including on the timeout path, and always include the
    # per-source timing. "Updated none" and "never finished" are different
    # failures and the old logging could not tell them apart.
    logger.warning(
        f"[Enrich-ATS] {updated}/{len(rows)} descriptions added in {elapsed:.0f}s"
        f" (fetch {fetch_secs:.0f}s)"
        f"{' (HIT THE ' + str(PASS_DEADLINE) + 's DEADLINE)' if timed_out else ''}"
        f" — by source {per_source or '{}'}, "
        f"started {dict(started)}, attempted {dict(attempted)}, "
        f"slowest {dict(slowest)}, reasons {reasons}")
    return updated
