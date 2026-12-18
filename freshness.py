"""Freshness meter (v2.58.0): how many minutes after the employer posted a job
did ScoutPilot first see it, per source. The scoreboard for the owner's goal of
being among the first 20-30 applicants.

Only rows with a minute-precise posted time count. Date-only posts (stored
T00:00:00), missing or unreadable times, and posted times after the found time
are excluded and counted by reason, so the numbers never mix estimates with
measurements. Reviewed with Codex in COLLAB.md before it was built.
"""
from __future__ import annotations

import re
import statistics
from datetime import datetime, timezone
from typing import Iterable, Optional

BOOT_AT = datetime.now(timezone.utc)

BUCKETS_MIN = (5, 15, 30, 60, 120)

# Where a source's posted time comes from, when it is not the plain publish time.
ESTIMATE_NOTES = {
    "greenhouse": "first_published; falls back to updated_at when absent (an edit can look new)",
    "lever": "createdAt: when the posting was created, not when it went public",
    "builtin": "hour labels are precise to the hour; day labels are date-only and excluded",
    "workday": "postedOn is relative ('Posted 3 Days Ago'), converted to a time: an estimate",
}

# Sources whose stored posted time is our own scrape time (scraper.py
# scrape_governmentjobs): their lag is always ~0 and measures nothing.
SCRAPE_TIME_SOURCES = {"governmentjobs"}

# A found time a little before the posted time is clock skew between servers,
# not a job from the future.
_SKEW_SECONDS = 300


def _parse(ts: str) -> Optional[datetime]:
    if not ts:
        return None
    try:
        d = datetime.fromisoformat(ts.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    return d if d.tzinfo else d.replace(tzinfo=timezone.utc)


def lag_minutes(posted_at: str, first_seen_at: str) -> tuple[Optional[float], str]:
    """(minutes from posted to found, '') or (None, reason it is excluded)."""
    if not posted_at:
        return None, "no_posted"
    if "T00:00:00" in posted_at or re.fullmatch(r"\d{4}-\d{2}-\d{2}", posted_at.strip()):
        return None, "date_only"
    p, f = _parse(posted_at), _parse(first_seen_at)
    if p is None or f is None:
        return None, "unreadable"
    secs = (f - p).total_seconds()
    if secs < -_SKEW_SECONDS:
        return None, "future"
    return max(secs, 0.0) / 60.0, ""


def _pct(sorted_vals: list[float], q: float) -> float:
    i = min(len(sorted_vals) - 1, max(0, int(round(q * (len(sorted_vals) - 1)))))
    return round(sorted_vals[i], 1)


def _summary(lags: list[float], excluded: dict[str, int],
             late_after_min: Optional[float] = None) -> dict:
    out: dict = {"n": len(lags), "excluded": dict(excluded)}
    if late_after_min is not None:
        out["found_late"] = sum(1 for v in lags if v > late_after_min)
    if lags:
        s = sorted(lags)
        out["p50_min"] = round(statistics.median(s), 1)
        out["p90_min"] = _pct(s, 0.9)
        for b in BUCKETS_MIN:
            out[f"pct_le_{b}m"] = round(100.0 * sum(1 for v in s if v <= b) / len(s), 1)
    return out


def compute(rows: Iterable[tuple], since: Optional[datetime] = None,
            since_field: str = "found", late_after_min: Optional[float] = None) -> dict:
    """rows: (source, posted_at, first_seen_at, work_type). With `since`, rows whose
    found time (since_field='found') or posted time ('posted') is earlier are left
    out: the since-last-deploy view. late_after_min adds a found_late count."""
    per: dict[str, list[float]] = {}
    exc: dict[str, dict[str, int]] = {}
    remote_per = {}
    remote_excluded = {}
    remote: list[float] = []
    remote_exc: dict[str, int] = {}
    for source, posted_at, first_seen_at, work_type in rows:
        if since is not None:
            f = _parse((posted_at if since_field == "posted" else first_seen_at) or "")
            if f is None or f < since:
                continue
        src = source or "?"
        if src in SCRAPE_TIME_SOURCES:
            lag, why = None, "scrape_time_as_posted"
        else:
            lag, why = lag_minutes(posted_at or "", first_seen_at or "")
        if lag is None:
            exc.setdefault(src, {}).setdefault(why, 0)
            exc[src][why] += 1
            if work_type == "remote":
                reasons = remote_excluded.setdefault(src, {})
                reasons[why] = reasons.get(why, 0) + 1
                remote_exc[why] = remote_exc.get(why, 0) + 1
            continue
        per.setdefault(src, []).append(lag)
        if work_type == "remote":
            if src in ESTIMATE_NOTES:
                reasons = remote_excluded.setdefault(src, {})
                reasons["estimate"] = reasons.get("estimate", 0) + 1
            else:
                remote_per.setdefault(src, []).append(lag)
                remote.append(lag)
    sources = sorted(set(per) | set(exc))
    by_source = {s: _summary(per.get(s, []), exc.get(s, {}), late_after_min) for s in sources}
    for s, note in ESTIMATE_NOTES.items():
        if s in by_source:
            by_source[s]["estimate"] = note
    ordered = dict(sorted(by_source.items(),
                          key=lambda kv: (kv[1].get("p50_min", 1e9), -kv[1]["n"])))
    remote_sum = _summary(remote, remote_exc, late_after_min)
    remote_sum["note"] = ("measured sources only; " + ", ".join(sorted(ESTIMATE_NOTES))
                          + " are estimates and appear only in by_source")
    remote_by_source = {}
    for src in sorted(set(remote_per) | set(remote_excluded)):
        vals = remote_per.get(src, [])
        summary = _summary(vals, remote_excluded.get(src, {}), late_after_min)
        summary["within_15m"] = sum(v <= 15 for v in vals)
        summary["over_120m"] = sum(v > 120 for v in vals)
        remote_by_source[src] = summary
    return {"by_source": ordered, "remote_all_sources": remote_sum,
            "remote_by_source": remote_by_source}
