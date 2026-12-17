"""Built In (builtin.com) source — owner's request 17 Dec 2026.

Shape measured from Railway on 17 Dec (plain HTTP 200, no bot wall, no proxy):
- Search: https://builtin.com/jobs/remote?search=<term>&daysSinceUpdated=1&page=N
  (or /jobs?... for a non-remote profile). 25 cards a page, server-rendered.
- Each card: <div id="job-card-<id>" data-id="job-card">, company in
  data-id="company-title", title link /job/<slug>/<id>, then icon-marked fields:
  fa-clock = posted label ("2 Hours Ago", "Reposted Yesterday"),
  fa-house-building = workplace ("Remote", "Hybrid", "In-Office",
  "Remote or Hybrid", "In-Office or Remote"), fa-location-dot = location
  ("Denver, CO, USA"), fa-sack-dollar = pay ("85K-100K Annually"),
  a fa-bolt "Easy Apply" badge, and "Top Skills" in the drop-down.
- The page's JSON-LD ItemList carries a short summary per job URL.
- The Apply button of a normal posting asks for name + email on Built In, then
  forwards to the employer. Easy Apply postings are applied to INSIDE Built In,
  which the owner refuses ("like easy apply"), so those cards are skipped.
  Every row is a board row: is_direct_apply False, like LinkedIn.
"""
from __future__ import annotations

import asyncio
import html as _html
import json
import logging
import re
import time
from datetime import datetime, timedelta, timezone
from typing import Optional
from urllib.parse import quote

import httpx

logger = logging.getLogger("scoutpilot.builtin")

BASE = "https://builtin.com"
PAGE_SIZE = 25
MAX_PAGES = 8                 # 200 jobs a term a day is far above what one title gets
TERMS_PER_PASS = 3            # per profile; the window rotates every pass
PAGE_PAUSE_S = 1.0            # polite: one request at a time, a second apart
HEADERS = {"User-Agent": "Mozilla/5.0", "Accept": "text/html"}

_CARD_SPLIT = re.compile(r'<div id="job-card-(\d+)" data-id="job-card"')
_TITLE = re.compile(r'data-id="job-card-title"[^>]*>([^<]+)</a>')
_HREF = re.compile(r'href="(/job/[^"]+/\d+)"[^>]*data-id="job-card-title"')
_COMPANY = re.compile(r'data-id="company-title"[^>]*>\s*<span>([^<]+)</span>')
_CLOCK = re.compile(r'fa-clock[^>]*></i>\s*([^<]+?)\s*</span>')
_SKILL = re.compile(r'<span class="fs-xs text-gray-04 mx-sm">([^<]+)</span>')


def _icon_value(card: str, icon: str) -> str:
    """Text of the first <span> after an icon (<i class="... fa-xxx ...">)."""
    m = re.search(icon + r'[^>]*></i>\s*</div>\s*(?:<div>)?\s*<span[^>]*>\s*([^<]+?)\s*</span>', card)
    return _html.unescape(m.group(1)).strip() if m else ""


def _multi_locations(card: str) -> list[str]:
    """Places from the 'N Locations' tooltip: data-bs-title holds escaped
    <div class='text-truncate'>Maryland, USA</div>... (seen 17 Dec)."""
    i = card.find("fa-location-dot")
    m = re.search(r'aria-label="Job locations"[^>]*?data-bs-title="([^"]*)"', card[i:] if i >= 0 else card)
    if not m:
        return []
    inner = _html.unescape(m.group(1))
    return [_html.unescape(p).strip() for p in re.findall(r"<div[^>]*>([^<]+)</div>", inner) if p.strip()]


def _summaries(page: str) -> dict[str, str]:
    """job URL -> summary, from the page's JSON-LD ItemList."""
    out: dict[str, str] = {}
    for block in re.findall(r'<script type="application/ld(?:\+|&#x2B;)json">(.*?)</script>', page, re.S):
        try:
            data = json.loads(block)
        except Exception:
            continue
        nodes = (data.get("@graph") or [data]) if isinstance(data, dict) else []
        for node in nodes:
            if isinstance(node, dict) and node.get("@type") == "ItemList":
                for it in node.get("itemListElement") or []:
                    if isinstance(it, dict) and it.get("url"):
                        out[it["url"]] = (it.get("description") or "").strip()
    return out


def posted_from_label(label: str, now: Optional[datetime] = None) -> str:
    """'2 Hours Ago' / 'Reposted Yesterday' / 'An Hour Ago' / '30+ Days Ago' -> ISO."""
    now = now or datetime.now(timezone.utc)
    s = re.sub(r"^reposted\s+", "", (label or "").strip(), flags=re.I).lower()
    s = re.sub(r"^(an|a)\s+", "1 ", s).replace("+", "")
    if s in ("today", "just now", "just posted", "new"):
        return now.isoformat()
    if s == "yesterday":
        return _date_only(now - timedelta(days=1))
    m = re.match(r"(\d+)\s*(minute|min|hour|hr|day|week|month)s?\s+ago", s)
    if not m:
        return ""
    n, unit = int(m.group(1)), m.group(2)
    delta = {"minute": timedelta(minutes=n), "min": timedelta(minutes=n),
             "hour": timedelta(hours=n), "hr": timedelta(hours=n),
             "day": timedelta(days=n), "week": timedelta(weeks=n),
             "month": timedelta(days=30 * n)}[unit]
    if unit in ("day", "week", "month"):
        return _date_only(now - delta)
    return (now - delta).isoformat()


def _date_only(d: datetime) -> str:
    """A day-granular label knows the DAY, not the hour. Stored the way Indeed's
    dates are (T00:00:00), the board ranks it with every other site's same-day
    posts. Stored as found-time minus 24h it sank ~13h below them (v2.57.3)."""
    return d.strftime("%Y-%m-%dT00:00:00")


def day_label_repair(posted_at: str, first_seen_at: str) -> Optional[str]:
    """Rows stored before v2.57.3 carry found-time minus N whole days. Return the
    date-only value for such a row, else None (hour labels stay precise)."""
    if not posted_at or "T00:00:00" in posted_at:
        return None
    try:
        p = datetime.fromisoformat(posted_at)
        f = datetime.fromisoformat(first_seen_at)
    except ValueError:
        return None
    gap = (f - p).total_seconds()
    days = round(gap / 86400)
    if days >= 1 and abs(gap - days * 86400) < 120:
        return _date_only(p)
    return None


def _salary(text: str) -> tuple[int, int]:
    """'85K-100K Annually' -> (85000, 100000). Hourly and other units -> (0, 0)."""
    if "annual" not in text.lower():
        return 0, 0
    vals = []
    for num, k in re.findall(r"(\d+(?:\.\d+)?)\s*([Kk]?)", text):
        v = float(num) * (1000 if k else 1)
        if v >= 1000:
            vals.append(int(v))
    if not vals:
        return 0, 0
    return vals[0], vals[-1]


def work_type_from_label(label: str, location: str, title: str, summary: str) -> tuple[str, bool]:
    """Built In's own workplace label is trusted when it is one thing. A mixed
    label ('Remote or Hybrid', 'In-Office or Remote') lets the employer's text
    decide, and is hybrid unless that text says remote; it is never called
    remote from the label alone."""
    from scraper import _detect_work_type
    lab = (label or "").strip().lower()
    if lab == "remote":
        return "remote", True
    if lab == "hybrid":
        return "hybrid", False
    if lab in ("in-office", "in office", "onsite", "on-site"):
        return "onsite", False
    wt = _detect_work_type({"title": title, "location": location, "description": summary})
    if "remote" in lab:
        return ("remote", True) if wt == "remote" else ("hybrid", False)
    return wt, wt == "remote"


def parse_page(page: str, profile_id: Optional[int] = None) -> tuple[list[dict], dict]:
    """Every non-Easy-Apply card on one search page -> job rows. Pure."""
    summaries = _summaries(page)
    parts = _CARD_SPLIT.split(page)          # [before, id1, body1, id2, body2, ...]
    stats = {"cards": 0, "easy_apply": 0, "unparsed": 0}
    rows: list[dict] = []
    for i in range(1, len(parts) - 1, 2):
        job_id, card = parts[i], parts[i + 1]
        stats["cards"] += 1
        if "Easy Apply" in card:
            stats["easy_apply"] += 1
            continue
        t = _TITLE.search(card)
        if not t:
            stats["unparsed"] += 1
            continue
        title = _html.unescape(t.group(1)).strip()
        h = _HREF.search(card)
        url = BASE + (h.group(1) if h else f"/job/x/{job_id}")
        c = _COMPANY.search(card)
        company = _html.unescape(c.group(1)).strip() if c else ""
        clock = _CLOCK.search(card)
        posted_label = _html.unescape(clock.group(1)).strip() if clock else ""
        workplace = _icon_value(card, "fa-house-building")
        location = _icon_value(card, "fa-location-dot")
        if re.fullmatch(r"\d+ Locations?", location):
            # "5 Locations": the places are in the tooltip next to it.
            places = _multi_locations(card)
            if places:
                location = "; ".join(places)
        pay = _icon_value(card, "fa-sack-dollar")
        level = _icon_value(card, "fa-trophy")
        skills = list(dict.fromkeys(_html.unescape(x).strip() for x in _SKILL.findall(card)))
        summary = summaries.get(url, "")
        desc = summary
        if skills:
            desc += (" " if desc else "") + "Top skills: " + ", ".join(skills) + "."
        if level:
            desc += f" Level: {level}."
        wt, is_remote = work_type_from_label(workplace, location, title, summary)
        smin, smax = _salary(pay)
        rows.append({
            "title": title, "company_name": company, "company_domain": "",
            "location": location, "is_remote": is_remote, "work_type": wt,
            "description": desc.strip() or f"{title} — {company}.",
            "salary_min": smin, "salary_max": smax,
            "source": "builtin", "source_url": url,
            # The Apply button asks for name + email on Built In first; there is
            # no employer link to reach without it.
            "direct_apply_url": "", "is_direct_apply": False,
            "posted_at": posted_from_label(posted_label),
            "search_profile_id": profile_id,
            "_posted_label": posted_label, "_workplace_label": workplace,
        })
    return rows, stats


def search_url(term: str, remote: bool, page: int, days: int = 1) -> str:
    path = "/jobs/remote" if remote else "/jobs"
    return f"{BASE}{path}?search={quote(term)}&daysSinceUpdated={days}&page={page}"


async def scrape_builtin(term: str, profile_id: Optional[int], remote: bool = True,
                         client: Optional[httpx.AsyncClient] = None, dry_run: bool = False,
                         max_pages: int = MAX_PAGES) -> dict:
    """One term, every page of the last day. Inserts unless dry_run. Never raises."""
    import database
    res = {"term": term, "pages": 0, "cards": 0, "easy_apply": 0, "unparsed": 0,
           "rows": 0, "inserted": 0, "status": "", "sample": []}
    own = client is None
    if own:
        client = httpx.AsyncClient(timeout=30, follow_redirects=True, headers=HEADERS)
    try:
        for page in range(1, max_pages + 1):
            r = await client.get(search_url(term, remote, page))
            res["status"] = r.status_code
            if r.status_code != 200:
                logger.warning(f"[BuiltIn] HTTP {r.status_code} for '{term}' p{page}")
                break
            res["pages"] += 1
            rows, st = parse_page(r.text, profile_id)
            for k in ("cards", "easy_apply", "unparsed"):
                res[k] += st[k]
            res["rows"] += len(rows)
            for row in rows:
                if dry_run:
                    if len(res["sample"]) < 40:
                        res["sample"].append({k: row[k] for k in (
                            "title", "company_name", "location", "work_type", "_workplace_label",
                            "posted_at", "_posted_label", "salary_min", "salary_max",
                            "source_url", "description")})
                    continue
                job = {k: v for k, v in row.items() if not k.startswith("_")}
                try:
                    if await database.insert_job(job):
                        res["inserted"] += 1
                except Exception as e:
                    logger.warning(f"[BuiltIn] insert failed: {e}")
            if st["cards"] < PAGE_SIZE:
                break
            await asyncio.sleep(PAGE_PAUSE_S)
    except Exception as e:
        res["status"] = f"error: {e}"
        logger.warning(f"[BuiltIn] '{term}': {e}")
    finally:
        if own:
            await client.aclose()
    return res


_ROTATION = {"cycle": 0}


def pick_terms(terms: list[str], cycle: int, n: int = TERMS_PER_PASS) -> list[str]:
    """Window of n terms that moves every pass, so every title is searched in turn."""
    if not terms:
        return []
    n = min(n, len(terms))
    start = ((cycle - 1) * n) % len(terms)
    return [terms[(start + i) % len(terms)] for i in range(n)]


async def builtin_pass(profiles: list[dict], remote_default: bool = True) -> dict:
    """One worker pass: a rotating window of terms per profile. Always reports."""
    from scraper import _build_profile_terms
    t0 = time.monotonic()
    _ROTATION["cycle"] += 1
    cycle = _ROTATION["cycle"]
    total = {"cycle": cycle, "terms": 0, "pages": 0, "cards": 0, "easy_apply": 0,
             "inserted": 0, "errors": 0}
    try:
        async with httpx.AsyncClient(timeout=30, follow_redirects=True, headers=HEADERS) as client:
            for profile in profiles:
                terms = _build_profile_terms(profile) or [profile["title"]]
                remote = bool(remote_default or profile.get("remote_only"))
                for term in pick_terms(terms, cycle):
                    r = await scrape_builtin(term, profile["id"], remote=remote, client=client)
                    total["terms"] += 1
                    for k in ("pages", "cards", "easy_apply", "inserted"):
                        total[k] += r[k]
                    if r["status"] != 200:
                        total["errors"] += 1
                    logger.info(f"[BuiltIn] '{term}': {r['pages']}p {r['cards']} cards, "
                                f"{r['easy_apply']} easy-apply skipped, +{r['inserted']} new "
                                f"(status {r['status']})")
                    await asyncio.sleep(PAGE_PAUSE_S)
    except Exception as e:
        total["errors"] += 1
        logger.error(f"[BuiltIn] pass crashed: {e}")
    total["seconds"] = round(time.monotonic() - t0, 1)
    logger.info(f"[BuiltIn] pass done {total}")
    return total


async def repair_stored_day_labels() -> int:
    """Boot repair (v2.57.3): Built In rows saved with a 'Yesterday'/'N Days Ago'
    label before the fix carry found-time minus whole days; store them date-only.
    Idempotent: a repaired row is already T00:00:00 and is skipped."""
    from database import get_db, _write_lock
    db = await get_db()
    try:
        cur = await db.execute(
            "SELECT id, posted_at, first_seen_at FROM jobs WHERE source = 'builtin'")
        rows = await cur.fetchall()
    finally:
        await db.close()
    fixes = [(v, r[0]) for r in rows
             if (v := day_label_repair(r[1] or "", r[2] or ""))]
    if fixes:
        async with _write_lock():
            db = await get_db()
            try:
                await db.executemany("UPDATE jobs SET posted_at = ? WHERE id = ?", fixes)
                await db.commit()
            finally:
                await db.close()
    logger.info(f"[BuiltIn] day-label repair: {len(fixes)} of {len(rows)} rows now date-only")
    return len(fixes)
