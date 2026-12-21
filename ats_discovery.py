"""
ATS auto-discovery — grow the company list automatically.

Reads URLs from jobs already in the database (from Indeed, LinkedIn, JobSpy,
and any existing source), matches them against known ATS URL patterns to
extract candidate slugs, dedupes against the current ``ats_companies.json``,
then verifies each new candidate against the live ATS API before adding it.

This is what makes ScoutPilot a self-growing job scraper — every new company
hiring through any of the 5 supported ATS platforms (Greenhouse, Lever, Ashby,
Workday, SmartRecruiters) eventually shows up here the moment they publish a
role to any other board we're already scraping.

Designed to be fully side-effect free on failure: if ANY step breaks, the
existing company list is left untouched.
"""
from __future__ import annotations

import asyncio
import json
import logging
import re
from typing import Optional

import httpx

from database import get_db
from config import settings
from ats_scraper import (COMPANIES_FILE, load_companies, load_companies_merged,
                          save_companies, HTTP_HEADERS, no_cookie_jar)

logger = logging.getLogger("scoutpilot.ats.discovery")


# ─────────────────────────────────────────────────────────────────────────────
# Company-name-based slug fuzzing
#
# Why this exists: most jobs we scrape come from Indeed and LinkedIn, which
# return URLs like ``indeed.com/viewjob?jk=...`` and
# ``linkedin.com/jobs/view/12345`` that contain zero ATS slug info. To catch
# ATS companies behind those sources we have to work from the company_name
# field alone — generate plausible slug variants and probe each ATS API.
# ─────────────────────────────────────────────────────────────────────────────

_NAME_SUFFIX_RE = re.compile(
    r"\b(inc|llc|ltd|limited|corp|corporation|company|co|group|holdings?|labs?|"
    r"technologies|technology|tech|systems|solutions|software|services|"
    r"international|plc|the)\b",
    re.I,
)

# Slug fragments too generic to bother probing standalone
_GENERIC_SOLO_WORDS = {
    "and", "or", "the", "of", "for", "with", "at", "in", "on", "by",
    "to", "from", "as", "a", "an",
}


def slug_variants_from_name(company_name: str) -> list[str]:
    """Generate plausible ATS slug variants for a company name.

    Returns at most ~5 variants ordered by likelihood. Empty list if nothing
    reasonable can be derived.
    """
    if not company_name:
        return []
    name = company_name.strip()
    name = re.sub(r"[,.;:!?]+$", "", name)
    clean = name.replace("&", " and ").replace("/", " ").replace("+", " ")
    clean = _NAME_SUFFIX_RE.sub(" ", clean)
    clean = re.sub(r"[^\w\s-]", " ", clean)
    clean = re.sub(r"\s+", " ", clean).strip().lower()
    words = [w for w in clean.split() if w and w not in _GENERIC_SOLO_WORDS]
    if not words:
        return []

    out: list[str] = []
    concat = "".join(words)
    dashed = "-".join(words)
    first = words[0]
    first_two = (words[0] + words[1]) if len(words) >= 2 else ""
    caps = "".join(w.capitalize() for w in words)

    for v in (concat, dashed, first_two, first, caps):
        if v and 2 <= len(v) <= 40 and v not in out:
            out.append(v)
    return out


# Persisted cache of (ats, normalized_company_name) we've already probed
# and come up empty on, so we don't re-waste calls every pass.
_CHECK_CACHE_FILE = COMPANIES_FILE.parent / "discovery_checked.json"


def _normalize_name(name: str) -> str:
    return re.sub(r"[^a-z0-9]", "", (name or "").lower())


def _load_check_cache() -> set[tuple[str, str]]:
    try:
        if _CHECK_CACHE_FILE.exists():
            data = json.loads(_CHECK_CACHE_FILE.read_text())
            return {tuple(x) for x in data if isinstance(x, list) and len(x) == 2}
    except Exception as e:
        logger.warning(f"[Discovery] couldn't load check cache: {e}")
    return set()


def _save_check_cache(cache: set[tuple[str, str]]) -> None:
    try:
        _CHECK_CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
        _CHECK_CACHE_FILE.write_text(json.dumps([list(t) for t in cache]))
    except Exception as e:
        logger.warning(f"[Discovery] couldn't save check cache: {e}")


# Fuzzy-match helper for name verification (uses rapidfuzz which is already
# a dependency for the existing dedup logic).
try:
    from rapidfuzz import fuzz as _fuzz
    def _name_match_score(a: str, b: str) -> int:
        if not a or not b:
            return 0
        return int(_fuzz.token_set_ratio(a.lower(), b.lower()))
except Exception:
    def _name_match_score(a: str, b: str) -> int:
        # Fall back to a simple substring heuristic
        if not a or not b:
            return 0
        a, b = a.lower(), b.lower()
        return 100 if (a in b or b in a) else 0


_NAME_MATCH_THRESHOLD = 70


# ─────────────────────────────────────────────────────────────────────────────
# URL pattern extractors
# Each returns either None or a candidate dict ready for verification.
# ─────────────────────────────────────────────────────────────────────────────

# Greenhouse: multiple URL shapes observed in the wild
#   https://boards.greenhouse.io/{slug}/jobs/{id}
#   https://boards.greenhouse.io/embed/job_app?for={slug}&token=...
#   https://job-boards.greenhouse.io/{slug}/jobs/...
#   https://{slug}.greenhouse.io/...
#   https://boards.eu.greenhouse.io/{slug}/jobs/...
_GREENHOUSE_PATTERNS = [
    re.compile(r"https?://boards(?:\.eu)?\.greenhouse\.io/([a-z0-9][a-z0-9_-]+)/", re.I),
    re.compile(r"https?://job-boards\.greenhouse\.io/([a-z0-9][a-z0-9_-]+)/", re.I),
    re.compile(r"https?://boards\.greenhouse\.io/embed/job_app\?.*?for=([a-z0-9][a-z0-9_-]+)", re.I),
    re.compile(r"https?://([a-z0-9][a-z0-9_-]+)\.greenhouse\.io/", re.I),
]

_GREENHOUSE_IGNORE_SLUGS = {"embed", "job_app", "boards", "job-boards", "www", "api", "eu"}


def extract_greenhouse(url: str) -> Optional[str]:
    if not url:
        return None
    for pat in _GREENHOUSE_PATTERNS:
        m = pat.search(url)
        if m:
            slug = m.group(1).lower()
            if slug not in _GREENHOUSE_IGNORE_SLUGS and len(slug) >= 2:
                return slug
    return None


# Lever: https://jobs.lever.co/{slug}/{uuid} or https://jobs.eu.lever.co/{slug}/...
_LEVER_PAT = re.compile(r"https?://jobs(?:\.eu)?\.lever\.co/([a-z0-9][a-z0-9_-]+)", re.I)


def extract_lever(url: str) -> Optional[str]:
    if not url:
        return None
    m = _LEVER_PAT.search(url)
    if m:
        return m.group(1).lower()
    return None


# Ashby: https://jobs.ashbyhq.com/{slug}/{id} or https://{slug}.ashbyhq.com/...
_ASHBY_PATTERNS = [
    re.compile(r"https?://jobs\.ashbyhq\.com/([a-z0-9][a-z0-9_.-]+)", re.I),
    re.compile(r"https?://([a-z0-9][a-z0-9_-]+)\.ashbyhq\.com/", re.I),
]


def extract_ashby(url: str) -> Optional[str]:
    if not url:
        return None
    for pat in _ASHBY_PATTERNS:
        m = pat.search(url)
        if m:
            slug = m.group(1).lower()
            if slug not in ("www", "api", "jobs"):
                return slug
    return None


# Workday: https://{tenant}.wd{N}.myworkdayjobs.com/en-US/{site}/job/...
#          https://{tenant}.wd{N}.myworkdayjobs.com/wday/cxs/{tenant}/{site}/...
#          https://{tenant}.myworkdayjobs.com/en-US/{site}/...  (no wd prefix)
_WORKDAY_PAT_FULL = re.compile(
    r"https?://([a-z0-9-]+)\.(wd\d+)\.myworkdayjobs\.com/(?:en-US/)?([A-Za-z0-9_.-]+)/",
    re.I,
)
_WORKDAY_PAT_NOWD = re.compile(
    r"https?://([a-z0-9-]+)\.myworkdayjobs\.com/(?:en-US/)?([A-Za-z0-9_.-]+)/",
    re.I,
)


def extract_workday(url: str) -> Optional[dict]:
    """Return {tenant, wd, site} dict or None."""
    if not url:
        return None
    m = _WORKDAY_PAT_FULL.search(url)
    if m:
        return {
            "tenant": m.group(1).lower(),
            "wd": m.group(2).lower(),
            "site": m.group(3),
        }
    m = _WORKDAY_PAT_NOWD.search(url)
    if m:
        # No wd# in URL — we'll need to probe wd1..wd12 to find it
        return {
            "tenant": m.group(1).lower(),
            "wd": None,
            "site": m.group(2),
        }
    return None


# SmartRecruiters: https://jobs.smartrecruiters.com/{slug}/{posting-id}
#                  https://careers.smartrecruiters.com/{slug}/...
_SMARTRECRUITERS_PAT = re.compile(
    r"https?://(?:jobs|careers)\.smartrecruiters\.com/([A-Za-z0-9_-]+)", re.I
)


def extract_smartrecruiters(url: str) -> Optional[str]:
    if not url:
        return None
    m = _SMARTRECRUITERS_PAT.search(url)
    if m:
        slug = m.group(1)
        if slug.lower() not in ("www", "api", "oneclick-ui"):
            return slug
    return None


# ─────────────────────────────────────────────────────────────────────────────
# Slug extraction across all ATS — returns list of (ats, candidate_dict)
# ─────────────────────────────────────────────────────────────────────────────

# Platforms fronted by Cloudflare: probe them slowly and through the proxy.
_CLOUDFLARE_ATS = {"workable", "recruitee", "breezy"}
from ats_more import (PLATFORMS as _MORE_PLATFORMS, NAME_FUZZ_PLATFORMS as _MORE_NAME_FUZZ,
                      verify as _more_verify)

_WORKABLE_PATTERNS = [
    re.compile(r"https?://apply\.workable\.com/([a-z0-9][a-z0-9_-]+)", re.I),
    re.compile(r"https?://([a-z0-9][a-z0-9_-]+)\.workable\.com", re.I),
]
_WORKABLE_IGNORE = {"www", "api", "apply", "jobs", "help", "account"}


def extract_workable(url: str) -> Optional[str]:
    """Pull a Workable account slug out of a job URL."""
    for pat in _WORKABLE_PATTERNS:
        m = pat.search(url or "")
        if m:
            slug = m.group(1).lower()
            if slug not in _WORKABLE_IGNORE:
                return slug
    return None


_RECRUITEE_PAT = re.compile(
    r"https?://([a-z0-9][a-z0-9_-]+)\.recruitee\.com", re.I)
_RECRUITEE_IGNORE = {"www", "api", "jobs"}


def extract_recruitee(url: str) -> Optional[str]:
    """Pull a Recruitee company slug out of a job URL."""
    m = _RECRUITEE_PAT.search(url or "")
    if m:
        slug = m.group(1).lower()
        if slug not in _RECRUITEE_IGNORE:
            return slug
    return None


_BREEZY_PAT = re.compile(r"https?://([a-z0-9][a-z0-9_-]+)\.breezy\.hr", re.I)
_BREEZY_IGNORE = {"www", "api", "app"}


def extract_breezy(url: str) -> Optional[str]:
    """Pull a Breezy HR company slug out of a job URL."""
    m = _BREEZY_PAT.search(url or "")
    if m:
        slug = m.group(1).lower()
        if slug not in _BREEZY_IGNORE:
            return slug
    return None


# ── v2.43.0 platforms (ats_more.py) ────────────────────────────────────────
_UKG_PAT = re.compile(r"https?://(recruiting2?\.ultipro\.com)/([A-Za-z0-9]+)/JobBoard/([0-9a-fA-F-]{36})", re.I)
_ORACLE_PAT = re.compile(r"https?://([a-z0-9.-]+\.oraclecloud\.com)/hcmUI/CandidateExperience/[a-z-]+/sites/([A-Za-z0-9_]+)", re.I)
_ADP_PAT = re.compile(r"https?://(workforcenow(?:\.cloud)?\.adp\.com)/mascsr/default/mdf/recruitment/recruitment\.html\?([^#\s\"']*)", re.I)
_RIPPLING_PAT = re.compile(r"https?://ats\.rippling\.com/([a-z0-9][a-z0-9_-]+)/jobs", re.I)
_BAMBOO_PAT = re.compile(r"https?://([a-z0-9][a-z0-9_-]+)\.bamboohr\.com/careers", re.I)
_JOBVITE_PAT = re.compile(r"https?://jobs\.jobvite\.com/([a-z0-9][a-z0-9_-]+)/(?:job|jobs)\b", re.I)
_ICIMS_PAT = re.compile(r"https?://([a-z0-9][a-z0-9.-]+\.icims\.com)/jobs\b", re.I)
_JAZZ_PAT = re.compile(r"https?://([a-z0-9][a-z0-9-]+)\.applytojob\.com/apply", re.I)
_ICIMS_IGNORE = {"www.icims.com", "social.icims.com", "careers.icims.com", "media.icims.com"}


def extract_more(url: str) -> list[tuple[str, dict]]:
    """Candidates for the ats_more platforms. slug/tenant/site follow the
    column reuse documented in ats_more.py."""
    out: list[tuple[str, dict]] = []
    u = url or ""
    if (m := _UKG_PAT.search(u)):
        out.append(("ukg", {"slug": m.group(2), "tenant": m.group(1).lower(), "site": m.group(3).lower()}))
    if (m := _ORACLE_PAT.search(u)):
        host, site = m.group(1).lower(), m.group(2)
        out.append(("oracle", {"slug": f"{host}/{site}", "tenant": host, "site": site}))
    if (m := _ADP_PAT.search(u)):
        q = dict(p.split("=", 1) for p in m.group(2).split("&") if "=" in p)
        cid = (q.get("cid") or "").lower()
        if re.fullmatch(r"[0-9a-f-]{36}", cid):
            out.append(("adp", {"slug": cid, "tenant": m.group(1).lower(),
                                "site": q.get("ccId") or "19000101_000001"}))
    if (m := _RIPPLING_PAT.search(u)):
        out.append(("rippling", {"slug": m.group(1).lower()}))
    if (m := _BAMBOO_PAT.search(u)) and m.group(1).lower() not in ("www", "app", "api"):
        out.append(("bamboohr", {"slug": m.group(1).lower()}))
    if (m := _JOBVITE_PAT.search(u)):
        out.append(("jobvite", {"slug": m.group(1).lower()}))
    if (m := _ICIMS_PAT.search(u)) and m.group(1).lower() not in _ICIMS_IGNORE:
        out.append(("icims", {"slug": m.group(1).lower()}))
    if (m := _JAZZ_PAT.search(u)) and m.group(1).lower() not in ("www", "app", "api"):
        out.append(("jazzhr", {"slug": m.group(1).lower()}))
    return out


def extract_candidates_from_url(url: str) -> list[tuple[str, dict]]:
    """Given a job URL, return [(ats, candidate)] for any matches."""
    if not url:
        return []
    out: list[tuple[str, dict]] = []
    out.extend(extract_more(url))

    if (s := extract_greenhouse(url)):
        out.append(("greenhouse", {"slug": s}))
    if (s := extract_lever(url)):
        out.append(("lever", {"slug": s}))
    if (s := extract_ashby(url)):
        out.append(("ashby", {"slug": s}))
    if (wd := extract_workday(url)):
        out.append(("workday", wd))
    if (s := extract_smartrecruiters(url)):
        out.append(("smartrecruiters", {"slug": s}))
    if (s := extract_workable(url)):
        out.append(("workable", {"slug": s}))
    if (s := extract_recruitee(url)):
        out.append(("recruitee", {"slug": s}))
    if (s := extract_breezy(url)):
        out.append(("breezy", {"slug": s}))

    return out


# ─────────────────────────────────────────────────────────────────────────────
# Per-platform live verification
# ─────────────────────────────────────────────────────────────────────────────

async def _verify_greenhouse(client: httpx.AsyncClient, slug: str) -> bool:
    try:
        r = await client.get(f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs")
        if r.status_code != 200:
            return False
        d = r.json()
        return isinstance(d, dict) and len(d.get("jobs", [])) > 0
    except Exception:
        return False


async def _verify_lever(client: httpx.AsyncClient, slug: str) -> bool:
    try:
        r = await client.get(f"https://api.lever.co/v0/postings/{slug}?mode=json")
        if r.status_code != 200:
            return False
        d = r.json()
        return isinstance(d, list) and len(d) > 0
    except Exception:
        return False


async def _verify_ashby(client: httpx.AsyncClient, slug: str) -> bool:
    try:
        r = await client.get(f"https://api.ashbyhq.com/posting-api/job-board/{slug}")
        if r.status_code != 200:
            return False
        d = r.json()
        return isinstance(d, dict) and len(d.get("jobs", [])) > 0
    except Exception:
        return False


# Ordered by how many roster tenants live on each (729 rows, 24 Sep).
_WD_VARIANTS = ["wd1", "wd5", "wd12", "wd3", "wd108", "wd501", "wd503", "wd504",
                "wd2", "wd103", "wd10", "wd101"]

# Board names, most common first, from the same 729 rows ({t} = tenant). The
# CxS path is case-insensitive (abbottcareers == AbbottCareers, measured).
_WD_SITE_GUESSES = ["External", "{t}", "{t}careers", "Careers", "{t}_careers",
                    "Search", "External_Careers", "jobs", "External_Career_Site",
                    "{t}external", "{t}jobs", "{t}_external", "Global", "{t}_jobs",
                    "{t}-careers", "ExternalCareers", "{t}_External_Careers"]


async def _find_workday_site(client: httpx.AsyncClient, tenant: str) -> Optional[dict]:
    """Name-fuzzed tenants arrive with no wd and no board name. Measured from
    Railway 24 Sep: a wrong board on the tenant's REAL host answers 404, while a
    wrong host or unknown tenant answers 422. So find the host first (any
    non-422), then try the common board names on that host only.
    Before this, the candidate was sent as site=None and every probe hit
    /None/jobs, so no name-fuzzed Workday tenant ever joined the roster."""
    body = {"appliedFacets": {}, "limit": 1, "offset": 0, "searchText": ""}
    host = None
    for wd in _WD_VARIANTS:
        try:
            r = await client.post(
                f"https://{tenant}.{wd}.myworkdayjobs.com/wday/cxs/{tenant}/External/jobs",
                json=body, timeout=15)
        except Exception:
            continue
        if r.status_code == 200 and (r.json().get("total") or 0) > 0:
            return {"tenant": tenant, "wd": wd, "site": "External", "total": r.json()["total"]}
        if r.status_code in (200, 404):
            host = wd
            break
    if not host:
        return None
    # robots.txt names the boards exactly (Disney "disneycareer", CVS
    # "CVS_Health_Careers", Home Depot "CareerDepot" only as a Disallow line),
    # so read it before guessing. Private/agency boards are skipped.
    listed: list = []
    try:
        rb = await client.get(f"https://{tenant}.{host}.myworkdayjobs.com/robots.txt", timeout=15)
        if rb.status_code == 200:
            # Sitemap/Allow boards are the public ones; a Disallow board
            # (Disney "disneycareerdc") is only tried when nothing is public
            # (Home Depot lists "CareerDepot" only as Disallow).
            public, hidden = [], []
            for m in re.finditer(r"(?:myworkdayjobs\.com|^(Allow|Disallow):\s*)/([A-Za-z0-9_.-]+)/",
                                 rb.text, re.M):
                name = m.group(2)
                if re.search(r"refreshfacet|nonpublic|private|agency|equest|intern_conversion|internal",
                             name, re.I):
                    continue
                (hidden if m.group(1) == "Disallow" else public).append(name)
            listed = list(dict.fromkeys(public)) or list(dict.fromkeys(hidden))
    except Exception:
        pass
    best = None
    for site in listed[:6]:
        try:
            r = await client.post(
                f"https://{tenant}.{host}.myworkdayjobs.com/wday/cxs/{tenant}/{site}/jobs",
                json=body, timeout=15)
        except Exception:
            continue
        total = (r.json().get("total") or 0) if r.status_code == 200 else 0
        if total and (not best or total > best["total"]):
            best = {"tenant": tenant, "wd": host, "site": site, "total": total}
    if best:
        return best
    for g in _WD_SITE_GUESSES[1:]:
        site = g.replace("{t}", tenant)
        try:
            r = await client.post(
                f"https://{tenant}.{host}.myworkdayjobs.com/wday/cxs/{tenant}/{site}/jobs",
                json=body, timeout=15)
        except Exception:
            continue
        if r.status_code == 200 and (r.json().get("total") or 0) > 0:
            return {"tenant": tenant, "wd": host, "site": site, "total": r.json()["total"]}
    logger.info(f"[Discovery] workday tenant {tenant} on {host} but no board name matched")
    return None


async def _verify_workday(client: httpx.AsyncClient, cand: dict) -> Optional[dict]:
    """Returns filled-in {tenant, wd, site, total} or None.

    If ``wd`` is None in the input, probes all known wd# subdomains to find
    the one that responds. If ``site`` is None too, _find_workday_site learns it.
    """
    tenant = cand["tenant"]
    site = cand["site"]
    if not site:
        return await _find_workday_site(client, tenant)
    wds = [cand["wd"]] if cand.get("wd") else _WD_VARIANTS

    for wd in wds:
        try:
            url = f"https://{tenant}.{wd}.myworkdayjobs.com/wday/cxs/{tenant}/{site}/jobs"
            r = await client.post(
                url,
                json={"appliedFacets": {}, "limit": 1, "offset": 0, "searchText": ""},
                timeout=15,
            )
            if r.status_code == 200:
                total = r.json().get("total", 0)
                if total > 0:
                    return {"tenant": tenant, "wd": wd, "site": site, "total": total}
        except Exception:
            continue
    return None


async def _verify_workable(client: httpx.AsyncClient, slug: str) -> bool:
    """A Workable board exists if the v3 POST returns a jobs envelope.

    429 is treated as 'unknown, do not blacklist' — Workable rate-limits hard
    (observed retry-after of 24h), and a throttled probe says nothing about
    whether the board is real.
    """
    try:
        # Widget API: the v3 POST answers 429 to every Railway request (24 Sep),
        # which kept the Workable roster frozen at 50.
        r = await client.get(
            f"https://apply.workable.com/api/v1/widget/accounts/{slug}")
        if r.status_code != 200:
            return False
        data = r.json()
        return isinstance(data, dict) and bool(data.get("jobs"))
    except Exception:
        return False


async def _verify_recruitee(client: httpx.AsyncClient, slug: str) -> bool:
    """A Recruitee board exists if the public offers endpoint returns offers."""
    try:
        r = await client.get(f"https://{slug}.recruitee.com/api/offers/")
        if r.status_code != 200:
            return False
        return bool((r.json() or {}).get("offers"))
    except Exception:
        return False


async def _verify_breezy(client: httpx.AsyncClient, slug: str) -> bool:
    """A Breezy board exists if the public /json endpoint returns a job list."""
    try:
        r = await client.get(f"https://{slug}.breezy.hr/json")
        if r.status_code != 200:
            return False
        data = r.json()
        return isinstance(data, list) and len(data) > 0
    except Exception:
        return False


async def _verify_smartrecruiters(client: httpx.AsyncClient, slug: str) -> bool:
    try:
        r = await client.get(
            f"https://api.smartrecruiters.com/v1/companies/{slug}/postings?limit=1"
        )
        if r.status_code != 200:
            return False
        d = r.json()
        return d.get("totalFound", 0) > 0
    except Exception:
        return False


# Name-verifying variants: fetch the board's official name (when available)
# and fuzzy-match it against the expected company name. Protects us from
# false positives like slug="capital" matching a random startup when the real
# company is "Capital One".

async def _verify_greenhouse_with_name(
    client: httpx.AsyncClient, slug: str, expected_name: str
) -> Optional[str]:
    try:
        r = await client.get(f"https://boards-api.greenhouse.io/v1/boards/{slug}")
        if r.status_code != 200:
            return None
        d = r.json()
        board_name = (d.get("name") or "").strip()
        if not board_name:
            return None
        if _name_match_score(board_name, expected_name) < _NAME_MATCH_THRESHOLD:
            return None
        # Also require at least one job
        r2 = await client.get(
            f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs"
        )
        if r2.status_code != 200:
            return None
        if len(r2.json().get("jobs", [])) < 1:
            return None
        return board_name
    except Exception:
        return None


async def _verify_smartrecruiters_with_name(
    client: httpx.AsyncClient, slug: str, expected_name: str
) -> Optional[str]:
    try:
        r = await client.get(
            f"https://api.smartrecruiters.com/v1/companies/{slug}/postings?limit=1"
        )
        if r.status_code != 200:
            return None
        d = r.json()
        content = d.get("content") or []
        if not content:
            return None
        board_name = (content[0].get("company") or {}).get("name", "")
        if not board_name:
            return None
        if _name_match_score(board_name, expected_name) < _NAME_MATCH_THRESHOLD:
            return None
        return board_name
    except Exception:
        return None


# ─────────────────────────────────────────────────────────────────────────────
# Main discovery run
# ─────────────────────────────────────────────────────────────────────────────

# How many recent jobs to scan each discovery pass
JOBS_SCAN_LIMIT = 3000

# Hard cap on new companies added in a single pass (safety net)
MAX_NEW_PER_PASS = 250


# ─────────────────────────────────────────────────────────────────────────────
# "Second link" resolver — fetch Indeed/LinkedIn pages and pull the real
# ATS URL out of the rendered HTML.
#
# Most jobs we scrape come from Indeed/LinkedIn, whose URLs contain no ATS
# slug. But the rendered job page HTML *does* — it includes the
# "Apply on company site" href, Indeed's data-indeed-apply-joburl attribute,
# or LinkedIn's companyApplyUrl inside a JSON blob. We fetch the page once,
# scan the HTML for any known ATS URL pattern, and feed whatever we find
# back into the regular URL extractor.
# ─────────────────────────────────────────────────────────────────────────────

# Broad regex that catches ANY occurrence of the 5 supported ATS domains
# anywhere in a blob of text/HTML (href, JSON, data-attrs — we don't care).
_ATS_URL_IN_HTML = re.compile(
    r"""https?://
        (?:
            (?:boards(?:\.eu)?|job-boards)\.greenhouse\.io/[a-z0-9_\-]+
            | [a-z0-9_\-]+\.greenhouse\.io
            | jobs(?:\.eu)?\.lever\.co/[a-z0-9_\-]+
            | jobs\.ashbyhq\.com/[a-z0-9_.\-]+
            | [a-z0-9_\-]+\.ashbyhq\.com
            | [a-z0-9\-]+\.wd\d+\.myworkdayjobs\.com/(?:en-US/)?[A-Za-z0-9_.\-]+
            | (?:jobs|careers)\.smartrecruiters\.com/[A-Za-z0-9_\-]+
        )
    """,
    re.I | re.VERBOSE,
)

# Browser-ish headers to squeeze past light bot checks
_HTML_FETCH_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Upgrade-Insecure-Requests": "1",
}

# Per-pass cap on how many pages we fetch (this is where the real cost is)
MAX_HTML_FETCHES_PER_PASS = 200

# Which source URLs are worth fetching (domains that don't expose the ATS
# URL in their API responses, so we only learn it from the rendered page)
_HTML_FETCH_HOSTS = (
    "indeed.com",
    "linkedin.com",
    "simplyhired.com",
    "glassdoor.com",
    "ziprecruiter.com",
    "careerbuilder.com",
    "monster.com",
    "dice.com",
    "themuse.com",
    "builtin.com",
    "wellfound.com",
)


def _is_fetch_candidate(url: str) -> bool:
    if not url:
        return False
    url_low = url.lower()
    return any(host in url_low for host in _HTML_FETCH_HOSTS)


async def _fetch_page_and_extract_ats(
    client: httpx.AsyncClient, url: str
) -> list[str]:
    """Fetch a Indeed/LinkedIn-style page and return any ATS URLs found in
    the HTML body. Failures return an empty list silently."""
    try:
        r = await client.get(url, headers=_HTML_FETCH_HEADERS, timeout=12)
        if r.status_code >= 400:
            return []
        text = r.text or ""
        if not text:
            return []
        # Cap scanned text length for perf (some pages are megs of minified JS)
        if len(text) > 500_000:
            text = text[:500_000]
        matches = _ATS_URL_IN_HTML.findall(text)
        # Some matches come back as partial groups when the regex has
        # alternation branches; normalize by re-running a finditer and
        # pulling full matches.
        full = []
        for m in _ATS_URL_IN_HTML.finditer(text):
            full.append(m.group(0))
        # Dedupe while preserving order
        seen = set()
        uniq = []
        for u in full:
            if u not in seen:
                seen.add(u)
                uniq.append(u)
        return uniq
    except Exception:
        return []


async def _load_recent_jobs(limit: int = JOBS_SCAN_LIMIT) -> list[dict]:
    """Read recent job rows from the DB with the fields discovery cares about."""
    out: list[dict] = []
    try:
        db = await get_db()
        try:
            async with db.execute(
                """SELECT company_name, direct_apply_url, source_url, source
                   FROM jobs
                   ORDER BY first_seen_at DESC
                   LIMIT ?""",
                (limit,),
            ) as cur:
                async for row in cur:
                    out.append({
                        "company_name": row["company_name"] or "",
                        "direct_apply_url": row["direct_apply_url"] or "",
                        "source_url": row["source_url"] or "",
                        "source": row["source"] or "",
                    })
        finally:
            await db.close()
    except Exception as e:
        logger.warning(f"[Discovery] failed reading jobs: {e}")
    return out


def _dedupe_key(entry: dict) -> tuple[str, str]:
    """Canonical dedupe key for an ats company entry."""
    ats = entry.get("ats") or ""
    if ats == "workday":
        return ("workday", f"{entry.get('tenant')}::{entry.get('site')}")
    return (ats, (entry.get("slug") or "").lower())


async def _verify_candidate(
    client: httpx.AsyncClient, cand: dict
) -> Optional[dict]:
    """Verify one candidate against its ATS API. Returns the final
    companies.json entry on success, or None on failure.

    For Greenhouse and SmartRecruiters we also verify the board's official
    name fuzzy-matches the expected company name, to guard against false
    positives when fuzzing from names like 'Capital' that might collide with
    a random smaller company.
    """
    ats = cand["ats"]
    expected_name = (cand.get("name_hint") or "").strip()
    require_name_match = bool(cand.get("strict_name"))  # set by name-fuzz path

    # v2.66.0 (Codex review): a platform the breaker is resting gets no probes
    # from discovery either; Rippling was still being probed during its rest.
    from ats_scraper import platform_resting
    if platform_resting(ats):
        return None

    try:
        if ats == "greenhouse":
            slug = cand["slug"]
            if require_name_match and expected_name:
                matched = await _verify_greenhouse_with_name(client, slug, expected_name)
                if not matched:
                    return None
                return {"name": expected_name, "slug": slug, "ats": "greenhouse"}
            if await _verify_greenhouse(client, slug):
                return {"name": expected_name or slug, "slug": slug, "ats": "greenhouse"}

        elif ats == "lever":
            slug = cand["slug"]
            if await _verify_lever(client, slug):
                return {"name": expected_name or slug, "slug": slug, "ats": "lever"}

        elif ats == "ashby":
            slug = cand["slug"]
            if await _verify_ashby(client, slug):
                return {"name": expected_name or slug, "slug": slug, "ats": "ashby"}

        elif ats == "workday":
            result = await _verify_workday(client, cand)
            if result:
                return {
                    "name": expected_name or result["tenant"],
                    "slug": result["tenant"],
                    "ats": "workday",
                    "tenant": result["tenant"],
                    "wd": result["wd"],
                    "site": result["site"],
                }

        elif ats == "smartrecruiters":
            slug = cand["slug"]
            if require_name_match and expected_name:
                matched = await _verify_smartrecruiters_with_name(client, slug, expected_name)
                if not matched:
                    return None
                return {"name": expected_name, "slug": slug, "ats": "smartrecruiters"}
            if await _verify_smartrecruiters(client, slug):
                return {"name": expected_name or slug, "slug": slug, "ats": "smartrecruiters"}

        elif ats == "workable":
            slug = cand["slug"]
            if await _verify_workable(client, slug):
                return {"name": expected_name or slug, "slug": slug, "ats": "workable"}

        elif ats == "recruitee":
            slug = cand["slug"]
            if await _verify_recruitee(client, slug):
                return {"name": expected_name or slug, "slug": slug, "ats": "recruitee"}

        elif ats == "breezy":
            slug = cand["slug"]
            if await _verify_breezy(client, slug):
                return {"name": expected_name or slug, "slug": slug, "ats": "breezy"}

        elif ats in _MORE_PLATFORMS:
            entry = {"ats": ats, "slug": cand["slug"], "tenant": cand.get("tenant", ""),
                     "site": cand.get("site", ""), "name": expected_name or cand["slug"]}
            if await _more_verify(client, entry):
                return entry

    except Exception as e:
        logger.debug(f"[Discovery] verify {ats} failed: {e}")
    return None


async def discover_new_ats_companies() -> dict:
    """Run one discovery pass. Three parallel paths:

      1. URL extraction — for jobs whose source URL already contains an ATS
         slug (RSS feeds, direct ATS sources).
      2. HTML fetch ("second link") — for Indeed/LinkedIn/Glassdoor/etc jobs,
         fetch the rendered page and extract any ATS URL that appears in the
         HTML (apply button href, data attributes, JSON blobs).
      3. Company-name fuzzing — generate plausible slug variants from the
         company_name field and probe each ATS API, with fuzzy board-name
         verification on Greenhouse/SmartRecruiters to reject false positives.

    All three feed into the same verification + persistence pipeline.
    Returns stats dict.
    """
    stats = {
        "jobs_scanned": 0,
        "url_candidates": 0,
        "html_fetched": 0,
        "html_candidates": 0,
        "name_variants_tried": 0,
        "already_known": 0,
        "verified_new": 0,
        "failed_verify": 0,
        "added": [],
        "errors": [],
    }

    try:
        jobs = await _load_recent_jobs()
        stats["jobs_scanned"] = len(jobs)
        if not jobs:
            return stats

        # Merged (file + DB) so we never re-verify a company the bot already
        # found on a previous pass — those live in the DB, not the file.
        existing = await load_companies_merged()
        existing_keys: set[tuple[str, str]] = {_dedupe_key(e) for e in existing}
        check_cache = _load_check_cache()

        # Collected candidates: keyed by dedupe_key, holding the richest info
        candidates: dict[tuple[str, str], dict] = {}

        def _offer(cand: dict, name_hint: str = "", strict_name: bool = False):
            """Add a candidate if not already known or already collected."""
            cand.setdefault("ats", cand.get("ats"))
            if name_hint and not cand.get("name_hint"):
                cand["name_hint"] = name_hint
            if strict_name:
                cand["strict_name"] = True
            key = _dedupe_key({"ats": cand["ats"], **cand})
            if key in existing_keys:
                stats["already_known"] += 1
                return
            if key not in candidates:
                candidates[key] = cand

        # ── PATH 1: URL extraction from known URL fields ──
        for j in jobs:
            for url in (j["direct_apply_url"], j["source_url"]):
                for ats, cand in extract_candidates_from_url(url):
                    _offer({"ats": ats, **cand}, name_hint=j["company_name"])
        stats["url_candidates"] = len(candidates)

        # ── PATH 2: HTML fetch for Indeed/LinkedIn/etc ──
        # Pick up to MAX_HTML_FETCHES_PER_PASS unique URLs worth fetching.
        html_urls: list[tuple[str, str]] = []
        seen_urls: set = set()
        for j in jobs:
            for url in (j["source_url"], j["direct_apply_url"]):
                if _is_fetch_candidate(url) and url not in seen_urls:
                    seen_urls.add(url)
                    html_urls.append((j["company_name"], url))
                    if len(html_urls) >= MAX_HTML_FETCHES_PER_PASS:
                        break
            if len(html_urls) >= MAX_HTML_FETCHES_PER_PASS:
                break

        if html_urls:
            fetch_sem = asyncio.Semaphore(10)
            async with httpx.AsyncClient(
                timeout=12,
                follow_redirects=True,
                headers=_HTML_FETCH_HEADERS,
                cookies=no_cookie_jar(),
            ) as html_client:

                async def fetch_one(cn_url):
                    cn, url = cn_url
                    async with fetch_sem:
                        urls = await _fetch_page_and_extract_ats(html_client, url)
                        return cn, urls

                fetch_results = await asyncio.gather(
                    *[fetch_one(x) for x in html_urls],
                    return_exceptions=True,
                )

            html_candidate_count = 0
            for res in fetch_results:
                if isinstance(res, Exception) or not res:
                    continue
                cn, urls = res
                if urls:
                    stats["html_fetched"] += 1
                for u in urls:
                    for ats, cand in extract_candidates_from_url(u):
                        _offer({"ats": ats, **cand}, name_hint=cn)
                        html_candidate_count += 1
            stats["html_candidates"] = html_candidate_count
        stats["html_fetched"] = min(stats["html_fetched"], len(html_urls))

        # ── PATH 3: Company-name slug fuzzing ──
        # Collect unique company names NOT already matched via paths 1/2.
        # Skip ones already in check_cache to avoid re-probing failures.
        seen_names: set[str] = set()
        ordered_names: list[str] = []
        already_have_names: set[str] = set()
        for ev in existing:
            if ev.get("name"):
                already_have_names.add(_normalize_name(ev["name"]))

        for j in jobs:
            cn = j["company_name"].strip()
            if not cn:
                continue
            norm = _normalize_name(cn)
            if not norm or norm in seen_names:
                continue
            seen_names.add(norm)
            if norm in already_have_names:
                continue
            ordered_names.append(cn)

        # Build name-based candidates. For each company, pick its top-1
        # slug variant per ATS. Cache checked (ats, normname) so we don't
        # waste calls next pass.
        # Every company name we have ever seen gets probed against each of
        # these. This is what populates the newer platforms: their rosters
        # started empty, and LinkedIn/Indeed give us thousands of employer
        # names that never appear as an ATS URL anywhere in our data.
        # v2.65.0: Workable is NOT name-guessed any more. Its own 429 body says
        # "Too many requests for resources that do not exist (404). You are
        # temporarily throttled" (seen from Railway 18 Dec under every identity):
        # most guessed slugs 404, and the throttle then hit our real board sweep
        # (395-468 refusals a cold sweep). Workable boards still come in from
        # real apply.workable.com links (extract_workable).
        name_platforms = ("greenhouse", "lever", "ashby", "smartrecruiters",
                          "recruitee", "breezy") + _MORE_NAME_FUZZ
        name_candidates_added = 0
        for cn in ordered_names:
            variants = slug_variants_from_name(cn)
            if not variants:
                continue
            primary = variants[0]
            norm = _normalize_name(cn)
            for ats in name_platforms:
                if (ats, norm) in check_cache:
                    continue
                _offer(
                    {"ats": ats, "slug": primary},
                    name_hint=cn,
                    strict_name=True,
                )
                name_candidates_added += 1
            # Workday: try concat-lowercase tenant
            wd_tenant = re.sub(r"[^a-z0-9]", "", cn.lower())
            if wd_tenant and 3 <= len(wd_tenant) <= 30 and ("workday", norm) not in check_cache:
                _offer(
                    {"ats": "workday", "tenant": wd_tenant, "wd": None, "site": None},
                    name_hint=cn,
                    strict_name=True,
                )
                name_candidates_added += 1
        stats["name_variants_tried"] = name_candidates_added

        if not candidates:
            logger.info(
                f"[Discovery] nothing new — scanned {len(jobs)} jobs, "
                f"{stats['already_known']} already known"
            )
            return stats

        logger.info(
            f"[Discovery] scanned={len(jobs)} urls={stats['url_candidates']} "
            f"html_pages={len(html_urls)} html_found={stats['html_candidates']} "
            f"name_probes={stats['name_variants_tried']} "
            f"unique_candidates={len(candidates)} known={stats['already_known']}"
        )

        # v2.69.2 (Codex W6): during the Workday pace trial Harvest sends no
        # Workday probes (they bypass the shared limiter and tenant rests).
        # Filtered BEFORE verification, so a deferred candidate is never cached
        # as a failed name probe.
        from ats_scraper import WORKDAY_TRIAL_QUIET
        if WORKDAY_TRIAL_QUIET:
            _wd_keys = [k for k, c in candidates.items() if c.get("ats") == "workday"]
            for k in _wd_keys:
                del candidates[k]
            stats["workday_deferred"] = len(_wd_keys)

        # ── Verification ──
        # Two clients on purpose. Greenhouse/Lever/Ashby/SmartRecruiters are
        # open APIs and tolerate parallel probing. Workable/Recruitee/Breezy sit
        # behind Cloudflare — Workable answered ~40 quick probes with
        # `retry-after: 86287` (a 24-hour IP ban) — so they get the rotating
        # residential proxy (when configured) and a much tighter semaphore.
        sem = asyncio.Semaphore(15)
        cf_sem = asyncio.Semaphore(3)

        cf_kwargs: dict = {"timeout": 20, "headers": HTTP_HEADERS,
                           "follow_redirects": True}
        if settings.proxy_url:
            cf_kwargs["proxy"] = settings.proxy_url

        async with httpx.AsyncClient(
            timeout=15, headers=HTTP_HEADERS, follow_redirects=True,
            cookies=no_cookie_jar(),
        ) as client, httpx.AsyncClient(**cf_kwargs, cookies=no_cookie_jar()) as cf_client:

            async def one(cand):
                if cand.get("ats") in _CLOUDFLARE_ATS:
                    async with cf_sem:
                        return await _verify_candidate(cf_client, cand)
                async with sem:
                    return await _verify_candidate(client, cand)

            results = await asyncio.gather(*[one(c) for c in candidates.values()])

        verified_new: list[dict] = []
        newly_checked: set[tuple[str, str]] = set()
        for cand, r in zip(candidates.values(), results):
            if r:
                verified_new.append(r)
            else:
                stats["failed_verify"] += 1
                # Only cache negatives for name-fuzz attempts; URL/HTML paths
                # may succeed later when the board opens up.
                if cand.get("strict_name") and cand.get("name_hint"):
                    newly_checked.add(
                        (cand["ats"], _normalize_name(cand["name_hint"]))
                    )

        # Persist negative cache growth
        if newly_checked:
            _save_check_cache(check_cache | newly_checked)

        if verified_new:
            verified_new = verified_new[:MAX_NEW_PER_PASS]
            combined = existing + verified_new
            seen: set = set()
            unique = []
            for e in combined:
                k = _dedupe_key(e)
                if k not in seen:
                    seen.add(k)
                    unique.append(e)
            unique.sort(key=lambda x: (x.get("ats", ""), x.get("name", "")))

            # Persist to the DB first — that lives on the Railway volume and
            # survives redeploys. The JSON file is inside the app directory and
            # is wiped on every deploy, so it can only ever be a local cache.
            saved = 0
            try:
                from database import add_discovered_company
                for v in verified_new:
                    try:
                        await add_discovered_company(v)
                        saved += 1
                    except Exception as e:
                        stats["errors"].append(f"db persist {v.get('slug')}: {e}")
            except Exception as e:
                stats["errors"].append(f"db persist unavailable: {e}")

            # Best-effort local cache refresh; never fatal.
            try:
                save_companies(unique)
            except Exception as e:
                stats["errors"].append(f"file cache: {e}")

            stats["verified_new"] = saved
            stats["added"] = [
                {"name": v["name"], "slug": v.get("slug"), "ats": v["ats"]}
                for v in verified_new
            ]
            logger.info(
                f"[Discovery] +{saved} new ATS companies persisted: "
                + ", ".join(f"{v['ats']}:{v['name']}" for v in verified_new[:10])
                + (" ..." if len(verified_new) > 10 else "")
            )
        else:
            logger.info(f"[Discovery] 0 verified out of {len(candidates)} candidates")

    except Exception as e:
        logger.error(f"[Discovery] crashed: {e}")
        stats["errors"].append(str(e))

    return stats
