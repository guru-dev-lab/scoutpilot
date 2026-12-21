"""
Job scraper engine — pulls from multiple sources and normalizes into a common format.
Aggressively finds direct company application URLs.
"""
import asyncio
from concurrent.futures import ThreadPoolExecutor
import time
import logging
import re
from datetime import datetime, timezone
from typing import Optional
from urllib.parse import urlparse

import httpx
from jobspy import scrape_jobs

from config import settings
from database import get_enabled_sources
from database import insert_job, is_us_location

logger = logging.getLogger("scoutpilot.scraper")


def _normalize_posted_at(raw: str) -> str:
    """Normalize posted_at to ISO 8601 datetime string.
    Handles: ISO datetime, YYYY-MM-DD, relative strings like '3 days ago', 'X hours ago'.
    Returns empty string if unparseable."""
    if not raw or raw == "None":
        return ""
    raw = str(raw).strip()

    # Unix epoch (Arbeitnow sends created_at as an integer). Without this the
    # value fell through to "" and every Arbeitnow row claimed "posted now".
    if re.fullmatch(r"\d{9,13}", raw):
        try:
            ts = int(raw)
            if ts > 10_000_000_000:      # milliseconds
                ts //= 1000
            return datetime.fromtimestamp(ts, timezone.utc).isoformat()
        except (ValueError, OSError, OverflowError):
            return ""

    # Workday phrases its dates as "Posted 2 Days Ago" / "Posted Today" /
    # "Posted 30+ Days Ago". The relative-time branch below is anchored, so the
    # leading "Posted " made every Workday row unparseable — they fell back to
    # scrape time, permanently claimed to be brand new, and buried sources that
    # report honest timestamps. Strip the prefix and the "+" before matching.
    raw = re.sub(r"^posted\s+", "", raw, flags=re.IGNORECASE).strip()
    # Only the "30+ Days" count loses its "+". The old pattern stripped EVERY
    # digit-plus, including the timezone of an ISO stamp: Ashby's
    # "2026-08-28T13:50:04.659+00:00" was stored as "...04.65900:00", which
    # SQLite cannot read, so a months-old posting passed as fresh (24 Sep).
    raw = re.sub(r"(\d+)\+(?=\s*(?:minute|min|hour|hr|day|week|month)s?\b)", r"\1",
                 raw, flags=re.IGNORECASE)

    # Already ISO datetime (e.g. 2026-03-27T12:00:00Z or 2026-03-27T12:00:00+00:00)
    if re.match(r"^\d{4}-\d{2}-\d{2}T", raw):
        return raw

    # YYYY-MM-DD format — treat as start of that day UTC
    if re.match(r"^\d{4}-\d{2}-\d{2}$", raw):
        return raw + "T00:00:00+00:00"

    # Relative time: "X hours/days/minutes ago"
    m = re.match(r"(\d+)\s*(minute|min|hour|hr|day|week|month)s?\s*ago", raw, re.IGNORECASE)
    if m:
        from datetime import timedelta
        num = int(m.group(1))
        unit = m.group(2).lower()
        now = datetime.now(timezone.utc)
        if unit in ("minute", "min"):
            dt = now - timedelta(minutes=num)
        elif unit in ("hour", "hr"):
            dt = now - timedelta(hours=num)
        elif unit == "day":
            dt = now - timedelta(days=num)
        elif unit == "week":
            dt = now - timedelta(weeks=num)
        elif unit == "month":
            dt = now - timedelta(days=num * 30)
        else:
            return ""
        return dt.isoformat()

    # "just posted", "today"
    if raw.lower() in ("just posted", "just now", "today"):
        return datetime.now(timezone.utc).isoformat()

    # "yesterday"
    if raw.lower() == "yesterday":
        from datetime import timedelta
        return (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()

    return ""


# Known aggregator domains — links from these are NOT direct apply
AGGREGATOR_DOMAINS = {
    "linkedin.com", "indeed.com", "glassdoor.com", "ziprecruiter.com",
    "google.com", "monster.com", "careerbuilder.com", "simplyhired.com",
    "dice.com", "snagajob.com", "talent.com", "adzuna.com", "jooble.org",
    "getwork.com", "livecareer.com", "resume-library.com", "jobget.com",
    "wellfound.com", "lever.co", "greenhouse.io", "workday.com",
    "smartrecruiters.com", "icims.com", "myworkdayjobs.com",
    "jobs.lever.co", "boards.greenhouse.io",
    # AI job sites / aggregator clones — same as us, not real employers
    # Sites that put the JOB ITSELF behind account creation — clicking Apply
    # lands on their signup page, e.g.
    # himalayas.app/signup/talent?redirect=%2Fcompanies%2F...%2Fjobs%2F...
    # These are the boards to avoid entirely: LinkedIn/Indeed/Glassdoor at
    # least let you read the posting first.
    "jobicy.com", "jobspresso.co", "remoteleaf.com", "dailyremote.com",
    "otta.com", "builtin.com", "cord.co", "hired.com", "triplebyte.com",
    "angel.co", "remotive.com", "weworkremotely.com", "flexjobs.com",
    "remote.co", "himalayas.app", "jobgether.com", "4dayweek.io",
    "nodesk.co", "workingnomads.com", "remoteleaf.com", "jobspresso.co",
    "pangian.com", "remoteok.com", "skipthedrive.com", "virtualvocations.com",
    "lensa.com", "jobright.ai", "teal.com", "sonara.ai", "lazyapply.com",
    "jobscan.co", "huntr.co", "careerflow.ai",
}

# ATS domains that ARE direct apply (company uses these as their career page)
ATS_DIRECT_DOMAINS = {
    "lever.co", "greenhouse.io", "workday.com", "myworkdayjobs.com",
    "smartrecruiters.com", "icims.com", "jobvite.com", "ashbyhq.com",
    "bamboohr.com", "recruitee.com", "workable.com", "breezy.hr",
    "jazz.co", "jazzhr.com", "applicantstack.com", "paylocity.com",
    "ultipro.com", "ceridian.com", "taleo.net", "successfactors.com",
    "apply.workable.com", "jobs.ashbyhq.com", "careers.smartrecruiters.com",
}


def _is_direct_url(url: str) -> bool:
    """
    Determine if a URL is a direct company application link to a SPECIFIC JOB.
    Returns True for company career pages and ATS-hosted job pages with a job path.
    Returns False for aggregator job boards, LinkedIn EasyApply, and bare homepages.
    """
    if not url:
        return False
    try:
        parsed = urlparse(url.lower())
        domain = parsed.netloc.replace("www.", "")
        path = parsed.path.rstrip("/")

        # NEVER treat LinkedIn as direct apply (EasyApply loops back to LinkedIn)
        if "linkedin.com" in domain:
            return False

        # Check if it's a known aggregator (NOT direct)
        for agg in AGGREGATOR_DOMAINS:
            if domain == agg or domain.endswith("." + agg):
                # BUT check if it's an ATS that companies use for their own careers
                for ats in ATS_DIRECT_DOMAINS:
                    if domain == ats or domain.endswith("." + ats):
                        return True
                return False

        # Reject bare homepages — a URL like "company.com" or "company.com/"
        # is NOT a job application link. Need at least a path with content.
        if not path or path == "/":
            return False

        # Reject very short paths that are likely top-level pages, not job posts
        # e.g. /careers, /jobs, /about — these are category pages not specific jobs
        bare_pages = {"/careers", "/jobs", "/about", "/contact", "/team",
                      "/hiring", "/work-with-us", "/join-us", "/openings"}
        if path in bare_pages:
            return False

        # If it has a meaningful path, it's likely a direct company link
        return True
    except Exception:
        return False


def _find_best_direct_url(urls: list[str]) -> tuple[str, str, bool]:
    """
    Given a list of URLs from a job posting, find the best direct apply URL.
    Returns: (best_url, direct_url, is_direct)
    """
    direct_urls = []
    aggregator_urls = []

    for url in urls:
        if not url:
            continue
        if _is_direct_url(url):
            direct_urls.append(url)
        else:
            aggregator_urls.append(url)

    if direct_urls:
        # Prefer the first direct URL (usually the most relevant)
        return (direct_urls[0], direct_urls[0], True)
    elif aggregator_urls:
        return (aggregator_urls[0], "", False)
    else:
        return ("", "", False)

# ============================================================================
# JOB BOARD / STAFFING AGENCY BLOCKLIST
# These companies are reposters, not real employers. Filter them out.
# ============================================================================
BLOCKED_COMPANIES = {
    # Job boards / aggregators masquerading as employers
    "lensa", "dice", "monster", "careerbuilder", "ziprecruiter", "snagajob",
    "simplyhired", "jobget", "talent.com", "adzuna", "jooble", "ladders",
    "getwork", "livecareer", "resume-library", "resume library",
    "jobot", "cybercoders", "harnham", "crossover", "toptal",
    "upwork", "hired", "vettery", "triplebyte", "wellfound",
    # AI job sites / aggregator clones (same as us — not real employers)
    "otta", "cord", "jobright", "jobright.ai", "sonara", "lazyapply",
    "teal", "jobscan", "huntr", "careerflow", "jobgether",
    "flexjobs", "pangian",
    "weworkremotely", "we work remotely", "nodesk", "jobspresso",
    "builtin", "built in", "4dayweek", "skipthedrive", "virtualvocations",
    # Known spam / fake job reposters
    "recruitics", "appcast", "joveo", "pandologic", "radancy",
    "talentify", "recruitology", "jobalign", "nexxt", "recruitics",
    "zippia", "salary.com", "comparably", "payscale",
    # Staffing farms that repost everything
    "insight global", "robert half", "teksystems", "kelly services",
    "adecco", "manpower", "manpowergroup", "randstad", "allegis group",
    "hays", "kforce", "modis", "aston carter", "astoncarter",
    "beacon hill staffing", "beacon hill", "aerotek",
    "brilliant staffing", "artech", "mastech", "genesis10",
    "collabera", "wipro", "infosys", "tata consultancy", "cognizant",
    "hcl technologies", "tech mahindra", "mphasis",
    # 24 Sep, seen on the owner's 2-day remote board: SynergisticIT posts
    # "Junior Data Analyst/Data Scientist/Java Programmer - Remote" bait for a
    # paid training programme (6 of 81 rows); RemoteJobsOne reposts others' jobs.
    "synergisticit", "synergistic it", "remotejobsone", "remote jobs one",
}


def _is_blocked_company(company_name: str) -> bool:
    """Check if a company is on the blocklist."""
    if not company_name:
        return False
    name = company_name.lower().strip()
    # Direct match
    if name in BLOCKED_COMPANIES:
        return True
    # Partial match (company name contains a blocked term)
    for blocked in BLOCKED_COMPANIES:
        if blocked in name:
            return True
    return False


# ============================================================================
# WORK TYPE DETECTION (Remote / Hybrid / Onsite)
# ============================================================================
def _detect_work_type(row: dict) -> str:
    """
    Detect work arrangement from job data.
    Returns: 'remote', 'hybrid', or 'onsite'

    IMPORTANT: LinkedIn/JobSpy is_remote flag is UNRELIABLE — it marks many
    onsite jobs as remote.  We ignore the flag entirely and rely on text
    analysis with a tiered approach:
      - Title/location: trusted (one mention of 'remote' is enough)
      - Description: requires STRONG signals (not just a passing mention)
    """
    title = str(row.get("title", "")).lower()
    location = str(row.get("location", "")).lower()
    description = str(row.get("description", ""))[:3000].lower()
    source = str(row.get("source", row.get("site", ""))).lower()

    title_loc = f"{title} {location}"
    text = f"{title} {location} {description}"

    # ── ONSITE OVERRIDE: strong onsite signals beat everything ──
    onsite_override = [
        r'\bon[\s\-]?site\s+only\b', r'\bno\s+remote\b',
        r'\bmust\s+(be\s+)?on[\s\-]?site\b', r'\bnot\s+remote\b',
        r'\bin[\s\-]?office\s+only\b', r'\bon[\s\-]?site\s+required\b',
        r'\bmust\s+work\s+(in|from)\s+(the\s+)?office\b',
        r'\bno\s+work\s*from\s*home\b', r'\bnot\s+a\s+remote\b',
    ]
    for pat in onsite_override:
        if re.search(pat, text):
            return "onsite"

    # ── HYBRID patterns (check before remote — hybrid is more specific) ──
    hybrid_patterns = [
        r'\bhybrid\b', r'\bhybrid[\s\-]?remote\b', r'\bremote[\s\-]?hybrid\b',
        r'\b\d+\s*days?\s*(in[\s\-]?office|on[\s\-]?site|onsite)\b',
        r'\bin[\s\-]?office\s*\d+\s*days?\b',
    ]
    for pat in hybrid_patterns:
        if re.search(pat, text):
            return "hybrid"

    # ── FALSE-POSITIVE filter: "remote" meaning physical locations, not WFH ──
    # Must run BEFORE remote detection to reject these
    remote_noise = [
        r'\bremote\s+project', r'\bremote\s+site', r'\bremote\s+location',
        r'\bremote\s+area', r'\bremote\s+region', r'\bremote\s+field',
        r'\bremote\s+facilit', r'\bremote\s+camp', r'\bremote\s+communit',
        r'\bremote\s+sensing', r'\bremote\s+monitor', r'\bremote\s+control',
        r'\bremote\s+support', r'\bremote\s+access', r'\bremote\s+diagnos',
        r'\bremote\s+troubleshoot', r'\bremote\s+install',
    ]
    title_has_noise = any(re.search(pat, title) for pat in remote_noise)

    # ── REMOTE: title or location says remote → trust it ──
    # But ONLY if "remote" appears as a work-arrangement term, not a physical descriptor
    title_loc_remote_strong = [
        r'\bfully[\s\-]?remote\b', r'\b100%\s*remote\b',
        r'\bwork\s*from\s*home\b', r'\bwfh\b',
        r'\btelecommute\b', r'\btelework\b', r'\banywhere\b',
        r'\(remote\)', r'\bremote\s*[-/|]\s*\w',  # "(Remote)" or "Remote / US"
    ]
    for pat in title_loc_remote_strong:
        if re.search(pat, title_loc):
            return "remote"

    # Plain \bremote\b in title/location — only if no noise patterns present
    if not title_has_noise and re.search(r'\bremote\b', title_loc):
        # Extra check: "remote" right next to physical-place words is noise
        if not re.search(r'\bremote\s+(project|site|location|area|field|facilit|camp|install)', title_loc):
            return "remote"

    # ── REMOTE: description only → require STRONG signals ──
    # A single "\bremote\b" in a long description is often noise
    # ("remote support", "remote teams", onsite job that "offers no remote")
    # Definitive: the description states THIS ROLE is remote.
    strong_desc_remote = [
        r'\bfully[\s\-]?remote\b', r'\b100%\s*remote\b',
        r'\bwork\s*from\s*home\b', r'\bwfh\b',
        r'\bremote\s+position\b', r'\bremote\s+role\b',
        r'\bremote\s+job\b', r'\bremote\s+opportunity\b',
        r'\bthis\s+(is\s+a\s+)?remote\b',
        r'\bopen\s+to\s+remote\b', r'\bremote\s+eligible\b',
        r'\bdesignated\s+as\s+.{0,20}remote\b',
    ]
    # Weak: describes the COMPANY or a possibility, not this posting.
    # "We have a remote-friendly culture" and "Telework may be available" were
    # both being treated as proof, which is how "Senior Analytics Engineer,
    # Boston, MA" and "Program Analyst, Washington DC" came out Remote.
    weak_desc_remote = [
        r'\bremote[\s\-]?first\b', r'\bremote[\s\-]?friendly\b',
        r'\btelecommute\b', r'\btelework\b',
    ]
    # A conditional kills even a definitive phrase: "remote may be available".
    _conditional = re.compile(
        r'\b(may|might|could|can|possible|potential|option(al)?|considered|'
        r'depending|negotiab)\w*\b[\w\s,]{0,30}\b(remote|telework|telecommute)\b'
        r'|\b(remote|telework|telecommute)\b[\w\s,]{0,30}\b(may|might|could|'
        r'possible|potential|option(al)?|considered|negotiab)\w*\b')

    # A concrete "City, ST" location is STRUCTURED data; a description is prose.
    # When the location names a real place and neither the title nor the
    # location says remote, prose alone must not flip the label.
    _concrete_location = bool(
        re.search(r'\b[a-z][a-z\s\.\-]{2,},\s*([a-z]{2}\b|[a-z]{4,})', location))

    if not _conditional.search(description):
        for pat in strong_desc_remote:
            if re.search(pat, description):
                return "remote"
        if not _concrete_location:
            for pat in weak_desc_remote:
                if re.search(pat, description):
                    return "remote"

    # "work remotely" / "working remotely" — only if it's a positive statement
    # Skip if negated: "no option to work remotely", "not able to work remotely"
    if re.search(r'\b(work|working)\s+remotely\b', description):
        # Check for negation within 30 chars before the match
        m = re.search(r'(.{0,30})\b(work|working)\s+remotely\b', description)
        if m:
            prefix = m.group(1).lower()
            negators = ['no ', 'not ', 'cannot ', "can't ", 'unable ', 'without ',
                        'occasional', 'sometimes', 'may ', 'might ', 'option to']
            if not any(neg in prefix for neg in negators):
                return "remote"

    # ── REMOTE-ONLY sources: if the source IS a remote job board, trust it ──
    remote_sources = {"remotive", "remoteok", "weworkremotely", "jobicy", "himalayas"}
    if source in remote_sources:
        return "remote"

    # ── LAST RESORT: trust the platform's own structured remote flag ──
    # JobSpy/LinkedIn/Indeed set is_remote from the site's Remote filter. We only
    # reach here after no onsite-override and no hybrid signal fired, so a True
    # flag almost always means a genuinely remote role whose title/location just
    # didn't spell out "remote" (common on LinkedIn rows pulled without the full
    # description). Without this, those roles wrongly default to onsite and vanish
    # from the Remote filter — the exact silent drop we're fixing.
    _flag = row.get("is_remote")
    if _flag is True or str(_flag).strip().lower() in ("true", "1", "yes"):
        # But never override an explicit onsite location like "New York, NY"
        # with no remote hint anywhere.
        if not re.search(r'\b[a-z]{3,}\s*,\s*[a-z]{2}\b', location) or re.search(r'\bremote\b|\banywhere\b', text):
            return "remote"

    # Default to onsite
    return "onsite"


def _normalize_job(row: dict, source: str, profile_id: Optional[int] = None) -> dict:
    """Normalize a scraped job into our DB schema format."""
    title = str(row.get("title", "")).strip()
    company = str(row.get("company_name", row.get("company", ""))).strip()
    location = str(row.get("location", "")).strip()
    description = str(row.get("description", "")).strip()

    # --- BLOCK FAKE REPOSTERS ---
    if _is_blocked_company(company):
        return None  # Signal to skip this job

    # Determine direct apply — use smart URL detection
    job_url = str(row.get("job_url", row.get("link", row.get("url", "")))).strip()
    company_url = str(row.get("company_url", "")).strip()

    # Collect all available URLs and find the best direct one
    # ONLY use structured URL fields from the scraper — never extract from description
    # (description URLs lead to company homepages, benefit pages, etc. — not job postings)
    candidate_urls = [u for u in [job_url, company_url] if u]

    # JobSpy (recent versions) exposes the real employer apply URL as
    # ``job_url_direct`` on Indeed rows — this is the actual ATS link
    # (greenhouse, lever, workday, etc). Capture it as the first candidate
    # so the direct-URL detection picks it up, and so the ATS auto-discovery
    # downstream can harvest slugs from it.
    jud = str(row.get("job_url_direct", "")).strip()
    if jud and jud not in candidate_urls:
        candidate_urls.insert(0, jud)

    # Also check for apply_link / apply_url fields some sources provide
    for key in ("apply_link", "apply_url", "application_url", "job_apply_link"):
        val = str(row.get(key, "")).strip()
        if val and val not in candidate_urls:
            candidate_urls.append(val)

    # Check structured apply options (SerpApi provides these)
    for key in ("apply_options", "company_url_direct", "company_careers_url"):
        val = row.get(key)
        if isinstance(val, list):
            for item in val:
                u = item.get("link", "") if isinstance(item, dict) else str(item)
                if u and u not in candidate_urls:
                    candidate_urls.append(u)
        elif isinstance(val, str) and val.strip() and val.strip() not in candidate_urls:
            candidate_urls.append(val.strip())

    best_url, direct_url, is_direct = _find_best_direct_url(candidate_urls)
    if best_url:
        job_url = best_url

    # Parse salary
    salary_min = 0
    salary_max = 0
    if row.get("min_amount"):
        try:
            salary_min = int(float(row["min_amount"]))
        except (ValueError, TypeError):
            pass
    if row.get("max_amount"):
        try:
            salary_max = int(float(row["max_amount"]))
        except (ValueError, TypeError):
            pass

    # Work type detection (remote / hybrid / onsite)
    work_type = _detect_work_type(row)
    is_remote = work_type == "remote"

    # Posted date — normalize to ISO format
    posted_at = _normalize_posted_at(str(row.get("date_posted", row.get("posted_at", ""))))

    # Company domain
    domain = ""
    if company_url:
        try:
            parsed = urlparse(company_url if company_url.startswith("http") else f"https://{company_url}")
            domain = parsed.netloc.replace("www.", "")
        except Exception:
            pass

    return {
        "title": title,
        "company_name": company,
        "company_domain": domain,
        "location": location,
        "is_remote": is_remote,
        "work_type": work_type,
        "description": description[:10000],  # cap description length
        "salary_min": salary_min,
        "salary_max": salary_max,
        "source": source,
        "source_url": job_url,
        "direct_apply_url": direct_url,
        "posted_at": posted_at,
        "is_direct_apply": is_direct,
        "search_profile_id": profile_id,
    }


# wait_for cannot stop synchronous requests already running in a thread.
# Serialize even after a timeout so the next call cannot overlap that request.
_jobspy_pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="jobspy")


def _jobspy_with_times(**kwargs):
    """Called only in the single-worker JobSpy pool, including after timeout."""
    if "indeed" not in kwargs["site_name"]:
        return scrape_jobs(**kwargs)
    import jobspy
    original = jobspy.Indeed
    stamps = {}

    class TimedIndeed(original):
        def _process_job(self, job):
            post = super()._process_job(job)
            if post is not None:
                stamp = datetime.fromtimestamp(job["datePublished"] / 1000, timezone.utc)
                stamps[post.job_url] = stamp.isoformat()
            return post

    # JobSpy 1.1.82 builds its scraper map inside scrape_jobs. Capture the
    # original milliseconds before it returns only a date, even on mixed runs.
    jobspy.Indeed = TimedIndeed
    try:
        frame = scrape_jobs(**kwargs)
    finally:
        jobspy.Indeed = original
    if stamps and frame is not None and not frame.empty:
        times = frame["job_url"].map(stamps)
        matched = frame["site"].eq("indeed") & times.notna()
        frame["date_posted"] = frame["date_posted"].astype(object)
        frame.loc[matched, "date_posted"] = times[matched]
    return frame


async def scrape_jobspy(
    search_term: str,
    location: str = "",
    results_wanted: int = 50,
    hours_old: int = 24,
    profile_id: Optional[int] = None,
    sites: Optional[list[str]] = None,
    fetch_description: bool = True,
    timeout: int = 120,
    use_proxy: bool = False,
    is_remote: bool = False,
    google_search_term: str = "",
    require_remote: bool = False,
    raise_on_timeout: bool = False,
    raw_results: Optional[asyncio.Event] = None,
) -> list[dict]:
    """
    Scrape jobs using JobSpy (LinkedIn, Indeed, Glassdoor, Google, ZipRecruiter).
    Runs in a thread since JobSpy is synchronous.

    `fetch_description` controls LinkedIn's per-job description fetch — it's slow
    (one extra request per result), so callers scraping LinkedIn at volume turn
    it off or cap results. `timeout` is per call.
    """
    if sites is None:
        sites = ["indeed", "linkedin", "google", "glassdoor", "zip_recruiter"]

    logger.info(f"[JobSpy] Searching: '{search_term}' | location: '{location}' | sites: {sites}")

    def _scrape():
        try:
            kwargs = {
                "site_name": sites,
                "search_term": search_term,
                "results_wanted": results_wanted,
                "hours_old": hours_old,
                "country_indeed": "USA",
                "linkedin_fetch_description": fetch_description,
                "description_format": "markdown",
                "verbose": 1,
            }
            if location:
                kwargs["location"] = location
            if is_remote:
                kwargs["is_remote"] = True
            if google_search_term:
                kwargs["google_search_term"] = google_search_term

            # Route through the residential proxy only where it actually helps.
            # LinkedIn blocks Railway's datacenter IP outright; through a US
            # residential IP the same query returns results. Indeed is left
            # direct on purpose — it works today via JobSpy's internal API and
            # returns 403 + CAPTCHA through the proxy.
            if use_proxy and settings.proxy_url:
                kwargs["proxies"] = [settings.proxy_url]
                logger.info(f"[JobSpy] using residential proxy for {sites}")

            logger.info(f"[JobSpy] Starting: term='{search_term}' loc='{location}' sites={sites}")
            results = _jobspy_with_times(**kwargs)
            count = len(results) if results is not None and not results.empty else 0
            if count == 0:
                logger.warning(f"[JobSpy] EMPTY for '{search_term}' @ '{location}' sites={sites} — possible rate limit or IP block")
            else:
                logger.info(f"[JobSpy] Raw results for '{search_term}' {sites}: {count} rows")
            return results
        except Exception as e:
            logger.error(f"[JobSpy] Error scraping '{search_term}' {sites}: {e}")
            return None

    loop = asyncio.get_event_loop()
    try:
        df = await asyncio.wait_for(
            loop.run_in_executor(_jobspy_pool, _scrape),
            timeout=timeout,
        )
    except asyncio.TimeoutError:
        logger.warning(f"[JobSpy] TIMEOUT after {timeout}s for '{search_term}' {sites} — skipping")
        if raise_on_timeout:
            raise
        return []

    if df is None or df.empty:
        logger.info("[JobSpy] No results returned")
        return []

    if raw_results is not None:
        raw_results.set()
    jobs = []
    inserted = 0
    blocked = 0
    from database import REJECT_REASONS
    _rej0 = dict(REJECT_REASONS)
    for _, row in df.iterrows():
        row_dict = row.to_dict()
        # Handle NaN values
        for k, v in row_dict.items():
            if isinstance(v, float) and str(v) == 'nan':
                row_dict[k] = ""

        source = str(row_dict.get("site", "jobspy")).lower()
        job = _normalize_job(row_dict, source, profile_id)

        # Skip blocked companies
        if job is None:
            blocked += 1
            continue

        # JobSpy Indeed uses a date filter INSTEAD of the remote filter.
        if require_remote and job["work_type"] != "remote":
            continue
        if not job["title"] or not job["source_url"]:
            continue

        was_inserted = await insert_job(job)
        if was_inserted:
            inserted += 1
            jobs.append(job)

    direct_count = sum(1 for j in jobs if j.get("is_direct_apply"))
    _why = {k: v - _rej0.get(k, 0) for k, v in REJECT_REASONS.items() if v - _rej0.get(k, 0)}
    logger.info(f"[JobSpy] Found {len(df)} results, blocked {blocked}, inserted {inserted} new "
                f"({direct_count} direct apply) refused={_why}")
    return jobs


async def scrape_serpapi(
    search_term: str,
    location: str = "",
    profile_id: Optional[int] = None,
) -> list[dict]:
    """Scrape Google Jobs via SerpApi."""
    if not settings.serpapi_key:
        return []

    logger.info(f"[SerpApi] Searching: '{search_term}'")

    params = {
        "engine": "google_jobs",
        "q": search_term,
        "api_key": settings.serpapi_key,
        "chips": "date_posted:today",  # Only today's jobs
    }
    if location:
        params["location"] = location

    jobs = []
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            resp = await client.get("https://serpapi.com/search", params=params)
            data = resp.json()

        for item in data.get("jobs_results", []):
            company_name = item.get("company_name", "")

            # Skip blocked companies
            if _is_blocked_company(company_name):
                continue

            # Collect ALL apply option URLs and find the best direct one
            all_urls = []
            for option in item.get("apply_options", []):
                link = option.get("link", "")
                if link:
                    all_urls.append(link)

            # Also check detected_extensions for a share_link
            share_link = item.get("detected_extensions", {}).get("share_link", "")
            if share_link:
                all_urls.append(share_link)

            job_url, direct_url, is_direct = _find_best_direct_url(all_urls)

            if not job_url and not direct_url:
                continue

            # Detect work type
            work_type = _detect_work_type(item)

            job = {
                "title": item.get("title", ""),
                "company_name": company_name,
                "company_domain": "",
                "location": item.get("location", ""),
                "is_remote": work_type == "remote",
                "work_type": work_type,
                "description": item.get("description", "")[:10000],
                "salary_min": 0,
                "salary_max": 0,
                "source": "google_jobs",
                "source_url": job_url or direct_url,
                "direct_apply_url": direct_url,
                "posted_at": _normalize_posted_at(item.get("detected_extensions", {}).get("posted_at", "")),
                "is_direct_apply": is_direct,
                "search_profile_id": profile_id,
            }

            was_inserted = await insert_job(job)
            if was_inserted:
                jobs.append(job)

        direct_count = sum(1 for j in jobs if j.get("is_direct_apply"))
        logger.info(f"[SerpApi] Found {len(data.get('jobs_results', []))} results, inserted {len(jobs)} new ({direct_count} direct apply)")
    except Exception as e:
        logger.error(f"[SerpApi] Error: {e}")

    return jobs


async def scrape_jsearch(
    search_term: str,
    location: str = "",
    profile_id: Optional[int] = None,
) -> list[dict]:
    """Scrape via JSearch (RapidAPI)."""
    if not settings.rapidapi_key:
        return []

    logger.info(f"[JSearch] Searching: '{search_term}'")

    query = search_term
    if location:
        query += f" in {location}"

    headers = {
        "X-RapidAPI-Key": settings.rapidapi_key,
        "X-RapidAPI-Host": "jsearch.p.rapidapi.com",
    }
    params = {
        "query": query,
        "page": "1",
        "num_pages": "1",
        "date_posted": "today",
    }

    jobs = []
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            resp = await client.get(
                "https://jsearch.p.rapidapi.com/search",
                headers=headers,
                params=params,
            )
            data = resp.json()

        for item in data.get("data", []):
            company_name = item.get("employer_name", "")

            # Skip blocked companies
            if _is_blocked_company(company_name):
                continue

            job_apply_link = item.get("job_apply_link", "")
            # JSearch provides is_direct flag but let's verify with our own logic too
            jsearch_direct = item.get("job_apply_is_direct", False)
            is_direct = jsearch_direct or _is_direct_url(job_apply_link)
            job_url = job_apply_link

            # Detect work type
            work_type = _detect_work_type({
                "title": item.get("job_title", ""),
                "location": f"{item.get('job_city', '')}, {item.get('job_state', '')}",
                "description": item.get("job_description", ""),
                "is_remote": item.get("job_is_remote", False),
            })

            job = {
                "title": item.get("job_title", ""),
                "company_name": company_name,
                "company_domain": item.get("employer_website", "").replace("https://", "").replace("http://", "").replace("www.", "").rstrip("/"),
                "location": f"{item.get('job_city', '')}, {item.get('job_state', '')}".strip(", "),
                "is_remote": work_type == "remote",
                "work_type": work_type,
                "description": item.get("job_description", "")[:10000],
                "salary_min": int(item.get("job_min_salary", 0) or 0),
                "salary_max": int(item.get("job_max_salary", 0) or 0),
                "source": "jsearch",
                "source_url": job_url,
                "direct_apply_url": job_url if is_direct else "",
                "posted_at": _normalize_posted_at(item.get("job_posted_at_datetime_utc", "")),
                "is_direct_apply": is_direct,
                "search_profile_id": profile_id,
            }

            was_inserted = await insert_job(job)
            if was_inserted:
                jobs.append(job)

        direct_count = sum(1 for j in jobs if j.get("is_direct_apply"))
        logger.info(f"[JSearch] Found {len(data.get('data', []))} results, inserted {len(jobs)} new ({direct_count} direct apply)")
    except Exception as e:
        logger.error(f"[JSearch] Error: {e}")

    return jobs


async def scrape_remotive(
    search_term: str,
    profile_id: Optional[int] = None,
) -> list[dict]:
    """Scrape remote jobs from Remotive API (free, no key needed)."""
    logger.info(f"[Remotive] Searching: '{search_term}'")

    jobs = []
    try:
        headers = {"User-Agent": "ScoutPilot/1.0 (job search aggregator)"}
        search_lower = search_term.lower().replace(" remote", "").strip()
        search_words = search_lower.split()

        async with httpx.AsyncClient(timeout=30, headers=headers) as client:
            # Fetch from multiple relevant categories to maximize coverage
            # Remotive caps at ~20 per request, so hit multiple categories
            categories = [
                "",                    # all categories (latest 20)
                "data",                # data/analytics roles
                "software-dev",        # engineering/dev roles
                "devops",              # devops/security roles
                "business",            # business analyst roles
                "all-others",          # catch-all
            ]
            all_items = []
            seen_ids = set()
            for cat in categories:
                try:
                    params = {"limit": 50}
                    if cat:
                        params["category"] = cat
                    resp = await client.get(
                        "https://remotive.com/api/remote-jobs",
                        params=params,
                    )
                    if resp.status_code != 200:
                        continue
                    cat_data = resp.json()
                    for item in cat_data.get("jobs", []):
                        item_id = item.get("id")
                        if item_id and item_id not in seen_ids:
                            seen_ids.add(item_id)
                            all_items.append(item)
                except Exception:
                    continue
            data = {"jobs": all_items}

        for item in data.get("jobs", []):
            # Client-side filter — any search word in title or category
            item_title = (item.get("title", "") or "").lower()
            item_category = (item.get("category", "") or "").lower()
            combined_rem = f"{item_title} {item_category}"
            if not any(w in combined_rem for w in search_words):
                continue
            company = item.get("company_name", "")
            if _is_blocked_company(company):
                continue

            apply_url = item.get("url", "")
            is_direct = _is_direct_url(apply_url)
            description = item.get("description", "")
            # Remotive returns HTML descriptions — strip tags for plain text
            clean_desc = re.sub(r"<[^>]+>", " ", description)
            clean_desc = re.sub(r"\s+", " ", clean_desc).strip()

            location = item.get("candidate_required_location", "Remote")
            posted_at = _normalize_posted_at(item.get("publication_date", ""))

            # Detect work type
            work_type = _detect_work_type({
                "title": item.get("title", ""),
                "location": location,
                "description": clean_desc[:3000],
                "is_remote": True,
            })

            job = {
                "title": item.get("title", ""),
                "company_name": company,
                "company_domain": "",
                "location": location,
                "is_remote": True,
                "work_type": work_type,
                "description": clean_desc[:10000],
                "salary_min": 0,
                "salary_max": 0,
                "source": "remotive",
                "source_url": apply_url,
                "direct_apply_url": apply_url if is_direct else "",
                "posted_at": posted_at,
                "is_direct_apply": is_direct,
                "search_profile_id": profile_id,
            }

            was_inserted = await insert_job(job)
            if was_inserted:
                jobs.append(job)

        direct_count = sum(1 for j in jobs if j.get("is_direct_apply"))
        logger.info(f"[Remotive] Found {len(data.get('jobs', []))} results, inserted {len(jobs)} new ({direct_count} direct apply)")
    except Exception as e:
        logger.error(f"[Remotive] Error: {e}")

    return jobs


_THEMUSE_TTL = 600
_THEMUSE_PAGES = 10
_THEMUSE_CATEGORIES = ("Data and Analytics", "Data Science")
_themuse_cache: dict = {"at": 0.0, "items": []}
_themuse_lock: Optional[asyncio.Lock] = None


async def _themuse_feed() -> list[dict]:
    """TheMuse remote data postings, cached and shared by every term.

    v2.42.0: the old read took the first 5 pages of the UNFILTERED public
    stream (20,638 pages) and matched titles locally, so a data title almost
    never appeared in the 100 rows it saw — zero rows ever. The API filters by
    category and location; verified live: category=Data and Analytics with
    location=Flexible / Remote returns 49 pages."""
    global _themuse_lock
    if _themuse_lock is None:
        _themuse_lock = asyncio.Lock()
    async with _themuse_lock:
        now = time.time()
        if _themuse_cache["items"] and (now - _themuse_cache["at"]) < _THEMUSE_TTL:
            return _themuse_cache["items"]
        items: list[dict] = []
        seen: set = set()
        headers = {"User-Agent": "ScoutPilot/1.0 (job search aggregator)"}
        try:
            async with httpx.AsyncClient(timeout=30, headers=headers) as client:
                for cat in _THEMUSE_CATEGORIES:
                    for page in range(1, _THEMUSE_PAGES + 1):
                        resp = await client.get(
                            "https://www.themuse.com/api/public/jobs",
                            params={"page": page, "descending": "true",
                                    "category": cat, "location": "Flexible / Remote"},
                        )
                        if resp.status_code != 200:
                            logger.warning(f"[TheMuse] HTTP {resp.status_code} on {cat} page {page}")
                            break
                        results = resp.json().get("results", []) or []
                        if not results:
                            break
                        for r in results:
                            key = r.get("id") or r.get("refs", {}).get("landing_page")
                            if key in seen:
                                continue
                            seen.add(key)
                            items.append(r)
                        await asyncio.sleep(0.2)
        except Exception as e:
            logger.warning(f"[TheMuse] feed read failed after {len(items)} rows: {e}")
        if items:
            _themuse_cache["items"] = items
            _themuse_cache["at"] = now
            logger.info(f"[TheMuse] feed refreshed: {len(items)} remote data rows")
        return _themuse_cache["items"]


async def scrape_themuse(
    search_term: str,
    profile_id: Optional[int] = None,
) -> list[dict]:
    """Scrape jobs from The Muse API (free, no key needed) — matched locally
    against the cached remote data feed (see _themuse_feed)."""
    logger.info(f"[TheMuse] Searching: '{search_term}'")
    jobs = []
    try:
        all_results = await _themuse_feed()
        search_lower = search_term.lower()
        search_words = search_lower.replace(" remote", "").strip().split()

        for item in all_results:
            title = item.get("name", "")
            company_data = item.get("company", {})
            company = company_data.get("name", "") if isinstance(company_data, dict) else ""

            if _is_blocked_company(company):
                continue

            # Match: any search word in title (more flexible than exact match)
            title_lower = title.lower()
            if not any(w in title_lower for w in search_words):
                continue

            # Get locations
            locs = item.get("locations", [])
            loc_str = ", ".join(loc.get("name", "") for loc in locs if isinstance(loc, dict)) if locs else ""

            # Description (HTML → plain text)
            description = item.get("contents", "")
            clean_desc = re.sub(r"<[^>]+>", " ", description)
            clean_desc = re.sub(r"\s+", " ", clean_desc).strip()

            apply_url = item.get("refs", {}).get("landing_page", "")
            is_direct = _is_direct_url(apply_url)

            posted_at = _normalize_posted_at(item.get("publication_date", ""))

            work_type = _detect_work_type({
                "title": title,
                "location": loc_str,
                "description": clean_desc[:3000],
            })

            job = {
                "title": title,
                "company_name": company,
                "company_domain": "",
                "location": loc_str,
                "is_remote": work_type == "remote",
                "work_type": work_type,
                "description": clean_desc[:10000],
                "salary_min": 0,
                "salary_max": 0,
                "source": "themuse",
                "source_url": apply_url,
                "direct_apply_url": apply_url if is_direct else "",
                "posted_at": posted_at,
                "is_direct_apply": is_direct,
                "search_profile_id": profile_id,
            }

            was_inserted = await insert_job(job)
            if was_inserted:
                jobs.append(job)

        direct_count = sum(1 for j in jobs if j.get("is_direct_apply"))
        logger.info(f"[TheMuse] Found {len(all_results)} results, inserted {len(jobs)} new ({direct_count} direct apply)")
    except Exception as e:
        logger.error(f"[TheMuse] Error: {e}")

    return jobs


_LI_GUEST = ("https://www.linkedin.com/jobs-guest/jobs/api/seeMoreJobPostings/"
             "search")
_LI_CARD_RE = re.compile(r"<li>(.*?)</li>", re.S)
_LI_FIELDS = {
    "title": re.compile(r'base-search-card__title[^"]*"[^>]*>(.*?)<', re.S),
    "company": re.compile(r'base-search-card__subtitle[^"]*"[^>]*>\s*<a[^>]*>(.*?)<', re.S),
    "location": re.compile(r'job-search-card__location[^"]*"[^>]*>(.*?)<', re.S),
    "url": re.compile(r'href="(https://www\.linkedin\.com/jobs/view/[^"?]+)'),
    "posted": re.compile(r'datetime="([^"]+)"'),
    # v2.68.0 (Codex 21 Dec): the card's visible text ("12 minutes ago") carries
    # the minute the datetime attribute (a date) drops.
    "posted_text": re.compile(r'<time[^>]*>\s*([^<]+?)\s*</time>', re.S),
}
# Only minute-level text is precise; "3 hours ago" is up to 59 min off, so it
# is not used as a posting time (it would flatter the freshness measure).
_LI_REL_MINUTES = re.compile(r"^(\d+)\s*(?:minute|min)s?\s+ago$", re.I)


def _li_text(pat: re.Pattern, card: str) -> str:
    m = pat.search(card)
    if not m:
        return ""
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", "", m.group(1))).strip()


# LinkedIn's guest feed exposes a workplace-type filter. Querying each type
# separately is the only reliable way to label them: the cards carry no remote
# hint (location is just "Austin, TX") and no description, so _detect_work_type
# fell through to its "onsite" default and EVERY LinkedIn row came out onsite.
_LI_WORK_TYPES = {"onsite": "1", "remote": "2", "hybrid": "3"}


async def scrape_linkedin_guest(
    search_term: str,
    location: str = "United States",
    profile_id: Optional[int] = None,
    pages: int = 12,
    days: int = 7,
    work_type: Optional[str] = None,
    seconds: Optional[int] = None,
    strict: Optional[dict] = None,
) -> list[dict]:
    """Read LinkedIn's public guest job feed directly — no JobSpy, no login.

    v2.64.0 free mode (no proxy): ``seconds`` narrows the posted window (3600 =
    last hour) and ``strict`` is a stats Counter: no retry on 429, and the first
    sign of a block (non-200, or a redirect off the guest endpoint) is recorded
    in strict["blocked"] and ends the search, so the caller can rest LinkedIn.

    Why this exists: JobSpy fetches a full description page per job (~200KB
    each), which drained residential-proxy bandwidth in days. This endpoint
    returns ~10 job cards per request in ~29KB — roughly 2.9KB per job, about
    70x cheaper — and carries everything the feed needs: title, company,
    location and posted date.

    LinkedIn job pages expose NO external apply link (checked on a live page:
    244 URLs, every one linkedin.com or its CDN), so rows are marked
    is_direct_apply=False and stay out of the direct-apply feed. Their real
    value is the company names, which the ATS discovery bot fuzzes into
    Greenhouse/Lever/Workable slugs — turning "who is hiring" into jobs that
    DO have a direct apply link.
    """
    headers = {
        "User-Agent": ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                       "AppleWebKit/537.36 (KHTML, like Gecko) "
                       "Chrome/126.0 Safari/537.36"),
        "Accept": "text/html,application/xhtml+xml",
        "Accept-Language": "en-US,en;q=0.9",
    }
    params_base = {
        "keywords": search_term,
        "location": location or "United States",
        "f_TPR": f"r{seconds if seconds else max(days, 1) * 86400}",   # posted within the window
    }
    if work_type and work_type in _LI_WORK_TYPES:
        params_base["f_WT"] = _LI_WORK_TYPES[work_type]
    if strict is not None:
        params_base["sortBy"] = "DD"   # v2.67.0: newest first, so the pass can stop at a known card

    client_kwargs: dict = {"timeout": 30, "headers": headers,
                           "follow_redirects": strict is None}
    if settings.proxy_url:
        client_kwargs["proxy"] = settings.proxy_url

    jobs: list[dict] = []
    seen_urls: set[str] = set()
    inserted: list[dict] = []
    empty_streak = 0
    try:
        async with httpx.AsyncClient(**client_kwargs) as client:
            for page in range(pages):
                params = dict(params_base, start=page * 10)
                if strict is not None:
                    strict["requests"] += 1
                try:
                    resp = await client.get(_LI_GUEST, params=params)
                except Exception as e:
                    logger.warning(f"[LinkedInGuest] page {page} error: {e}")
                    if strict is not None:
                        strict["error"] += 1
                    break
                if strict is not None:
                    strict[str(resp.status_code)] += 1
                    if resp.status_code != 200 or "jobs-guest" not in str(resp.url):
                        strict["blocked"] = resp.status_code if resp.status_code != 200 else 302
                        _ra = _li_retry_after(resp)
                        if _ra:
                            strict["retry_after"] = max(strict.get("retry_after", 0), _ra)
                        logger.warning(f"[LinkedInGuest] free mode: HTTP {resp.status_code} "
                                       f"at {str(resp.url)[:80]} - stopping")
                        break
                    body = resp.text.lower()
                    if any(marker in body for marker in ("/checkpoint/challenge", "/uas/login", 'id="authwall"', 'name="session_password"')):
                        strict["blocked"] = "challenge"
                        break
                if resp.status_code == 429:
                    # Deep pagination makes 429s likely. Pause once and retry
                    # this page rather than abandoning the whole term.
                    logger.warning(f"[LinkedInGuest] 429 at page {page} — pausing")
                    await asyncio.sleep(20)
                    try:
                        resp = await client.get(_LI_GUEST, params=params)
                    except Exception:
                        break
                    if resp.status_code != 200:
                        break
                if resp.status_code != 200:
                    logger.warning(f"[LinkedInGuest] HTTP {resp.status_code}")
                    break

                cards = _LI_CARD_RE.findall(resp.text)
                if strict is not None:
                    strict["cards"] += len(cards)
                if not cards:
                    break
                page_start_idx = len(jobs)

                for card in cards:
                    try:
                        title = _li_text(_LI_FIELDS["title"], card)
                        company = _li_text(_LI_FIELDS["company"], card)
                        loc = _li_text(_LI_FIELDS["location"], card)
                        m = _LI_FIELDS["url"].search(card)
                        url = m.group(1) if m else ""
                        if not (title and url) or url in seen_urls:
                            continue
                        seen_urls.add(url)

                        # USA only — the feed honours the location parameter but
                        # still returns the occasional non-US row.
                        if not is_us_location(loc):
                            continue  # noqa: imported from database below
                        if _is_blocked_company(company):
                            continue

                        pm = _LI_FIELDS["posted"].search(card)
                        posted_at = _normalize_posted_at(pm.group(1) if pm else "")
                        tm = _LI_FIELDS["posted_text"].search(card)
                        if tm and _LI_REL_MINUTES.match(tm.group(1).strip()):
                            posted_at = _normalize_posted_at(tm.group(1).strip())
                            if strict is not None:
                                strict["minute_times"] += 1

                        # When we asked LinkedIn for a specific workplace type,
                        # believe it — that is authoritative and the card text is
                        # not. Only fall back to guessing on an untyped query.
                        if work_type:
                            # LinkedIn's f_WT filter is a HINT, not a fact. A
                            # live f_WT=2 (remote) query returned Lockheed
                            # Martin in Lexington KY, CACI in Washington DC,
                            # Aritzia in Seattle WA and Public Storage in
                            # Burbank CA — all concrete cities. Trusting the
                            # filter put those on the board as Remote.
                            # Same rule as everywhere else: a structured
                            # location outranks a claimed label.
                            _ll = loc.lower().strip()
                            _loc_says_remote = (
                                "remote" in _ll or "anywhere" in _ll
                                or _ll in ("united states", "usa", "us", "")
                            )
                            _city_anchored = bool(
                                re.search(r"[a-z]{3,},\s*[a-z]{2}\b", _ll)
                                or re.search(r"[a-z]{3,},\s*[a-z]{4,}", _ll)
                                # LinkedIn also writes metros without a comma:
                                # "Salt Lake City Metropolitan Area",
                                # "Greater Boston Area", "New York City Area".
                                or re.search(r"\b(metropolitan|metro|greater)\b", _ll)
                                or re.search(r"\barea\b", _ll))
                            if (work_type == "remote" and _city_anchored
                                    and not _loc_says_remote):
                                # Could be genuinely remote with an HQ address,
                                # or not remote at all. Hybrid is the honest
                                # middle and keeps it out of the Remote filter;
                                # if the description proves otherwise, the
                                # enrich + rescore pass can still lift it.
                                wt, is_remote = "hybrid", False
                            else:
                                wt = work_type
                                is_remote = work_type == "remote"
                        else:
                            is_remote = "remote" in loc.lower()
                            wt = "remote" if is_remote else _detect_work_type(
                                {"title": title, "location": loc, "description": ""})
                        jobs.append({
                            "title": title,
                            "company_name": company,
                            "company_domain": "",
                            "location": loc,
                            "is_remote": is_remote,
                            "work_type": wt,
                            "description": "",
                            "salary_min": 0,
                            "salary_max": 0,
                            "source": "linkedin",
                            "source_url": url,
                            # No external apply link is reachable without login.
                            "direct_apply_url": "",
                            "posted_at": posted_at,
                            "is_direct_apply": False,
                            "search_profile_id": profile_id,
                        })
                    except Exception as e:
                        logger.debug(f"[LinkedInGuest] card skip: {e}")
                        continue

                # Insert this page NOW so pagination depth can adapt to what is
                # actually new. LinkedIn holds 150+ remote "data analyst" jobs
                # posted in the last 24h; a fixed 2 pages captured ~20 of them.
                # Going deep unconditionally would burn proxy bandwidth
                # re-fetching known jobs, so keep going while pages produce new
                # rows and stop when two in a row do not — deep on a Monday
                # morning, nearly free on a quiet afternoon.
                page_new = 0
                for job in jobs[page_start_idx:]:
                    try:
                        if await insert_job(job):
                            inserted.append(job)
                            page_new += 1
                    except Exception as e:
                        logger.debug(f"[LinkedInGuest] insert skip: {e}")
                if strict is not None:
                    strict["last_page_new"] = page_new
                    strict["last_page_cards"] = len(cards)
                empty_streak = empty_streak + 1 if page_new == 0 else 0
                if empty_streak >= 2:
                    break
                # v2.67.0 free mode: every card on a page is read; the next page
                # only when this one was full and still had something new
                # (newest-first order is not proven strict - Codex review).
                if strict is not None and (len(cards) < 10 or page_new == 0):
                    break

                await asyncio.sleep(LI_FREE_GAP if strict is not None else 1.0)  # polite between pages
    except Exception as e:
        logger.error(f"[LinkedInGuest] '{search_term}': {e}")

    logger.info(
        f"[LinkedInGuest] '{search_term}'"
        f"{'/' + work_type if work_type else ''}: {len(jobs)} US cards, "
        f"+{len(inserted)} new"
    )
    return inserted


# v2.64.0 free LinkedIn (no proxy). Measured 18 Dec: one guest search from
# Railway's own IP answered 200 with 10 cards (v2.39.0 had seen 403s). A single
# datacenter IP cannot carry the old proxy volume (3 workers x 6 terms x 12
# pages), so: remote only, posted in the last hour, at most LI_FREE_MAX_REQUESTS
# a pass, one at a time, LI_FREE_GAP apart; the first block rests LinkedIn
# (30 min doubling to 6 h, cleared by a clean pass).
# v2.64.1, measured live: first pass got 7 x 200 (70 cards, 28 new) then a 429
# on request 8 at 3 s spacing. So: 6 a pass, 6 s apart, and after a refusal the
# budget halves per strike until a clean pass clears it.
# v2.67.0 "new only" (owner, 18 Dec: older jobs are dropped anyway): ONE search
# for all profile titles at once ("A" OR "B" ...), newest first, posted in the
# last 15 minutes, every 10 minutes (overlap so nothing slips between passes),
# stopping at the first card we already have. ~6 requests an hour in total
# instead of per-title bursts (which drew 429 after 2-7 requests).
LI_FREE_MAX_REQUESTS = 3          # 1 job-page check + up to 2 search pages
LI_FREE_PAGES = 2
LI_FREE_GAP = 6.0
LI_FREE_WINDOW_SECONDS = 900
LI_FREE_WINDOW_MAX = 24 * 3600    # after a long rest, read back at most a day
LI_FREE_PACE_MIN = 600.0          # learned gap between passes: floor 10 min
LI_FREE_PACE_MAX = 3600.0         # ... ceiling 60 min
LI_FREE_PACE_CLEAN = 3            # clean passes in a row before the gap shrinks
LI_FREE_MAX_TITLES = 12           # longer OR lists rotate through the titles
LI_FREE_REST_FIRST = 1800.0
LI_FREE_REST_MAX = 6 * 3600.0
_LI_FREE = {"until": 0.0, "strikes": 0, "cycle": 0}


def _li_retry_after(resp) -> int:
    """Seconds LinkedIn asked us to wait: Retry-After as seconds or as an HTTP
    date (both are legal - Codex review of 2.67.0). 0 when absent or unreadable."""
    raw = (resp.headers.get("retry-after") or "").strip()
    if not raw:
        return 0
    if raw.isdigit():
        return int(raw)
    try:
        from email.utils import parsedate_to_datetime
        when = parsedate_to_datetime(raw)
        if when.tzinfo is None:
            when = when.replace(tzinfo=timezone.utc)
        return max(0, int((when - datetime.now(timezone.utc)).total_seconds()))
    except (TypeError, ValueError, IndexError):
        return 0
import rest_store as _rest_store
_LI_FREE.update(_rest_store.load("linkedin").get("state") or {})   # v2.66.0

# v2.66.0, agreed with Codex: the guest list has no apply-method flag, the job
# page does (_li_apply_is_offsite). After its searches a pass spends what is
# left of its budget (at most LI_FREE_DETAIL_MAX) reading the job pages of the
# best new LinkedIn rows: employer-site apply -> direct apply; Easy Apply stays a
# board row; the description feeds scoring. Same budget, same breaker.
LI_FREE_DETAIL_MAX = 1
LI_FREE_DETAIL_HOURS = 3
LI_FREE_DETAIL_MIN_RELEVANCE = 70
_LI_DETAIL_TRIED: set = set()
_LI_BLOCK_MARKERS = ("/checkpoint/challenge", "/uas/login", 'id="authwall"',
                     'name="session_password"')


async def _li_free_details(n: int, stats) -> None:
    from database import get_db, _write_lock, MAX_DESCRIPTION_CHARS, update_job_status
    db = await get_db()
    try:
        cur = await db.execute(
            "SELECT id, source_url FROM jobs WHERE source = 'linkedin' "
            "AND (description IS NULL OR description = '') AND status NOT IN ('hidden') "
            "AND scored_at IS NOT NULL AND scored_at != '' AND relevance_score >= ? "
            "AND datetime(substr(first_seen_at, 1, 19)) >= datetime('now', ?) "
            "ORDER BY relevance_score DESC, first_seen_at DESC LIMIT 20",
            (LI_FREE_DETAIL_MIN_RELEVANCE, f"-{LI_FREE_DETAIL_HOURS} hours"))
        rows = [dict(r) for r in await cur.fetchall()
                if r["id"] not in _LI_DETAIL_TRIED and r["source_url"]][:n]
    finally:
        await db.close()
    if not rows:
        return
    headers = {
        "User-Agent": ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                       "AppleWebKit/537.36 (KHTML, like Gecko) "
                       "Chrome/126.0 Safari/537.36"),
        "Accept": "text/html,application/xhtml+xml",
        "Accept-Language": "en-US,en;q=0.9",
    }
    # v2.66.2 (Codex review): redirects are NOT followed, so one row is exactly
    # one request and the budget and spacing hold. A redirect is judged from its
    # Location: login/authwall/checkpoint = block; expired or away from the job
    # = gone; to another /jobs/view/ page = skipped this pass.
    async with httpx.AsyncClient(timeout=30, headers=headers, follow_redirects=False) as client:
        for i, row in enumerate(rows):
            if i:
                await asyncio.sleep(LI_FREE_GAP)   # spacing on every path (Codex review)
            _LI_DETAIL_TRIED.add(row["id"])
            stats["requests"] += 1
            stats["detail"] += 1
            try:
                resp = await client.get(row["source_url"])
            except Exception:
                stats["error"] += 1
                break
            if resp.is_redirect:
                loc = resp.headers.get("location", "")
                if any(k in loc for k in ("authwall", "/login", "checkpoint", "/uas/")):
                    stats["blocked"] = 302
                    logger.warning(f"[LinkedIn] detail: redirect to {loc[:80]} - stopping")
                    break
                if "expired_jd_redirect" in loc:
                    await update_job_status(row["id"], "hidden")
                    stats["detail_gone"] += 1
                    continue
                # Anything else (another job page, unknown target): skip this
                # pass, never hide a job on a guess (Codex review of 2.66.2).
                stats["detail_moved"] += 1
                continue
            final = str(resp.url)
            if resp.status_code == 404:
                await update_job_status(row["id"], "hidden")
                stats["detail_gone"] += 1
                continue
            # v2.66.1: a real guest job page carries a sign-in pop-up, so login
            # markers alone are not a block (pass 1 on 16:45 stopped on a 200
            # /jobs/view/ page). A page holding the job description is a job
            # page; markers count only when the description is missing.
            _has_desc = bool(_LI_DESC_RE.search(resp.text) or _LI_DESC_FALLBACK_RE.search(resp.text))
            if (resp.status_code != 200 or "authwall" in final or "/login" in final
                    or "checkpoint" in final
                    or (not _has_desc and any(m in resp.text for m in _LI_BLOCK_MARKERS))):
                stats["blocked"] = resp.status_code if resp.status_code != 200 else "challenge"
                _ra = _li_retry_after(resp)
                if _ra:
                    stats["retry_after"] = max(stats.get("retry_after", 0), _ra)
                logger.warning(f"[LinkedIn] detail: HTTP {resp.status_code} at {final[:80]} - stopping")
                break
            if "expired_jd_redirect" in final or "/jobs/view/" not in final:
                await update_job_status(row["id"], "hidden")
                stats["detail_gone"] += 1
                continue
            offsite = _li_apply_is_offsite(resp.text)
            stats["detail_offsite" if offsite else "detail_easy_apply"] += 1
            m = _LI_DESC_RE.search(resp.text) or _LI_DESC_FALLBACK_RE.search(resp.text)
            text = ""
            if m:
                text = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", m.group(1))).strip()
            async with _write_lock():
                db = await get_db()
                try:
                    if len(text) >= 80:
                        await db.execute(
                            "UPDATE jobs SET is_direct_apply = ?, description = ?, scored_at = NULL "
                            "WHERE id = ?", (1 if offsite else 0, text[:MAX_DESCRIPTION_CHARS], row["id"]))
                    else:
                        await db.execute("UPDATE jobs SET is_direct_apply = ? WHERE id = ?",
                                         (1 if offsite else 0, row["id"]))
                    await db.commit()
                finally:
                    await db.close()


async def linkedin_free_pass(profiles: list) -> dict:
    """One small, fresh-first LinkedIn pass without a proxy. Returns its stats."""
    import time as _time
    from collections import Counter as _Counter
    now = _time.monotonic()
    if now < _LI_FREE["until"]:
        return {"resting_min": round((_LI_FREE["until"] - now) / 60)}
    # v2.67.2 learned pace. Measured 18 Dec: 1 request at 18:28 answered (8 new),
    # the next 10 min later drew 429 on its first request. The gap between
    # passes doubles on each refusal (10 -> 20 -> 40 -> 60 min) and shrinks by a
    # quarter only after LI_FREE_PACE_CLEAN clean passes in a row, so it settles
    # at the fastest pace LinkedIn tolerates from this address.
    gap = float(_LI_FREE.get("gap") or LI_FREE_PACE_MIN)
    since = _time.time() - float(_LI_FREE.get("last_try_wall") or 0)
    if since < gap - 5:
        return {"pacing_min": round((gap - since) / 60)}
    _LI_FREE["last_try_wall"] = _time.time()
    _LI_FREE["cycle"] += 1
    cycle = _LI_FREE["cycle"]
    stats = _Counter()
    inserted = 0
    profiles = list(profiles or [])
    # Every title of every profile, once, in order; one OR query covers them.
    titles, seen = [], set()
    for profile in profiles:
        for t in (_build_profile_terms(profile) or [profile.get("title", "")]):
            t = (t or "").strip().replace('"', "")
            if t and t.lower() not in seen:
                seen.add(t.lower())
                titles.append(t)
    if not titles:
        return {"inserted": 0, "blocked": None}
    # Every current title's key, taken BEFORE rotation slices the list, so a
    # legacy cursor seeds every group and not only the one searched now.
    all_keys = [t.lower() for t in titles]
    if len(titles) > LI_FREE_MAX_TITLES:
        start = (cycle * LI_FREE_MAX_TITLES) % len(titles)
        titles = [titles[(start + i) % len(titles)] for i in range(LI_FREE_MAX_TITLES)]
    query = " OR ".join(f'"{t}"' for t in titles)
    stats["titles"] = len(titles)
    # Rows take the first profile; the rehome step moves each job to the profile
    # it fits best, as the all-profile ATS sweep already does.
    budget = max(1, LI_FREE_MAX_REQUESTS >> _LI_FREE["strikes"])
    stats["budget"] = budget
    pages = max(1, min(LI_FREE_PAGES, budget - (1 if budget >= 3 else 0)))
    # Codex review: after a rest or a restart the gap since the last good pass
    # can be hours; read back over the whole gap (plus 5 min overlap) so no new
    # job slips between passes. First ever pass: the last hour.
    started_wall = _time.time()
    # Per title (Codex review of 2.67.0): with more titles than one query holds,
    # groups rotate, so each title keeps its own last good search and the window
    # reaches back to the OLDEST one among the titles asked now.
    title_ok = _LI_FREE.setdefault("title_ok", {})
    # A title never searched reads back the first-pass hour - never just to the
    # last pass, which may have searched a different group.
    initial = started_wall - (3600 - 300)
    legacy = float(_LI_FREE.get("last_ok_wall") or 0)
    if legacy and not title_ok:
        # One-time migration from the single pre-per-title cursor: seed EVERY
        # group from it. With rotation that cursor may belong to another group,
        # so then no group gets less than the first-pass hour.
        seed = legacy if len(all_keys) <= LI_FREE_MAX_TITLES else min(legacy, initial)
        title_ok.update(dict.fromkeys(all_keys, seed))
    # Mixed new and old titles: the OLDEST gap wins, so nobody's gap is cut.
    last_ok = min(float(title_ok.get(t.lower()) or initial) for t in titles)
    window = int(round(min(LI_FREE_WINDOW_MAX,
                           max(LI_FREE_WINDOW_SECONDS, started_wall - last_ok + 300))))
    # v2.68.0 (Codex 21 Dec): newest first, 10-20 cards a pass - a window far
    # past the pace only re-lists the same cards. Weekend: it grew to 665 min.
    # Cap at twice the learned gap (+5 min), never below the first-pass hour;
    # the gap doubles after refusals, so recovery still reaches back further.
    if gap > 0:                       # no learned pace (pacing off) = no cap
        window = min(window, int(max(3600, 2 * gap + 300)))
    stats["window_min"] = round(window / 60)
    rows = await scrape_linkedin_guest(query, "United States", profiles[0].get("id"), pages=pages,
                                       work_type="remote", seconds=window, strict=stats)
    inserted += len(rows)
    search_requests = stats["requests"]
    # Every page we were allowed was full and still bringing new jobs: there may
    # be more in the window than the budget reads. Say so, never hide it.
    # Judged on the LAST page (Codex 21 Dec): a full final page that still had
    # new jobs, not new jobs anywhere plus a card total.
    if (not stats.get("blocked") and search_requests == pages
            and stats.get("last_page_cards", 0) >= 10 and stats.get("last_page_new", 0) > 0):
        stats["saturated"] = 1
        logger.warning(f"[LinkedIn] window of {stats['window_min']} min filled all {pages} "
                       f"page(s) - some new jobs may be beyond the budget")
    # A job-page check only when the search was a single request and the budget
    # still has room: new jobs come first.
    left = budget - stats["requests"]
    if stats["requests"] <= 1 and left > 0 and not stats.get("blocked"):
        await asyncio.sleep(LI_FREE_GAP)
        try:
            await _li_free_details(min(LI_FREE_DETAIL_MAX, left), stats)
        except Exception as e:
            logger.warning(f"[LinkedIn] detail step skipped: {e}")
    blocked = stats.pop("blocked", None)
    retry_after = stats.pop("retry_after", 0)
    if blocked:
        # Our own back-off is capped; LinkedIn's requested wait is honoured in
        # full (Codex review), with a 7-day sanity bound on a garbled header.
        rest = min(LI_FREE_REST_MAX, LI_FREE_REST_FIRST * (2 ** _LI_FREE["strikes"]))
        rest = max(rest, min(float(retry_after), 7 * 86400.0))
        _LI_FREE["strikes"] += 1
        _LI_FREE["until"] = _time.monotonic() + rest
        stats["rest_min"] = round(rest / 60)
        _LI_FREE["gap"] = min(LI_FREE_PACE_MAX, gap * 2)     # learned pace slows
        _LI_FREE["clean"] = 0
    elif stats["200"] and not stats["error"]:
        _LI_FREE["strikes"] = 0
        _LI_FREE["clean"] = int(_LI_FREE.get("clean") or 0) + 1
        if _LI_FREE["clean"] >= LI_FREE_PACE_CLEAN:        # ... and speeds up slowly
            _LI_FREE["gap"] = max(LI_FREE_PACE_MIN, gap * 0.75)
            _LI_FREE["clean"] = 0
        if stats.get("saturated"):
            # The window held more than the budget read: these titles are NOT
            # covered. Keep each cursor (a new title keeps the first-pass hour)
            # so the next pass reads back over the same gap, up to the 1-day cap.
            for t in titles:
                title_ok.setdefault(t.lower(), initial)
        else:
            _LI_FREE["last_ok_wall"] = started_wall
            for t in titles:
                title_ok[t.lower()] = started_wall
    stats["next_gap_min"] = round(float(_LI_FREE.get("gap") or LI_FREE_PACE_MIN) / 60)
    logger.info(f"[LinkedIn] free pass {cycle} done: inserted={inserted} blocked={blocked} "
                f"stats={dict(stats)}")
    _rest_store.save("linkedin", {"state": _LI_FREE})
    return {"inserted": inserted, "blocked": blocked, **stats}


_LI_DESC_RE = re.compile(
    r'class="[^"]*show-more-less-html__markup[^"]*"[^>]*>(.*?)</div>', re.S)
_LI_DESC_FALLBACK_RE = re.compile(
    r'class="[^"]*description__text[^"]*"[^>]*>(.*?)</section>', re.S)


# A LinkedIn posting that applies on the EMPLOYER's site carries an offsite
# marker; an Easy Apply posting does not, because you apply inside LinkedIn.
# The guest list page exposes no such flag and the f_AL filter is ignored by
# that endpoint, so the detail page is the only place this is knowable — and
# the enrich pass already fetches it, so detection is free.
_LI_OFFSITE_RE = re.compile(
    r"offsite-apply-icon|apply-link-offsite|apply-link-offsite_", re.I)


def _li_apply_is_offsite(html_text: str) -> bool:
    return bool(_LI_OFFSITE_RE.search(html_text or ""))


async def enrich_missing_descriptions(limit: int = 12) -> int:
    """Backfill descriptions for rows that arrived without one.

    LinkedIn's guest feed gives title/company/location but no description, and
    without a description the skill-signature rescue cannot fire — that rescue
    is the whole mechanism for catching a role whose TITLE hides it
    ("Solutions Engineer" that is really a data analyst). 552 LinkedIn rows had
    an empty description.

    Deliberately narrow, because a LinkedIn job page is ~300KB and this runs
    through the metered residential proxy:
      - only rows still visible (a hidden job is not worth 300KB),
      - only rows whose score sits in the ambiguous band, where a description
        can actually change the verdict; an 80+ title match needs no help,
      - a hard per-pass cap.
    Clearing scored_at re-queues the row so the Scoring worker re-judges it
    WITH the description.
    """
    from database import get_db
    db = await get_db()
    try:
        cur = await db.execute(
            "SELECT id, source_url FROM jobs "
            "WHERE (description IS NULL OR description = '') "
            "  AND source = 'linkedin' "
            "  AND status NOT IN ('hidden') "
            "  AND relevance_score BETWEEN 25 AND 95 "
            "ORDER BY first_seen_at DESC LIMIT ?",
            (limit,),
        )
        rows = [dict(r) for r in await cur.fetchall()]
    finally:
        await db.close()

    if not rows:
        # Say so explicitly. Returning 0 silently here is why this worker looked
        # dead while /api/debug/pipeline reported 207 in-band rows waiting.
        logger.info("[Enrich] no candidate rows matched "
                    "(linkedin + no description + visible + relevance 25-79)")
        return 0
    logger.info(f"[Enrich] {len(rows)} candidates this pass")

    headers = {
        "User-Agent": ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                       "AppleWebKit/537.36 (KHTML, like Gecko) "
                       "Chrome/126.0 Safari/537.36"),
        "Accept": "text/html,application/xhtml+xml",
        "Accept-Language": "en-US,en;q=0.9",
    }
    client_kwargs: dict = {"timeout": 30, "headers": headers,
                           "follow_redirects": True}
    if settings.proxy_url:
        client_kwargs["proxy"] = settings.proxy_url

    updated = 0
    expired = 0
    offsite = 0
    easy_apply = 0
    # Reason counters. Without these a pass that processes rows and updates
    # none is indistinguishable from a worker that never ran — the exact
    # failure mode that hid fetch_greenhouse returning 0 for every board.
    reasons = {"http": 0, "no_match": 0, "too_short": 0, "error": 0, "no_url": 0}
    async with httpx.AsyncClient(**client_kwargs) as client:
        for row in rows:
            url = row.get("source_url") or ""
            if not url:
                reasons["no_url"] += 1
                continue
            try:
                resp = await client.get(url)
                if resp.status_code != 200:
                    reasons["http"] += 1
                    logger.debug(f"[Enrich] HTTP {resp.status_code} for job {row['id']}")
                    continue

                # An expired posting does not 404 — LinkedIn silently redirects
                # to an unrelated search page tagged expired_jd_redirect. Those
                # rows are dead links sitting in the feed, so hide them rather
                # than scraping a search page into the description field.
                final_url = str(resp.url)
                if "expired_jd_redirect" in final_url or "/jobs/view/" not in final_url:
                    from database import update_job_status
                    await update_job_status(row["id"], "hidden")
                    expired += 1
                    await asyncio.sleep(1.2)
                    continue

                # Record how this job is applied to while we have the page.
                _offsite = _li_apply_is_offsite(resp.text)
                try:
                    from database import _write_lock as _wl2, get_db as _gdb
                    async with _wl2():
                        _d = await _gdb()
                        try:
                            await _d.execute(
                                "UPDATE jobs SET is_direct_apply = ? WHERE id = ?",
                                (1 if _offsite else 0, row["id"]))
                            await _d.commit()
                        finally:
                            await _d.close()
                    if _offsite:
                        offsite += 1
                    else:
                        easy_apply += 1
                except Exception as e:
                    logger.debug(f"[Enrich] apply-method write {row['id']}: {e}")

                m = _LI_DESC_RE.search(resp.text) or _LI_DESC_FALLBACK_RE.search(resp.text)
                if not m:
                    reasons["no_match"] += 1
                    if reasons["no_match"] == 1:
                        # Log the shape of the page once so a markup change or
                        # an auth wall is diagnosable without a local repro.
                        snippet = re.sub(r"\s+", " ", resp.text[:300])
                        logger.warning(
                            f"[Enrich] no description matched for job {row['id']} "
                            f"({len(resp.text)}b, url={str(resp.url)[:90]}) :: {snippet[:160]}")
                    continue
                text = re.sub(r"<[^>]+>", " ", m.group(1))
                text = re.sub(r"\s+", " ", text).strip()
                if len(text) < 80:
                    reasons["too_short"] += 1
                    continue

                from database import MAX_DESCRIPTION_CHARS, _write_lock
                async with _write_lock():
                    db = await get_db()
                    try:
                        await db.execute(
                            "UPDATE jobs SET description = ?, scored_at = NULL "
                            "WHERE id = ?",
                            (text[:MAX_DESCRIPTION_CHARS], row["id"]),
                        )
                        await db.commit()
                    finally:
                        await db.close()
                updated += 1
            except Exception as e:
                reasons["error"] += 1
                logger.debug(f"[Enrich] job {row['id']}: {e}")
            await asyncio.sleep(1.2)   # polite, and keeps bandwidth flat

    if updated or expired:
        logger.info(f"[Enrich] {updated}/{len(rows)} descriptions added "
                    f"(re-queued for scoring), {expired} expired hidden, "
                    f"apply method: {offsite} offsite / {easy_apply} easy-apply")
    elif rows:
        logger.warning(
            f"[Enrich] processed {len(rows)} rows and updated NONE — {reasons}")
    return updated


async def scrape_remoteok(
    search_term: str,
    profile_id: Optional[int] = None,
) -> list[dict]:
    """Scrape remote jobs from RemoteOK (free JSON API, no key needed)."""
    logger.info(f"[RemoteOK] Searching: '{search_term}'")

    jobs = []
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            resp = await client.get(
                "https://remoteok.com/api",
                headers={"User-Agent": "ScoutPilot/1.0"},
            )
            data = resp.json()

        # RemoteOK returns all jobs — filter by search term
        search_lower = search_term.lower().replace(" remote", "").strip()
        search_words = search_lower.split()

        for item in data:
            if not isinstance(item, dict) or not item.get("position"):
                continue

            title = item.get("position", "")
            company = item.get("company", "")
            description = item.get("description", "")

            # Match: any search word in title or tags
            title_lower = title.lower()
            tags = " ".join(item.get("tags", [])).lower() if item.get("tags") else ""
            combined = f"{title_lower} {tags}"
            if not any(w in combined for w in search_words):
                continue

            if _is_blocked_company(company):
                continue

            apply_url = item.get("url", "")
            if apply_url and not apply_url.startswith("http"):
                apply_url = f"https://remoteok.com{apply_url}"
            is_direct = _is_direct_url(apply_url)
            posted_at = _normalize_posted_at(item.get("date", ""))

            job = {
                "title": title,
                "company_name": company,
                "company_domain": "",
                "location": item.get("location", "Remote"),
                "is_remote": True,
                "work_type": "remote",
                "description": re.sub(r"<[^>]+>", " ", description).strip()[:10000],
                "salary_min": 0,
                "salary_max": 0,
                "source": "remoteok",
                "source_url": apply_url,
                "direct_apply_url": apply_url if is_direct else "",
                "posted_at": posted_at,
                "is_direct_apply": is_direct,
                "search_profile_id": profile_id,
            }

            was_inserted = await insert_job(job)
            if was_inserted:
                jobs.append(job)

        logger.info(f"[RemoteOK] Matched {len(jobs)} new jobs for '{search_term}'")
    except Exception as e:
        logger.error(f"[RemoteOK] Error: {e}")

    return jobs


# ── Arbeitnow shared feed ───────────────────────────────────────────────────
# Arbeitnow's endpoint takes only `page` — there is NO search parameter. It is a
# single global feed that we filter client-side. Fetching it once per search
# term meant N identical round-trips per cycle, which is what was producing the
# constant HTTP 429s. Fetch once, share across every term in the cycle.
_ARBEITNOW_TTL = 600  # seconds
_arbeitnow_cache: dict = {"at": 0.0, "items": []}
_arbeitnow_lock: Optional[asyncio.Lock] = None


async def _arbeitnow_feed() -> list[dict]:
    """Return the Arbeitnow global feed, cached for _ARBEITNOW_TTL seconds."""
    global _arbeitnow_lock
    if _arbeitnow_lock is None:
        _arbeitnow_lock = asyncio.Lock()

    now = time.monotonic()
    if _arbeitnow_cache["items"] and (now - _arbeitnow_cache["at"]) < _ARBEITNOW_TTL:
        return _arbeitnow_cache["items"]

    async with _arbeitnow_lock:
        # Re-check: another coroutine may have refreshed while we waited.
        now = time.monotonic()
        if _arbeitnow_cache["items"] and (now - _arbeitnow_cache["at"]) < _ARBEITNOW_TTL:
            return _arbeitnow_cache["items"]

        headers = {"User-Agent": "ScoutPilot/1.0 (job search aggregator)"}
        all_items: list[dict] = []
        async with httpx.AsyncClient(timeout=30, headers=headers) as client:
            for page_num in range(1, 4):
                try:
                    resp = await client.get(
                        "https://www.arbeitnow.com/api/job-board-api",
                        params={"page": page_num},
                    )
                    if resp.status_code == 429:
                        logger.warning("[Arbeitnow] 429 — backing off, serving stale feed")
                        break
                    if resp.status_code != 200:
                        logger.error(f"[Arbeitnow] HTTP {resp.status_code} on page {page_num}")
                        break
                    page_items = resp.json().get("data", [])
                    if not page_items:
                        break
                    all_items.extend(page_items)
                    await asyncio.sleep(0.4)  # be polite between pages
                except Exception as e:
                    logger.warning(f"[Arbeitnow] Page {page_num} error: {e}")
                    break

        if all_items:
            _arbeitnow_cache["items"] = all_items
            _arbeitnow_cache["at"] = time.monotonic()
            logger.info(f"[Arbeitnow] feed refreshed: {len(all_items)} items")
        return _arbeitnow_cache["items"]


async def scrape_arbeitnow(
    search_term: str,
    profile_id: Optional[int] = None,
) -> list[dict]:
    """Scrape jobs from Arbeitnow (free API, remote-friendly, no key needed)."""
    logger.info(f"[Arbeitnow] Searching: '{search_term}'")

    jobs = []
    try:
        all_items = await _arbeitnow_feed()

        search_lower = search_term.lower().replace(" remote", "").strip()
        search_words = search_lower.split()

        for item in all_items:
            title = item.get("title", "")
            company = item.get("company_name", "")

            title_lower = title.lower()
            tags = " ".join(item.get("tags", [])).lower() if item.get("tags") else ""
            combined = f"{title_lower} {tags}"
            if not any(w in combined for w in search_words):
                continue

            if _is_blocked_company(company):
                continue

            apply_url = item.get("url", "")
            is_direct = _is_direct_url(apply_url)
            is_remote = item.get("remote", False)
            description = item.get("description", "")
            clean_desc = re.sub(r"<[^>]+>", " ", description).strip()

            job = {
                "title": title,
                "company_name": company,
                "company_domain": "",
                "location": item.get("location", ""),
                "is_remote": is_remote,
                "work_type": "remote" if is_remote else _detect_work_type({"title": title, "location": item.get("location", ""), "description": clean_desc}),
                "description": clean_desc[:10000],
                "salary_min": 0,
                "salary_max": 0,
                "source": "arbeitnow",
                "source_url": apply_url,
                "direct_apply_url": apply_url if is_direct else "",
                "posted_at": _normalize_posted_at(item.get("created_at", "")),
                "is_direct_apply": is_direct,
                "search_profile_id": profile_id,
            }

            was_inserted = await insert_job(job)
            if was_inserted:
                jobs.append(job)

        logger.info(f"[Arbeitnow] Matched {len(jobs)} new jobs for '{search_term}'")
    except Exception as e:
        logger.error(f"[Arbeitnow] Error: {e}")

    return jobs


async def scrape_jobicy(
    search_term: str,
    profile_id: Optional[int] = None,
) -> list[dict]:
    """Scrape remote jobs from Jobicy (free API, no key needed)."""
    logger.info(f"[Jobicy] Searching: '{search_term}'")

    jobs = []
    try:
        headers = {"User-Agent": "ScoutPilot/1.0 (job search aggregator)"}
        # Jobicy: broad fetch, no tag/geo filters (both too restrictive, return 0)
        # Their API returns the latest 50 remote jobs — filter client-side
        async with httpx.AsyncClient(timeout=30, headers=headers) as client:
            # v2.42.0: the feed was fetched UNFILTERED (its 50 newest jobs
            # worldwide) and then matched locally, which is why this source
            # produced zero rows in its whole life. The API takes the search
            # words as `tag` and a `geo` — verified live: tag=data analyst,
            # geo=usa returns 50 US data-analyst rows, most a few days old.
            resp = await client.get(
                "https://jobicy.com/api/v2/remote-jobs",
                params={"count": 50, "geo": "usa",
                        "tag": search_term.lower().replace(" remote", "").strip()},
            )
            if resp.status_code != 200:
                logger.error(f"[Jobicy] HTTP {resp.status_code}: {resp.text[:200]}")
                return []
            data = resp.json()

        search_lower = search_term.lower().replace(" remote", "").strip()
        search_words = search_lower.split()

        for item in data.get("jobs", []):
            title = item.get("jobTitle", "")
            company = item.get("companyName", "")

            if _is_blocked_company(company):
                continue

            # Relevance: any search word in title OR job industry/type
            title_lower = title.lower()
            raw_type = item.get("jobType", "") or ""
            if isinstance(raw_type, list):
                job_type = " ".join(str(t) for t in raw_type).lower()
            else:
                job_type = str(raw_type).lower()
            raw_industry = item.get("jobIndustry", "") or ""
            if isinstance(raw_industry, list):
                industry = " ".join(str(i) for i in raw_industry).lower()
            else:
                industry = str(raw_industry).lower()
            combined = f"{title_lower} {job_type} {industry}"
            if not any(w in combined for w in search_words):
                continue

            apply_url = item.get("url", "")
            is_direct = _is_direct_url(apply_url)
            geo = item.get("jobGeo", "Remote")
            description = item.get("jobDescription", "")
            clean_desc = re.sub(r"<[^>]+>", " ", description).strip()

            salary_min = 0
            salary_max = 0
            try:
                salary_min = int(float(item.get("annualSalaryMin", 0) or 0))
                salary_max = int(float(item.get("annualSalaryMax", 0) or 0))
            except (ValueError, TypeError):
                pass

            job = {
                "title": title,
                "company_name": company,
                "company_domain": "",
                "location": geo,
                "is_remote": True,
                "work_type": "remote",
                "description": clean_desc[:10000],
                "salary_min": salary_min,
                "salary_max": salary_max,
                "source": "jobicy",
                "source_url": apply_url,
                "direct_apply_url": apply_url if is_direct else "",
                "posted_at": _normalize_posted_at(item.get("pubDate", "")),
                "is_direct_apply": is_direct,
                "search_profile_id": profile_id,
            }

            was_inserted = await insert_job(job)
            if was_inserted:
                jobs.append(job)

        logger.info(f"[Jobicy] Matched {len(jobs)} new jobs for '{search_term}'")
    except Exception as e:
        logger.error(f"[Jobicy] Error: {e}")

    return jobs


_HIMALAYAS_TTL = 600  # seconds
_HIMALAYAS_PAGES = 25  # x 20 rows = the newest 500 of a ~100k feed
_himalayas_cache: dict = {"at": 0.0, "items": []}
_himalayas_lock: Optional[asyncio.Lock] = None


async def _himalayas_feed() -> list[dict]:
    """The newest _HIMALAYAS_PAGES x 20 Himalayas jobs, cursor-paged, cached
    for _HIMALAYAS_TTL seconds and shared by every search term.

    v2.42.0: the old read took 100 rows by offset and matched them locally per
    term — of a 102,934-job feed. Six terms x five pages of the same 100 rows,
    and zero rows ever inserted. The API's own note (21 Aug 2026) says to page
    with `cursor` (offset is deprecated); one cached read of the newest 500 is
    what the local match now runs over."""
    global _himalayas_lock
    if _himalayas_lock is None:
        _himalayas_lock = asyncio.Lock()
    async with _himalayas_lock:
        now = time.time()
        if _himalayas_cache["items"] and (now - _himalayas_cache["at"]) < _HIMALAYAS_TTL:
            return _himalayas_cache["items"]
        items: list[dict] = []
        headers = {"User-Agent": "ScoutPilot/1.0 (job search aggregator)"}
        cursor = None
        try:
            async with httpx.AsyncClient(timeout=30, headers=headers) as client:
                for _ in range(_HIMALAYAS_PAGES):
                    params = {"limit": 20}
                    if cursor:
                        params["cursor"] = cursor
                    resp = await client.get("https://himalayas.app/jobs/api", params=params)
                    if resp.status_code == 429:
                        logger.warning("[Himalayas] rate limited — keeping what was read")
                        break
                    if resp.status_code != 200:
                        logger.error(f"[Himalayas] HTTP {resp.status_code}")
                        break
                    data = resp.json()
                    page = data.get("jobs", []) or []
                    if not page:
                        break
                    items.extend(page)
                    cursor = data.get("nextCursor")
                    if not cursor:
                        break
                    await asyncio.sleep(0.2)
        except Exception as e:
            logger.warning(f"[Himalayas] feed read failed after {len(items)} rows: {e}")
        if items:
            _himalayas_cache["items"] = items
            _himalayas_cache["at"] = now
            logger.info(f"[Himalayas] feed refreshed: {len(items)} newest rows")
        return _himalayas_cache["items"]


async def scrape_himalayas(
    search_term: str,
    profile_id: Optional[int] = None,
) -> list[dict]:
    """Scrape remote jobs from Himalayas (free API, no key needed) — matched
    locally against the cached newest-500 feed (see _himalayas_feed)."""
    logger.info(f"[Himalayas] Searching: '{search_term}'")
    jobs = []
    try:
        search_lower = search_term.lower().replace(" remote", "").strip()
        search_words = search_lower.split()
        all_items = await _himalayas_feed()
        for item in all_items:
            # US-only board: the feed says where a job may be worked from.
            # An empty list means anywhere, which includes the US.
            restr = item.get("locationRestrictions") or []
            if isinstance(restr, list) and restr and not any(
                    str(r).strip().lower() in ("united states", "usa", "us", "north america")
                    for r in restr):
                continue
            title = item.get("title", "")
            # Company is under companyName (fall back to companySlug)
            company = item.get("companyName", "") or item.get("companySlug", "") or item.get("company_name", "")

            if _is_blocked_company(company):
                continue

            title_lower = title.lower()
            categories = " ".join(item.get("categories", [])).lower() if item.get("categories") else ""
            combined_him = f"{title_lower} {categories}"
            if not any(w in combined_him for w in search_words):
                continue

            # Live API key for the apply URL is 'applicationLink' (was applicationUrl/url)
            apply_url = item.get("applicationLink", "") or item.get("applicationUrl", "") or item.get("url", "")
            if not apply_url:
                continue
            is_direct = _is_direct_url(apply_url)
            description = item.get("description", "")
            clean_desc = re.sub(r"<[^>]+>", " ", description).strip()

            # Location is 'locationRestrictions' (a list), not 'location'
            loc_raw = item.get("locationRestrictions")
            if isinstance(loc_raw, list):
                location = ", ".join(str(l) for l in loc_raw if l) or "Remote"
            elif isinstance(loc_raw, str) and loc_raw.strip():
                location = loc_raw.strip()
            else:
                location = item.get("location", "Remote") or "Remote"

            # Salary is minSalary/maxSalary (guard against missing/None)
            salary_min = 0
            salary_max = 0
            try:
                salary_min = int(float(item.get("minSalary", 0) or 0))
                salary_max = int(float(item.get("maxSalary", 0) or 0))
            except (ValueError, TypeError):
                pass

            job = {
                "title": title,
                "company_name": company,
                "company_domain": "",
                "location": location,
                "is_remote": True,
                "work_type": "remote",
                "description": clean_desc[:10000],
                "salary_min": salary_min,
                "salary_max": salary_max,
                "source": "himalayas",
                "source_url": apply_url,
                "direct_apply_url": apply_url if is_direct else "",
                "posted_at": _normalize_posted_at(item.get("pubDate", item.get("created_at", ""))),
                "is_direct_apply": is_direct,
                "search_profile_id": profile_id,
            }

            was_inserted = await insert_job(job)
            if was_inserted:
                jobs.append(job)

        logger.info(f"[Himalayas] Fetched {len(all_items)} total, matched {len(jobs)} new jobs for '{search_term}'")
    except Exception as e:
        logger.error(f"[Himalayas] Error: {e}")

    return jobs


async def scrape_weworkremotely(
    search_term: str,
    profile_id: Optional[int] = None,
) -> list[dict]:
    """Scrape remote jobs from WeWorkRemotely RSS feed (free, no key needed)."""
    logger.info(f"[WWR] Searching: '{search_term}'")

    jobs = []
    try:
        import feedparser

        headers = {"User-Agent": "ScoutPilot/1.0 (job search aggregator)"}
        # WWR feeds. Three category feeds (data/business/finance) 301-redirect to
        # dead endpoints, so we ALSO pull the master feed which carries every
        # category (including data/business/finance) and keep the two category
        # feeds that still resolve. follow_redirects handles any 301s cleanly.
        rss_urls = [
            "https://weworkremotely.com/remote-jobs.rss",  # master — all categories
            "https://weworkremotely.com/categories/remote-programming-jobs.rss",
            "https://weworkremotely.com/categories/remote-devops-sysadmin-jobs.rss",
            "https://weworkremotely.com/categories/remote-data-jobs.rss",
            "https://weworkremotely.com/categories/remote-business-exec-management-jobs.rss",
            "https://weworkremotely.com/categories/remote-finance-legal-jobs.rss",
        ]

        search_lower = search_term.lower().replace(" remote", "").strip()
        search_words = search_lower.split()

        # De-dupe by apply URL so the master + category feed overlap doesn't
        # create duplicate jobs within a single run.
        seen_urls = set()

        async with httpx.AsyncClient(timeout=30, headers=headers, follow_redirects=True) as client:
            for rss_url in rss_urls:
                try:
                    resp = await client.get(rss_url)
                    if resp.status_code != 200:
                        continue
                    feed = feedparser.parse(resp.text)

                    for entry in feed.entries:
                        title = entry.get("title", "")
                        # WWR titles often have format "Company: Job Title"
                        parts = title.split(":", 1)
                        if len(parts) == 2:
                            company = parts[0].strip()
                            job_title = parts[1].strip()
                        else:
                            company = ""
                            job_title = title

                        # Match: any search word in title
                        title_lower = job_title.lower()
                        if not any(w in title_lower for w in search_words):
                            continue

                        if _is_blocked_company(company):
                            continue

                        apply_url = entry.get("link", "")
                        # Skip URLs we've already emitted this run (master/category overlap)
                        if apply_url and apply_url in seen_urls:
                            continue
                        if apply_url:
                            seen_urls.add(apply_url)
                        description = entry.get("summary", entry.get("description", ""))
                        clean_desc = re.sub(r"<[^>]+>", " ", description).strip()
                        posted_at = _normalize_posted_at(entry.get("published", ""))

                        job = {
                            "title": job_title,
                            "company_name": company,
                            "company_domain": "",
                            "location": "Remote",
                            "is_remote": True,
                            "work_type": "remote",
                            "description": clean_desc[:10000],
                            "salary_min": 0,
                            "salary_max": 0,
                            "source": "weworkremotely",
                            "source_url": apply_url,
                            "direct_apply_url": apply_url if _is_direct_url(apply_url) else "",
                            "posted_at": posted_at,
                            "is_direct_apply": _is_direct_url(apply_url),
                            "search_profile_id": profile_id,
                        }

                        was_inserted = await insert_job(job)
                        if was_inserted:
                            jobs.append(job)
                except Exception as e:
                    logger.debug(f"[WWR] RSS error for {rss_url}: {e}")

        logger.info(f"[WWR] Matched {len(jobs)} new jobs for '{search_term}'")
    except ImportError:
        logger.warning("[WWR] feedparser not installed — skipping")
    except Exception as e:
        logger.error(f"[WWR] Error: {e}")

    return jobs


async def scrape_usajobs(
    search_term: str,
    location: str = "",
    profile_id: Optional[int] = None,
) -> list[dict]:
    """Scrape US government jobs from USAJobs.gov.
    Requires USAJOBS_API_KEY and USAJOBS_EMAIL env vars.
    Register free at https://developer.usajobs.gov/APIRequest/Index
    """
    api_key = settings.usajobs_api_key
    api_email = settings.usajobs_email or "ai@ridworth.com"
    if not api_key:
        logger.warning("[USAJobs] SKIPPED — no USAJOBS_API_KEY set. Register free at https://developer.usajobs.gov/APIRequest/Index")
        return []

    logger.info(f"[USAJobs] Searching: '{search_term}' location='{location}'")
    jobs = []
    try:
        headers = {
            "User-Agent": api_email,
            "Authorization-Key": api_key,
            "Host": "data.usajobs.gov",
        }
        params = {
            "Keyword": search_term,
            "ResultsPerPage": 50,
        }
        if location:
            params["LocationName"] = location

        async with httpx.AsyncClient(timeout=30, headers=headers) as client:
            resp = await client.get("https://data.usajobs.gov/api/search", params=params)
            if resp.status_code != 200:
                logger.error(f"[USAJobs] HTTP {resp.status_code}: {resp.text[:200]}")
                return []
            data = resp.json()

        items = data.get("SearchResult", {}).get("SearchResultItems", [])
        total = data.get("SearchResult", {}).get("SearchResultCountAll", 0)

        for item in items:
            pos = item.get("MatchedObjectDescriptor", {})
            title = pos.get("PositionTitle", "")
            org = pos.get("OrganizationName", "")
            if _is_blocked_company(org):
                continue

            loc_data = pos.get("PositionLocation", [])
            loc_str = ", ".join(l.get("LocationName", "") for l in loc_data[:3]) if loc_data else ""

            desc = pos.get("UserArea", {}).get("Details", {}).get("MajorDuties", [""])
            if isinstance(desc, list):
                desc = " ".join(desc)
            desc = re.sub(r"<[^>]+>", " ", str(desc))
            desc = re.sub(r"\s+", " ", desc).strip()

            apply_url = pos.get("PositionURI", "")
            posted_at = _normalize_posted_at(pos.get("PublicationStartDate", ""))

            salary_min = 0
            salary_max = 0
            remun = pos.get("PositionRemuneration", [])
            if remun:
                salary_min = int(float(remun[0].get("MinimumRange", 0) or 0))
                salary_max = int(float(remun[0].get("MaximumRange", 0) or 0))

            work_type = _detect_work_type({
                "title": title,
                "location": loc_str,
                "description": desc[:3000],
            })

            job = {
                "title": title,
                "company_name": org,
                "company_domain": "usajobs.gov",
                "location": loc_str,
                "is_remote": work_type == "remote",
                "work_type": work_type,
                "description": desc[:10000],
                "salary_min": salary_min,
                "salary_max": salary_max,
                "source": "usajobs",
                "source_url": apply_url,
                "direct_apply_url": apply_url,
                "posted_at": posted_at,
                "is_direct_apply": True,
                "search_profile_id": profile_id,
            }
            was_inserted = await insert_job(job)
            if was_inserted:
                jobs.append(job)

        direct_count = sum(1 for j in jobs if j.get("is_direct_apply"))
        logger.info(f"[USAJobs] Found {total} total, inserted {len(jobs)} new ({direct_count} direct apply)")
    except Exception as e:
        logger.error(f"[USAJobs] Error: {e}")
    return jobs


async def scrape_jooble(
    search_term: str,
    location: str = "USA",
    profile_id: Optional[int] = None,
) -> list[dict]:
    """Scrape jobs from Jooble (free POST API).
    Requires JOOBLE_API_KEY env var — the partner key goes in the URL path.
    Register free at https://jooble.org/api/about
    """
    api_key = settings.jooble_api_key
    if not api_key:
        logger.warning("[Jooble] SKIPPED — no JOOBLE_API_KEY set. Register free at https://jooble.org/api/about")
        return []

    logger.info(f"[Jooble] Searching: '{search_term}' location='{location}'")
    jobs = []
    try:
        # Jooble API requires partner key in URL path
        api_url = f"https://jooble.org/api/{api_key}"
        payload = {
            "keywords": search_term,
            "location": location,
        }
        async with httpx.AsyncClient(timeout=30) as client:
            resp = await client.post(
                api_url,
                json=payload,
                headers={"Content-Type": "application/json"},
            )
            if resp.status_code != 200:
                logger.warning(f"[Jooble] HTTP {resp.status_code}: {resp.text[:200]}")
                return []
            data = resp.json()

        for item in data.get("jobs", []):
            title = item.get("title", "")
            company = item.get("company", "")
            if _is_blocked_company(company):
                continue

            location_str = item.get("location", "")
            snippet = item.get("snippet", "")
            clean_desc = re.sub(r"<[^>]+>", " ", snippet)
            clean_desc = re.sub(r"\s+", " ", clean_desc).strip()

            apply_url = item.get("link", "")
            is_direct = _is_direct_url(apply_url)
            posted_at = _normalize_posted_at(item.get("updated", ""))

            salary_str = item.get("salary", "")
            salary_min, salary_max = 0, 0

            work_type = _detect_work_type({
                "title": title,
                "location": location_str,
                "description": clean_desc[:3000],
            })

            job = {
                "title": title,
                "company_name": company,
                "company_domain": "",
                "location": location_str,
                "is_remote": work_type == "remote",
                "work_type": work_type,
                "description": clean_desc[:10000],
                "salary_min": salary_min,
                "salary_max": salary_max,
                "source": "jooble",
                "source_url": apply_url,
                "direct_apply_url": apply_url if is_direct else "",
                "posted_at": posted_at,
                "is_direct_apply": is_direct,
                "search_profile_id": profile_id,
            }
            was_inserted = await insert_job(job)
            if was_inserted:
                jobs.append(job)

        logger.info(f"[Jooble] Found {len(data.get('jobs', []))} results, inserted {len(jobs)} new")
    except Exception as e:
        logger.error(f"[Jooble] Error: {e}")
    return jobs


async def scrape_adzuna(
    search_term: str,
    location: str = "",
    profile_id: Optional[int] = None,
) -> list[dict]:
    """Scrape jobs from Adzuna (free tier).
    Requires ADZUNA_APP_ID and ADZUNA_APP_KEY env vars.
    Register free at https://developer.adzuna.com/
    """
    app_id = settings.adzuna_app_id
    app_key = settings.adzuna_app_key
    if not app_id or not app_key:
        logger.warning("[Adzuna] SKIPPED — no ADZUNA_APP_ID / ADZUNA_APP_KEY set. Register free at https://developer.adzuna.com/")
        return []

    logger.info(f"[Adzuna] Searching: '{search_term}' location='{location}'")
    jobs = []
    try:
        params = {
            "app_id": app_id,
            "app_key": app_key,
            "what": search_term,
            "results_per_page": 50,
            "max_days_old": 3,
            "sort_by": "date",
        }
        if location:
            params["where"] = location

        async with httpx.AsyncClient(timeout=30) as client:
            resp = await client.get(
                "https://api.adzuna.com/v1/api/jobs/us/search/1",
                params=params,
            )
            if resp.status_code != 200:
                logger.warning(f"[Adzuna] HTTP {resp.status_code}: {resp.text[:200]}")
                return []
            data = resp.json()

        for item in data.get("results", []):
            title = item.get("title", "")
            company = item.get("company", {}).get("display_name", "")
            if _is_blocked_company(company):
                continue

            location_str = item.get("location", {}).get("display_name", "")
            description = item.get("description", "")
            clean_desc = re.sub(r"<[^>]+>", " ", description)
            clean_desc = re.sub(r"\s+", " ", clean_desc).strip()

            apply_url = item.get("redirect_url", "")
            is_direct = _is_direct_url(apply_url)
            posted_at = _normalize_posted_at(item.get("created", ""))

            salary_min = int(item.get("salary_min", 0) or 0)
            salary_max = int(item.get("salary_max", 0) or 0)

            work_type = _detect_work_type({
                "title": title,
                "location": location_str,
                "description": clean_desc[:3000],
            })

            job = {
                "title": title,
                "company_name": company,
                "company_domain": "",
                "location": location_str,
                "is_remote": work_type == "remote",
                "work_type": work_type,
                "description": clean_desc[:10000],
                "salary_min": salary_min,
                "salary_max": salary_max,
                "source": "adzuna",
                "source_url": apply_url,
                "direct_apply_url": apply_url if is_direct else "",
                "posted_at": posted_at,
                "is_direct_apply": is_direct,
                "search_profile_id": profile_id,
            }
            was_inserted = await insert_job(job)
            if was_inserted:
                jobs.append(job)

        total = data.get("count", 0)
        logger.info(f"[Adzuna] Found {total} total, inserted {len(jobs)} new")
    except Exception as e:
        logger.error(f"[Adzuna] Error: {e}")
    return jobs


async def scrape_careerjet(
    search_term: str,
    location: str = "USA",
    profile_id: Optional[int] = None,
) -> list[dict]:
    """Scrape jobs from CareerJet (v4 JSON API).
    Requires CAREERJET_AFFID env var (affiliate ID from partner registration).
    Register free at https://www.careerjet.com/partners/api
    """
    affid = settings.careerjet_affid
    if not affid:
        logger.warning("[CareerJet] SKIPPED — no CAREERJET_AFFID set. Register free at https://www.careerjet.com/partners/api")
        return []

    logger.info(f"[CareerJet] Searching: '{search_term}' location='{location}'")
    jobs = []
    try:
        params = {
            "locale_code": "en_US",
            "search": search_term,
            "location": location,
            "pagesize": 50,
            "page": 1,
            "sort": "date",
            "user_ip": "162.220.232.183",   # Railway outbound IP — required by API
            "user_agent": "ScoutPilot/1.0",  # Required by API
        }
        async with httpx.AsyncClient(timeout=30) as client:
            resp = await client.get(
                "https://search.api.careerjet.net/v4/query",
                params=params,
                auth=(affid, ""),  # Basic Auth: affid as username, empty password
                headers={
                    "Referer": "https://web-production-e1ffee.up.railway.app",
                    "User-Agent": "ScoutPilot/1.0",
                },
            )
            if resp.status_code != 200:
                logger.warning(f"[CareerJet] HTTP {resp.status_code}: {resp.text[:200]}")
                return []
            data = resp.json()

        for item in data.get("jobs", []):
            title = item.get("title", "")
            company = item.get("company", "")
            if _is_blocked_company(company):
                continue

            location_str = item.get("locations", "")
            description = item.get("description", "")
            clean_desc = re.sub(r"<[^>]+>", " ", description)
            clean_desc = re.sub(r"\s+", " ", clean_desc).strip()

            apply_url = item.get("url", "")
            is_direct = _is_direct_url(apply_url)
            posted_at = _normalize_posted_at(item.get("date", ""))

            salary = item.get("salary", "")

            work_type = _detect_work_type({
                "title": title,
                "location": location_str,
                "description": clean_desc[:3000],
            })

            job = {
                "title": title,
                "company_name": company,
                "company_domain": "",
                "location": location_str,
                "is_remote": work_type == "remote",
                "work_type": work_type,
                "description": clean_desc[:10000],
                "salary_min": 0,
                "salary_max": 0,
                "source": "careerjet",
                "source_url": apply_url,
                "direct_apply_url": apply_url if is_direct else "",
                "posted_at": posted_at,
                "is_direct_apply": is_direct,
                "search_profile_id": profile_id,
            }
            was_inserted = await insert_job(job)
            if was_inserted:
                jobs.append(job)

        total = data.get("hits", 0)
        logger.info(f"[CareerJet] Found {total} total, inserted {len(jobs)} new")
    except Exception as e:
        logger.error(f"[CareerJet] Error: {e}")
    return jobs


async def scrape_findwork(
    search_term: str,
    profile_id: Optional[int] = None,
) -> list[dict]:
    """Scrape tech/remote jobs from FindWork.dev.
    Requires FINDWORK_TOKEN env var (Bearer token).
    Register free at https://findwork.dev/developers/
    """
    token = settings.findwork_token
    if not token:
        logger.warning("[FindWork] SKIPPED — no FINDWORK_TOKEN set. Register free at https://findwork.dev/developers/")
        return []

    logger.info(f"[FindWork] Searching: '{search_term}'")
    jobs = []
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            resp = await client.get(
                "https://findwork.dev/api/jobs/",
                params={"search": search_term, "sort_by": "relevance"},
                headers={
                    "Authorization": f"Token {token}",
                    "User-Agent": "ScoutPilot/1.0",
                },
            )
            if resp.status_code == 403:
                logger.warning("[FindWork] 403 — token may be invalid or expired")
                return []
            if resp.status_code != 200:
                logger.warning(f"[FindWork] HTTP {resp.status_code}: {resp.text[:200]}")
                return []
            data = resp.json()

        for item in data.get("results", []):
            # FindWork returns explicit JSON nulls for optional fields, so
            # .get(k, "") still yields None. Coerce with `or ""` everywhere.
            title = item.get("role") or ""
            company = item.get("company_name") or ""
            if not title:
                continue
            if _is_blocked_company(company):
                continue

            location_str = item.get("location") or ""
            description = item.get("text") or item.get("description") or ""
            clean_desc = re.sub(r"<[^>]+>", " ", str(description))
            clean_desc = re.sub(r"\s+", " ", clean_desc).strip()

            apply_url = item.get("url") or ""
            is_direct = _is_direct_url(apply_url)
            posted_at = _normalize_posted_at(item.get("date_posted") or "")

            is_remote = bool(item.get("remote") or False)
            work_type = "remote" if is_remote else _detect_work_type({
                "title": title,
                "location": location_str,
                "description": clean_desc[:3000],
            })

            job = {
                "title": title,
                "company_name": company,
                "company_domain": "",
                "location": location_str if location_str else ("Remote" if is_remote else ""),
                "is_remote": is_remote,
                "work_type": work_type,
                "description": clean_desc[:10000],
                "salary_min": 0,
                "salary_max": 0,
                "source": "findwork",
                "source_url": apply_url,
                "direct_apply_url": apply_url if is_direct else "",
                "posted_at": posted_at,
                "is_direct_apply": is_direct,
                "search_profile_id": profile_id,
            }
            was_inserted = await insert_job(job)
            if was_inserted:
                jobs.append(job)

        logger.info(f"[FindWork] Found {len(data.get('results', []))} results, inserted {len(jobs)} new")
    except Exception as e:
        logger.error(f"[FindWork] Error: {e}")
    return jobs


async def scrape_jobicy_rss(
    search_term: str,
    profile_id: Optional[int] = None,
) -> list[dict]:
    """Scrape remote jobs from Jobicy RSS feed (no auth needed, always available).
    This is a secondary Jobicy source using their public RSS feed for broader coverage.
    """
    logger.info(f"[JobicyRSS] Searching: '{search_term}'")
    jobs = []
    try:
        import feedparser
        async with httpx.AsyncClient(timeout=30) as client:
            resp = await client.get(
                "https://jobicy.com/feed/job_feed",
                headers={"User-Agent": "ScoutPilot/1.0"},
            )
            if resp.status_code != 200:
                logger.warning(f"[JobicyRSS] HTTP {resp.status_code}")
                return []

        feed = feedparser.parse(resp.text)
        search_lower = search_term.lower()
        search_words = [w for w in search_lower.replace(" remote", "").strip().split() if len(w) > 2]

        for entry in feed.entries:
            title = entry.get("title", "")
            title_lower = title.lower()
            desc_text = entry.get("summary", "") or entry.get("description", "")
            desc_lower = desc_text.lower()
            # Match if any search word appears in title or description
            if not any(w in title_lower or w in desc_lower for w in search_words):
                continue

            company = ""
            # Jobicy RSS format: "Job Title at Company Name"
            if " at " in title:
                parts = title.split(" at ", 1)
                title = parts[0].strip()
                company = parts[1].strip()
            # Also try " – " separator
            elif " – " in title:
                parts = title.split(" – ", 1)
                title = parts[0].strip()
                company = parts[1].strip()

            if _is_blocked_company(company):
                continue

            clean_desc = re.sub(r"<[^>]+>", " ", desc_text)
            clean_desc = re.sub(r"\s+", " ", clean_desc).strip()

            apply_url = entry.get("link", "")
            is_direct = _is_direct_url(apply_url)
            posted_at = _normalize_posted_at(entry.get("published", ""))

            job = {
                "title": title,
                "company_name": company,
                "company_domain": "",
                "location": "Remote",
                "is_remote": True,
                "work_type": "remote",
                "description": clean_desc[:10000],
                "salary_min": 0,
                "salary_max": 0,
                "source": "jobicy_rss",
                "source_url": apply_url,
                "direct_apply_url": apply_url if is_direct else "",
                "posted_at": posted_at,
                "is_direct_apply": is_direct,
                "search_profile_id": profile_id,
            }
            was_inserted = await insert_job(job)
            if was_inserted:
                jobs.append(job)

        logger.info(f"[JobicyRSS] Parsed {len(feed.entries)} entries, matched {len(jobs)} new for '{search_term}'")
    except ImportError:
        logger.warning("[JobicyRSS] feedparser not installed — skipping")
    except Exception as e:
        logger.error(f"[JobicyRSS] Error: {e}")
    return jobs


async def scrape_himalayas_rss(
    search_term: str,
    profile_id: Optional[int] = None,
) -> list[dict]:
    """Scrape remote jobs from Himalayas RSS feed (no auth needed).
    Free public RSS at https://himalayas.app/jobs/rss — 100 most recent jobs.
    Supplements the Himalayas JSON API with broader coverage.
    """
    logger.info(f"[HimalayasRSS] Searching: '{search_term}'")
    jobs = []
    try:
        import feedparser
        async with httpx.AsyncClient(timeout=30) as client:
            resp = await client.get(
                "https://himalayas.app/jobs/rss",
                headers={"User-Agent": "ScoutPilot/1.0"},
                follow_redirects=True,
            )
            if resp.status_code != 200:
                logger.warning(f"[HimalayasRSS] HTTP {resp.status_code}")
                return []

        feed = feedparser.parse(resp.text)
        if not feed.entries:
            logger.warning(f"[HimalayasRSS] Feed returned 0 entries (bozo={feed.bozo})")
            return []

        search_lower = search_term.lower()
        search_words = [w for w in search_lower.replace(" remote", "").strip().split() if len(w) > 2]

        for entry in feed.entries:
            title = entry.get("title", "")
            title_lower = title.lower()
            desc_text = entry.get("summary", "") or entry.get("description", "")
            desc_lower = desc_text.lower()
            if not any(w in title_lower or w in desc_lower for w in search_words):
                continue

            company = ""
            if " at " in title:
                parts = title.split(" at ", 1)
                title = parts[0].strip()
                company = parts[1].strip()
            elif " - " in title:
                parts = title.rsplit(" - ", 1)
                title = parts[0].strip()
                company = parts[1].strip()

            if _is_blocked_company(company):
                continue

            clean_desc = re.sub(r"<[^>]+>", " ", desc_text)
            clean_desc = re.sub(r"\s+", " ", clean_desc).strip()

            apply_url = entry.get("link", "")
            is_direct = _is_direct_url(apply_url)
            posted_at = _normalize_posted_at(entry.get("published", "") or entry.get("updated", ""))

            job = {
                "title": title,
                "company_name": company,
                "company_domain": "",
                "location": "Remote",
                "is_remote": True,
                "work_type": "remote",
                "description": clean_desc[:10000],
                "salary_min": 0,
                "salary_max": 0,
                "source": "himalayas_rss",
                "source_url": apply_url,
                "direct_apply_url": apply_url if is_direct else "",
                "posted_at": posted_at,
                "is_direct_apply": is_direct,
                "search_profile_id": profile_id,
            }
            was_inserted = await insert_job(job)
            if was_inserted:
                jobs.append(job)

        logger.info(f"[HimalayasRSS] Parsed {len(feed.entries)} entries, matched {len(jobs)} new for '{search_term}'")
    except ImportError:
        logger.warning("[HimalayasRSS] feedparser not installed — skipping")
    except Exception as e:
        logger.error(f"[HimalayasRSS] Error: {e}")
    return jobs


async def scrape_ats_all_profiles(profiles: list, cycle_number: int,
                                  platforms: Optional[list] = None,
                                  shard: int = 0, shards: int = 1) -> int:
    """ATS sweep ONCE for every active profile (3 Oct 2026 cost audit: each
    board was fetched once per profile — 'ashby sweep done 498' twice, 9 s
    apart). Terms are the union of every profile's terms; rows are tagged with
    the first profile and the Scoring worker's _home_profile re-homes a row the
    fetching profile would cap. Never raises."""
    profiles = [p for p in (profiles or []) if p]
    if not profiles:
        return 0
    try:
        import ats_scraper
        seen: set[str] = set()
        terms: list[str] = []
        for p in profiles:
            for t in _build_profile_terms(p):
                if t.lower() not in seen:
                    seen.add(t.lower())
                    terms.append(t)
        # v2.69.0: each profile's own title is searched first on Workday.
        ats_scraper.set_primary_terms([p.get("title") or "" for p in profiles])
        ats_results = await ats_scraper.scrape_all_ats(
            profile_id=profiles[0]["id"], search_terms=terms,
            cycle_number=cycle_number, platforms=platforms,
            shard=shard, shards=shards,
        )
        ats_total = sum(ats_results.values())
        if ats_total > 0:
            logger.info(f"[ATS:all-profiles] +{ats_total} new jobs {ats_results}")
        return ats_total
    except Exception as e:
        logger.error(f"[ATS:all-profiles] block crashed: {e}")
        return 0


def _build_profile_terms(profile: dict) -> list[str]:
    """Build search terms for a profile from title + expanded titles ONLY.

    Keywords (Python, SQL, Tableau, AWS, etc.) are NOT used as standalone
    search terms — sending "Python" to Indeed/LinkedIn returns thousands
    of Software Engineer jobs that have nothing to do with a Data Analyst
    role. Keywords are still used for relevance scoring and as a quality
    boost, but not as search queries. Fixed in v1.9.5.
    """
    title = profile["title"]
    raw_expanded = profile.get("expanded_titles", []) or []
    # Drop generic single-word variants (Developer/Engineer/Manager) that
    # would return unrelated jobs if we sent them as search queries.
    from ai_engine import _sanitize_expansions
    clean = _sanitize_expansions(title, raw_expanded)
    search_terms = [title] + [t for t in clean if t.lower() != title.lower()]
    # Dedup preserving order
    seen = set()
    out = []
    for t in search_terms:
        tl = t.lower()
        if tl in seen:
            continue
        seen.add(tl)
        out.append(t)
    return out[:15] if out else [title]


# ── Global semaphore: only 1 JobSpy call at a time across ALL bots ──
# This prevents IP blocking while letting each profile bot run independently.
# Lazy-init because asyncio.Semaphore must be created inside a running event loop.
_jobspy_semaphore: Optional[asyncio.Semaphore] = None


def _get_jobspy_semaphore() -> asyncio.Semaphore:
    global _jobspy_semaphore
    if _jobspy_semaphore is None:
        _jobspy_semaphore = asyncio.Semaphore(1)
    return _jobspy_semaphore



_GOVJOBS_ITEM = re.compile(r'<li class="job-item"(.*?)</li>', re.S)


async def scrape_governmentjobs(search_term: str, profile_id: Optional[int] = None,
                                max_pages: int = 4) -> list[dict]:
    """GovernmentJobs.com (NEOGOV): ONE keyword search across every US public
    agency (states, counties, cities, universities) — 128 aggregator links in a
    week pointed here. Server-rendered cards: title/link, agency, "City, ST",
    "type | pay | closes". Sorted newest first; a card labelled "New" was just
    posted, so pages are read until the New labels stop (owner's rule: only a
    freshly posted job is worth it). Measured on Railway 24 Sep."""
    import html as _html
    from urllib.parse import quote
    jobs: list[dict] = []
    seen_new = 0
    try:
        async with httpx.AsyncClient(timeout=30, headers={"User-Agent": "Mozilla/5.0"},
                                     follow_redirects=True) as client:
            for page in range(1, max_pages + 1):
                url = (f"https://www.governmentjobs.com/jobs?keyword={quote(search_term)}"
                       f"&sort=PostingDate&isDescendingSort=true&page={page}")
                resp = await client.get(url)
                if resp.status_code != 200:
                    logger.warning(f"[GovJobs] HTTP {resp.status_code} for '{search_term}' p{page}")
                    break
                cards = _GOVJOBS_ITEM.findall(resp.text)
                if not cards:
                    break
                fresh_on_page = 0
                for c in cards:
                    if "new-job-label" not in c:
                        continue
                    fresh_on_page += 1
                    m = re.search(r'class="job-details-link" href="([^"]+)">([^<]+)</a>', c)
                    if not m:
                        continue
                    href, title = m.group(1), _html.unescape(m.group(2)).strip()
                    org = re.search(r'job-organization">([^<]+)<', c)
                    loc = re.search(r'class="job-location">([^<]+)<', c)
                    info = re.findall(r'<div class="primaryInfo">\s*([^<]+?)\s*</div>', c)
                    info_txt = _html.unescape(info[-1]) if info else ""
                    company = _html.unescape(org.group(1)).strip() if org else "Public agency"
                    location = _html.unescape(loc.group(1)).strip() if loc else ""
                    link = "https://www.governmentjobs.com" + href
                    sal = re.findall(r"\$([\d,]+(?:\.\d+)?)", info_txt)
                    smin = smax = 0
                    if sal and "annual" in info_txt.lower():
                        vals = [int(float(x.replace(",", ""))) for x in sal[:2]]
                        smin, smax = vals[0], vals[-1]
                    text = f"{title} {location} {info_txt}".lower()
                    wt = "remote" if ("remote" in text or "telework" in text or "telecommut" in text) else "onsite"
                    job = {
                        "title": title, "company_name": company, "company_domain": "",
                        "location": location, "is_remote": wt == "remote", "work_type": wt,
                        "description": f"{title} — {company}. {info_txt}",
                        "salary_min": smin, "salary_max": smax,
                        "source": "governmentjobs", "source_url": link, "direct_apply_url": link,
                        "posted_at": datetime.now(timezone.utc).isoformat(),
                        "is_direct_apply": True, "search_profile_id": profile_id,
                    }
                    if await insert_job(job):
                        jobs.append(job)
                seen_new += fresh_on_page
                if fresh_on_page == 0:
                    break
    except Exception as e:
        logger.warning(f"[GovJobs] '{search_term}': {e}")
    logger.info(f"[GovJobs] '{search_term}': {seen_new} new-labelled, inserted {len(jobs)}")
    return jobs

_AGG_ROTATION: dict = {}


async def scrape_light_for_profile(profile: dict) -> int:
    """All fast API / light sources for ONE profile (self-contained).
    Used by the independent Light worker AND by _run_profile_bot. Never raises."""
    title = profile["title"]
    profile_id = profile["id"]
    locations = profile.get("locations", [])
    remote_only = profile.get("remote_only", 0)
    effective_locations = locations if locations else (["USA"] if remote_only else [""])
    terms = _build_profile_terms(profile)
    enabled = await get_enabled_sources()

    light_tasks = []
    for term in terms:
        if "remotive" in enabled:
            light_tasks.append(("Remotive", scrape_remotive(term, profile_id)))
        if "remoteok" in enabled:
            light_tasks.append(("RemoteOK", scrape_remoteok(term, profile_id)))

    light_terms = terms[:6]
    for lt in light_terms:
        if "weworkremotely" in enabled:
            light_tasks.append(("WWR", scrape_weworkremotely(lt, profile_id)))
        if "jobicy" in enabled:
            light_tasks.append(("Jobicy", scrape_jobicy(lt, profile_id)))
        if "himalayas" in enabled:
            light_tasks.append(("Himalayas", scrape_himalayas(lt, profile_id)))
        if "arbeitnow" in enabled:
            light_tasks.append(("Arbeitnow", scrape_arbeitnow(lt, profile_id)))
        if "themuse" in enabled:
            light_tasks.append(("TheMuse", scrape_themuse(lt, profile_id)))

    if "usajobs" in enabled:
        for loc in effective_locations:
            light_tasks.append(("USAJobs", scrape_usajobs(title, loc, profile_id)))
    # The keyword aggregators are the freshest source on the board (Adzuna was
    # half of the posted-in-2-days remote rows, 24 Sep), yet each was asked ONE
    # thing every pass: the bare profile title. Same request count now, but the
    # query rotates through every title variant, and on the remote-only board
    # it carries "remote" so every result slot can actually reach the screen.
    _agg_i = _AGG_ROTATION.get(profile_id, 0)
    _AGG_ROTATION[profile_id] = _agg_i + 1
    agg_term = terms[_agg_i % len(terms)] if terms else title
    if settings.remote_only or remote_only:
        agg_term = f"{agg_term} remote"
    if "jooble" in enabled:
        light_tasks.append(("Jooble", scrape_jooble(agg_term, effective_locations[0] if effective_locations else "USA", profile_id)))
    if "adzuna" in enabled:
        light_tasks.append(("Adzuna", scrape_adzuna(agg_term, effective_locations[0] if effective_locations else "", profile_id)))
    if "careerjet" in enabled:
        light_tasks.append(("CareerJet", scrape_careerjet(agg_term, effective_locations[0] if effective_locations else "USA", profile_id)))
    if "governmentjobs" in enabled:
        # No "remote" suffix: public-sector cards rarely say it; the scorer and
        # the work-type label decide.
        gov_term = terms[_agg_i % len(terms)] if terms else title
        light_tasks.append(("GovJobs", scrape_governmentjobs(gov_term, profile_id)))
    if "findwork" in enabled:
        light_tasks.append(("FindWork", scrape_findwork(title, profile_id)))

    for lt in light_terms:
        if "jobicy_rss" in enabled:
            light_tasks.append(("JobicyRSS", scrape_jobicy_rss(lt, profile_id)))
        if "himalayas_rss" in enabled:
            light_tasks.append(("HimalayasRSS", scrape_himalayas_rss(lt, profile_id)))

    if settings.serpapi_key and "google" in enabled:
        light_tasks.append(("SerpApi", scrape_serpapi(title, locations[0] if locations else "", profile_id)))
    if settings.rapidapi_key and "jsearch" in enabled:
        light_tasks.append(("JSearch", scrape_jsearch(title, locations[0] if locations else "", profile_id)))

    total_new = 0
    if light_tasks:
        results = await asyncio.gather(*[t[1] for t in light_tasks], return_exceptions=True)
        for (src, _), result in zip(light_tasks, results):
            if isinstance(result, Exception):
                logger.error(f"[Light:{title}] {src}: {result}")
            elif isinstance(result, list):
                total_new += len(result)
    logger.info(f"[Light:{title}] +{total_new} new jobs")
    return total_new


_indeed_empty_cycles = 0
_indeed_resume_at = 0.0


async def indeed_fast_pass(profiles: list[dict], cycle: int) -> int:
    """One recent page per primary search, then one rotating variant per profile.

    JobSpy sorts Indeed by relevance and returns day-only dates. Bound the
    upstream window instead of treating discovery time as publication time.
    Keep the 48h worker for delayed indexing, other locations and recovery.
    """
    global _indeed_empty_cycles, _indeed_resume_at
    if time.monotonic() < _indeed_resume_at:
        return 0
    if not profiles or "indeed" not in await get_enabled_sources():
        return 0
    searches = {}
    variants = {}
    for profile in profiles:
        terms = _build_profile_terms(profile)
        remote = bool(profile.get("remote_only") or settings.remote_only)
        locations = profile.get("locations") or (["USA"] if remote else [""])
        loc = locations[cycle % len(locations)]
        searches.setdefault((terms[0].casefold(), loc, remote), (terms[0], profile["id"]))
        if len(terms) > 1:
            # Advance only after visiting every location for this variant.
            term = terms[1 + (cycle // len(locations)) % (len(terms) - 1)]
            variants.setdefault((term.casefold(), loc, remote), (term, profile["id"]))
    for key, value in variants.items():
        searches.setdefault(key, value)

    total = 0
    raw_results = asyncio.Event()
    # Queue behind at most the current broad search, not one per title.
    started = time.monotonic()
    async with _get_jobspy_semaphore():
        wait = time.monotonic() - started
        for index, ((_, loc, remote), (term, pid)) in enumerate(searches.items()):
            if index:
                await asyncio.sleep(1.5)
            try:
                jobs = await scrape_jobspy(
                    search_term=term, location=loc, profile_id=pid,
                    results_wanted=100, hours_old=1, sites=["indeed"],
                    timeout=60, is_remote=remote, require_remote=remote, raise_on_timeout=True,
                    raw_results=raw_results,
                )
                total += len(jobs)
            except asyncio.TimeoutError:
                logger.warning("[IndeedFast] timed out, backing off until the next cycle")
                break
            except Exception:
                logger.exception("[IndeedFast] failed search for %s", term)
    # Duplicates still prove that the upstream endpoint returned listings.
    _indeed_empty_cycles = 0 if raw_results.is_set() or total else _indeed_empty_cycles + 1
    if _indeed_empty_cycles >= 3:
        _indeed_resume_at = time.monotonic() + 1800
        _indeed_empty_cycles = 0
        logger.warning("[IndeedFast] three empty responses across full cycles, pausing for 30 min")
    logger.info("[IndeedFast] queue %.1fs, elapsed %.1fs, +%d new",
                wait, time.monotonic() - started, total)
    return total


async def scrape_jobspy_for_profile(profile: dict, cycle_number: int = 0) -> int:
    """JobSpy (Indeed+LinkedIn) for ONE profile (self-contained). Anti-bot: uses
    the global semaphore so only one JobSpy call runs at a time. Never raises."""
    title = profile["title"]
    profile_id = profile["id"]
    locations = profile.get("locations", [])
    remote_only = profile.get("remote_only", 0)
    effective_locations = locations if locations else (["USA"] if remote_only else [""])
    terms = _build_profile_terms(profile)
    enabled = await get_enabled_sources()

    do_indeed = "indeed" in enabled
    # LinkedIn is served by scrape_linkedin_guest() now: the public guest feed
    # costs ~2.9KB/job versus JobSpy's ~200KB (it fetches a description page per
    # job), which is what drained the residential-proxy allowance. Running both
    # would double-scrape the same postings at 70x the bandwidth.
    do_linkedin = False
    if not (do_indeed or do_linkedin):
        return 0
    # Indeed and LinkedIn run as SEPARATE calls so a slow LinkedIn never kills
    # Indeed's results. Indeed: high volume, fast (description is inline).
    # LinkedIn: capped low + descriptions on, so it finishes without timing out.
    #
    # ROTATION (v2.8.0): we can't hammer LinkedIn/Indeed faster without IP bans,
    # so instead of searching only the first 8 correct titles every cycle (leaving
    # the rest never searched), we rotate an 8-term window across cycles. Every
    # profile-correct title gets covered over a few cycles at the SAME request
    # rate — surfacing fresh jobs posted under title variants we'd otherwise miss.
    window = 8
    if len(terms) <= window:
        jobspy_terms = terms
    else:
        start = (cycle_number * window) % len(terms)
        jobspy_terms = [terms[(start + i) % len(terms)] for i in range(window)]
    total_new = 0
    # 24 Sep: every Indeed search returned its newest 200 and inserted 0 —
    # refused as "already have", because Indeed's loose matching hands every
    # analyst-ish query the same top 200. Read up to 1,000 deep, filter to
    # remote with Indeed's own remote flag (not the word in the query), and
    # look back 2 days — the owner's window for a job worth applying to.
    want_remote = bool(remote_only or settings.remote_only)
    for term in jobspy_terms:
        effective_term = term
        for loc in effective_locations:
            if do_indeed:
                async with _get_jobspy_semaphore():
                    try:
                        r = await scrape_jobspy(
                            search_term=effective_term, location=loc,
                            results_wanted=1000, hours_old=48, profile_id=profile_id,
                            sites=["indeed"], fetch_description=True, timeout=240,
                            is_remote=want_remote,
                        )
                        total_new += len(r) if isinstance(r, list) else 0
                    except Exception as e:
                        logger.error(f"[JobSpy:{title}] Indeed '{term}' @ '{loc}': {e}")
                await asyncio.sleep(1.5)
            if do_linkedin:
                async with _get_jobspy_semaphore():
                    try:
                        # fetch_description ON: LinkedIn observed to return only
                        # ~46-68 rows per query anyway, so turning descriptions OFF
                        # bought almost no extra depth — but it stripped the text
                        # that work_type detection and the AI classifier rely on,
                        # causing remote roles to be mislabeled onsite and dropped
                        # from the Remote filter. Descriptions back ON is the better
                        # trade: accurate remote/onsite labels + richer classification.
                        r = await scrape_jobspy(
                            search_term=effective_term, location=loc,
                            # Through the residential proxy LinkedIn works but is
                            # slower: fetch_description costs one extra request
                            # PER JOB, so 100 jobs = 100 proxied round-trips. At
                            # timeout=120 the call was cancelled at 2 minutes and
                            # the results landed 32s later — 100 rows fetched and
                            # thrown away every cycle. Fewer results, longer
                            # window, so the work actually completes.
                            results_wanted=50, hours_old=72, profile_id=profile_id,
                            sites=["linkedin"], fetch_description=True, timeout=300,
                            use_proxy=True,
                        )
                        total_new += len(r) if isinstance(r, list) else 0
                    except Exception as e:
                        logger.error(f"[JobSpy:{title}] LinkedIn '{term}' @ '{loc}': {e}")
                await asyncio.sleep(1.5)
    # Google Jobs (owner asked for it): JobSpy reads the public Google jobs
    # panel, no key. One query per pass, rotating titles; if Google blocks
    # Railway the log says EMPTY and nothing else is affected.
    if settings.google_jobs_enabled:
        gterm = terms[cycle_number % len(terms)] if terms else title
        gq = f"{gterm} {'remote ' if want_remote else ''}jobs in United States since yesterday"
        async with _get_jobspy_semaphore():
            try:
                r = await scrape_jobspy(
                    search_term=gterm, google_search_term=gq, results_wanted=100,
                    hours_old=48, profile_id=profile_id, sites=["google"],
                    fetch_description=True, timeout=120,
                )
                total_new += len(r) if isinstance(r, list) else 0
            except Exception as e:
                logger.error(f"[JobSpy:{title}] Google '{gq}': {e}")
    logger.info(f"[JobSpy:{title}] +{total_new} new jobs")
    return total_new


async def scrape_ats_for_profile(profile: dict, cycle_number: int,
                                 platforms: Optional[list] = None,
                                 shard: int = 0, shards: int = 1) -> int:
    """ATS (Greenhouse/Lever/Ashby/Workday/SmartRecruiters) for ONE profile.
    `platforms` restricts to specific platforms so each can run as its own
    worker. Uses cycle_number for company rotation. Never raises."""
    title = profile["title"]
    try:
        from ats_scraper import scrape_all_ats
        terms = _build_profile_terms(profile)
        ats_results = await scrape_all_ats(
            profile_id=profile["id"], search_terms=terms,
            cycle_number=cycle_number, platforms=platforms,
            shard=shard, shards=shards,
        )
        ats_total = sum(ats_results.values())
        if ats_total > 0:
            logger.info(f"[ATS:{title}] +{ats_total} new jobs {ats_results}")
        return ats_total
    except Exception as e:
        logger.error(f"[ATS:{title}] block crashed: {e}")
        return 0


async def _run_profile_bot(profile: dict, cycle_number: int) -> dict:
    """Run ALL sources once for one profile (manual / one-off path). The
    continuous operation uses independent per-source workers instead."""
    title = profile["title"]
    total_new = 0
    total_new += await scrape_light_for_profile(profile)
    total_new += await scrape_jobspy_for_profile(profile)
    total_new += await scrape_ats_for_profile(profile, cycle_number)
    logger.info(f"[Bot:{title}] DONE — {total_new} new jobs")
    return {"profile": title, "new_jobs": total_new, "errors": []}


async def run_scrape_cycle(profiles: list[dict], cycle_number: int = 1) -> dict:
    """
    Launch independent bots for ALL profiles simultaneously.
    ALL sources fire EVERY cycle — no tier gating.

    Each bot:
      1. Fires ALL light sources in parallel — instant
      2. Queues JobSpy calls through global semaphore (1 at a time)
    """
    logger.info(f"[Scrape] Cycle #{cycle_number} (ALL SOURCES): launching {len(profiles)} independent bots")

    # Launch ALL profile bots concurrently
    bot_results = await asyncio.gather(
        *[_run_profile_bot(p, cycle_number) for p in profiles],
        return_exceptions=True,
    )

    total_new = 0
    all_errors = []
    for i, result in enumerate(bot_results):
        if isinstance(result, Exception):
            err = f"Bot '{profiles[i]['title']}' crashed: {result}"
            all_errors.append(err)
            logger.error(f"[Scrape] {err}")
        elif isinstance(result, dict):
            total_new += result.get("new_jobs", 0)
            all_errors.extend(result.get("errors", []))

    logger.info(f"[Scrape] Cycle #{cycle_number} done: {total_new} new jobs, {len(all_errors)} errors")

    # ── ATS AUTO-DISCOVERY ──
    # Every 6 cycles (~30 min) scan recent job URLs to auto-grow the company
    # list. Fully isolated: failures here never touch the scrape result.
    try:
        if cycle_number % 6 == 0:
            from ats_discovery import discover_new_ats_companies
            disc_stats = await discover_new_ats_companies()
            if disc_stats.get("new_verified", 0) > 0:
                logger.info(
                    f"[Scrape] ATS auto-discovery added "
                    f"{disc_stats['new_verified']} new companies"
                )
    except Exception as e:
        logger.error(f"[Scrape] ATS discovery crashed: {e}")

    return {
        "new_jobs": total_new,
        "errors": all_errors,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
