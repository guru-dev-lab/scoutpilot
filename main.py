"""
ScoutPilot — Real-time job intelligence engine.
FastAPI app with background scheduler.
"""

# ──────────────────────────────────────────────
# Build Info — update with each deploy
# ──────────────────────────────────────────────
# Score at or below which score_relevance_fuzzy's role-family fence has
# rejected a job outright — different discipline, and no skill-signature
# evidence in the description to rescue it. Mirrors the cap inside
# ai_engine.score_relevance_fuzzy.
_FAMILY_FENCE_CAP = 22

# Only jobs whose fuzzy score lands between these bounds are worth an AI call.
# Outside the band the answer is already settled: below the low bound the
# role-family fence has rejected it, above the high bound the title is an
# unambiguous match. Mirrors the same gate score_relevance_ai() applies.
_AI_BAND_LOW = 25
_AI_BAND_HIGH = 75

# Boards that make you apply INSIDE them (account wall / "easy apply"). The
# owner's rule: a job board is fine as a source only when its Apply lands on
# the employer's own page. Himalayas and Jobicy do not — clicking Apply lands
# on himalayas.app/signup/talent?redirect=... — so they stay dark, their rows
# are hidden at boot, and ENABLE_SOURCES refuses to light them. v2.42.0 lit
# them by treating "zero rows ever" as a bug without asking why they were off,
# and the owner caught it the same evening: "it does want you apply from their
# site and i dont like that.. its like easy apply".
SIGNUP_WALL_SOURCES = ("himalayas", "himalayas_rss", "jobicy", "jobicy_rss")

BUILD_VERSION = "2.70.1"
BUILD_DATE = "2026-12-22"
RECENT_CHANGES = [
    {"version": "2.70.1", "date": "2026-12-22", "status": "active", "change": "Codex review of the Workday half-hour trial. (1) A quick look no longer leaves its saved copy of the first page behind: before, the hourly visit 30 minutes later saw 'unchanged' and skipped the deeper pages it would have read. (2) Only a clean hourly visit keeps a company in the trial; quick looks cannot. (3) Failed quick looks (server errors) now count toward the 1-in-10 safety switch, not only bot checks. (4) A second safety switch: if the trial half loses clearly more hourly visits (refused or resting) than the comparison half over 4 sweeps, the trial stops. (5) A stopped trial stays stopped for 7 days, even after a restart. The halves are now fixed, with visits counted per half (wd_sched_*, wd_lost_*)."},
    {"version": "2.70.0", "date": "2026-12-22", "status": "active", "change": "Workday half-hour trial (agreed with Codex). Companies that answered us cleanly in the last day are split in two fixed halves. One half now also gets a quick look 30 minutes after its hourly visit (first page of the main titles only, same shared speed limit), so their new jobs show up sooner; the other half stays hourly for comparison. If more than 1 in 10 quick looks are refused over 4 sweeps, the trial switches itself off. The sweep log counts wd_quick, wd_quick_refused, wd_new_quick, wd_new_pilot and wd_new_control."},
    {"version": "2.69.3", "date": "2026-12-22", "status": "active", "change": "Workday companies that keep putting up a bot check are now asked less often: the wait goes 90 min, 90 min, 3 h, 6 h, 12 h, then once a day, instead of stopping at 6 h. Railway logs on 22 Dec showed 424 of 500 bot checks came on the very first request of a visit, mostly from the same companies every time. One good visit resets the company to normal. The log line now shows the real status code of a refusal (Codex review W7)."},
    {"version": "2.69.2", "date": "2026-12-21", "status": "active", "change": "Codex review of the Workday fix. (1) The 'bot check does not pause everything' rule now applies to Workday only; Workable and Recruitee keep their own handling. (2) A Workday company's refusal record is cleared only when every page asked for came back fine, not when a good page is followed by an error, and a bot check counts as a refusal whatever its status code. (3) Company discovery no longer checks Workday companies during the trial (those checks went around the shared pace); they are set aside, not marked as failed. One switch now controls all Workday discovery."},
    {"version": "2.69.1", "date": "2026-12-21", "status": "active", "change": "First live Workday sweep on 2.69.0 (21:27-21:41 UTC): 17 new jobs (the 15:09 sweep before the fix added 0), refusals down from 24% to 13% of requests, and not one plain 'too fast' refusal. All 41 refusals were Cloudflare bot checks on single companies, and the sweep paused all of Workday 15 seconds for each, so it took 13.6 minutes. Now a bot check benches only that company and the shared pace carries on."},
    {"version": "2.69.0", "date": "2026-12-21", "status": "active", "change": "Workday fix, agreed with Codex. Measured live: our sweep asked Workday about 16 times a second across all its companies; after about 3 seconds Workday refused 10 to 20 unrelated companies within half a second, and each was benched for up to 6 hours, so most of the 2,200 companies sat idle. Lowe's, refused in that burst, answered a single request 12 minutes later, so our server is not banned. Other job tools report the same Workday change from 16-17 November. Now all of Workday shares one polite pace (2 requests a second, slowing down by itself when refused); a first refusal only skips that visit, a second one in a row benches the company (90 minutes doubling to 6 hours), and any wait Workday asks for is honoured in full. Every visit searches each profile's own title first (Data Analyst was never searched on Workday before: the first 4 titles were all from one profile), deeper pages only while there is time, and a slow sweep never skips a group of companies. Refusal logs now record the page, the request count and whether it was a Cloudflare challenge. Workday company discovery is paused during the trial. Existing benches expire on their own."},
    {"version": "2.68.0", "date": "2026-12-21", "status": "active", "change": "Codex review of the weekend. Workable and Recruitee had no speed limit, only a cap on parallel requests, so once refused the sweep raced through the rest of the list in seconds: 73 Workable boards (always the same ones, late in the alphabet) and 71 Recruitee boards refused this morning. Now Workable is read at one board every 2 seconds and all Recruitee boards share one pace of one a second, both slowing down by themselves when refused; a refused Workable board no longer fires a second request; and each sweep starts at a different point in the list so no company is always last. LinkedIn: the posting minute is read from the card (12 minutes ago) where LinkedIn shows it, so we can finally measure how fast we catch LinkedIn jobs; the look-back is capped at twice the current pace instead of growing to 11 hours; and a full page is only called full of new jobs when its last page really had new ones."},
    {"version": "2.67.3", "date": "2026-12-21", "status": "active", "change": "Test route only: the read-only http-probe may now reach Eightfold careers sites (eightfold.ai, jobs.nvidia.com), so we can check from Railway whether HP and NVIDIA, which also post on Workday, answer our server there. No scraping change."},
    {"version": "2.67.2", "date": "2026-12-18", "status": "active", "change": "LinkedIn learns its own pace. Measured live: a pass at 18:28 UTC answered (8 new jobs), the next one 10 minutes later was refused on its first request, so 10 minutes is not safe from our server every time. The gap between passes now starts at 10 minutes, doubles after each refusal (20, 40, at most 60), and shrinks by a quarter after 3 clean passes in a row, settling at the fastest pace LinkedIn accepts. Codex review of 2.67.1: a group of titles never searched reads back a full hour, never just to another group's last search; and when the pages are full the titles keep their old start point so the next pass reads the same gap again. Codex also added a per-source remote freshness breakdown (found within 15 minutes, over 2 hours)."},
    {"version": "2.67.1", "date": "2026-12-18", "status": "active", "change": "Codex review of 2.67.0. (1) LinkedIn's requested wait (Retry-After) is read whether sent as seconds or as a date, on searches and job pages alike, and honoured in full even past our own 6-hour cap. (2) With more titles than one search holds, each title keeps its own last good search, so a rotating group reads back to its own last turn. (3) When every page the budget allows comes back full of new jobs, the pass logs that some new jobs may be beyond the budget, instead of claiming full coverage. Codex research the same evening: third-party guides (not LinkedIn) describe OR, quoted titles and newest-first on the guest search; no published per-address limit exists, so we keep measuring our own."},
    {"version": "2.67.0", "date": "2026-12-18", "status": "active", "change": "LinkedIn long-term plan, owner's rule: only NEW jobs matter (older ones are dropped anyway). One search for every profile title at once (\"A\" OR \"B\" ...), remote, US, newest first, every 10 minutes, about 6 requests an hour instead of a burst of per-title searches that LinkedIn refused after 2 to 7 requests. The search reads back over the time since the last good pass (15 minutes normally, the whole gap after a rest, at most a day). Page 2 only when page 1 was full and still had new jobs. A job page is checked (employer apply link or Easy Apply) only for jobs scoring 70+, one per pass, and only when the search took one request. A slow-down from LinkedIn rests it at least as long as LinkedIn asks. Codex reviewed the plan and shaped the paging and gap rules; redirects to unknown pages no longer hide a job."},
    {"version": "2.66.2", "date": "2026-12-18", "status": "active", "change": "Codex review of 2.66.1: LinkedIn job-page checks no longer follow redirects, so each job costs exactly one request inside the budget and spacing. A redirect to a login page counts as a refusal; an expired or moved-away job is hidden; a redirect to another job page is skipped for this pass. Live result before this release: the check read a job page correctly (Easy Apply, kept as a board row) and a search added 3 new jobs before LinkedIn asked us to slow down again (now resting 60 minutes)."},
    {"version": "2.66.1", "date": "2026-12-18", "status": "active", "change": "LinkedIn job-page check fixes. The first live pass stopped on a real job page (200, the job's own address) because public job pages carry a sign-in pop-up, and that tripped the login-wall check. A page holding the job description is now treated as a job page; login markers count only when the description is missing. Codex review of 2.66.0: every redirect hop counts against the request budget, the 6-second gap applies after gone or expired pages too, and the new tests always use their own temporary folder, never a real database."},
    {"version": "2.66.0", "date": "2026-12-18", "status": "active", "change": "(1) Rest timers now survive restarts: LinkedIn, each Workday company and the platform breaker are written next to the database. Measured: every deploy wiped them, so LinkedIn was asked again while still annoyed (a 429 after 3, then after 1 request) and Workday drew about 465 refusals on each first sweep. (2) LinkedIn apply check, agreed with Codex: each free pass first reads the job page of up to 2 of the best new LinkedIn rows (scored 50+, found in the last 3 hours). Employer-site apply becomes direct apply, Easy Apply stays a board row, and the description goes to scoring. Same request budget and same stop-on-first-refusal guard. (3) Codex review of 2.65.0: discovery no longer probes a platform while it rests, and the breaker needs as many refusals as boards, since one board can refuse twice. Also measured: Rippling blocks its other public endpoint too, and 8 of 10 Workday companies never contacted before refused our first request under every identity, so Workday refusals come from the server address, not our history."},
    {"version": "2.65.0", "date": "2026-12-18", "status": "active", "change": "Two fixes measured from Railway with the new identity check. (1) Workable: its own refusal says it throttles callers who ask for boards that do not exist, and the discovery bot was guessing every company name as a Workable board (most do not exist). Name guessing on Workable stops; Workable boards still come in from real job links. This is what caused 395-468 refusals on cold Workable sweeps. (2) Platform breaker: Rippling refused 261 of 261 boards on every sweep all day with a Cloudflare block page, the same for our identity, desktop Chrome and plain Python, so a disguise cannot fix it. A sweep that every board refuses now rests that platform 6 hours (12, then 24) instead of repeating every 15 minutes; any board answering clears it. TheMuse shows the same Cloudflare challenge for every identity (address-level, not identity)."},
    {"version": "2.64.1", "date": "2026-12-18", "status": "active", "change": "LinkedIn pace, measured: the first free pass got 7 good answers (70 jobs seen, 28 new) and then a slow-down (429) on request 8 at 3 seconds apart. Now 6 requests a pass, 6 seconds apart, and after a slow-down the next passes use half the budget until a clean pass. New read-only check /api/debug/ua-matrix sends the same request as ScoutPilot, as desktop Chrome and as bare Python, so a source that refuses us (TheMuse 403, Rippling 403 on every company, Workable 429) can be tested for whether it filters on identity before anything is disguised."},
    {"version": "2.64.0", "date": "2026-12-18", "status": "active", "change": "LinkedIn is back without a proxy, owner's request. A probe from Railway's own address on 18 Dec got a normal answer with 10 jobs (in September it was refused). One small pass every 5 minutes: remote jobs posted in the last hour, at most 10 requests, one at a time, 3 seconds apart, search titles and the leading profile rotating each pass. The first sign of refusal (error status, a redirect, a login or challenge page) stops the pass and rests LinkedIn 30 minutes, doubling up to 6 hours; a clean pass clears it. Hybrid and onsite LinkedIn stay proxy-only. Rows are board rows, as before. Every pass logs one [LinkedIn] free pass line. Built with Codex, who reviewed it and added the timeout, redirect and challenge guards."},
    {"version": "2.63.1", "date": "2026-12-18", "status": "active", "change": "Diagnostics only: Workday refused about 85% of companies, but from the same server a plain request to a refused company (NVIDIA) answered 200 with 2,000 jobs. A new read-only route tests which part of our request draws the refusal (identification text, request body, accept header), and the probe may now make one request to LinkedIn's public guest job search to see whether free LinkedIn works from Railway at all."},
    {"version": "2.63.0", "date": "2026-12-18", "status": "active", "change": "Owner: jobs older than 3 days are deleted outright (the table held 36,267 rows while the board shows 2 days). A job now goes when it was POSTED or FOUND more than 3 days ago (date-only postings count from the end of that day); saved and applied jobs are always kept. A posting older than 3 days is refused at insert, so a company board that still lists it cannot bring it back as new on the next sweep. The cleanup already runs hourly. The 12-hour Indeed deep pass now asks for 3 days, not 7, and the board Time filter drops the 7- and 30-day options."},
    {"version": "2.62.0", "date": "2026-12-18", "status": "active", "change": "Workday was refusing us: each sweep sent about 2,240 requests and got about 1,800 HTTP 429, so most big-employer Workday boards were never read. The block is per company (one company refused while another on the same Workday cluster answered), and our hourly visit of 4 searches back to back kept renewing it. Now each company gets one request at a time, a second apart; a refusal stops that company for the sweep and rests it 90 minutes (doubling up to 6 hours, cleared the moment it answers) so the block can expire. Workday rotation now follows the clock, so a deploy no longer restarts at the same first quarter of companies. Greenhouse pace capped at the proven 8 requests/s: the self-tuning pace showed 12/s and 9/s both get refused within minutes, while 8/s ran an hour clean."},
    {"version": "2.61.1", "date": "2026-12-18", "status": "active", "change": "Greenhouse pace now finds its own limit. Live: 8 requests/s had 0 refusals, 12/s had 11 (all re-read, nothing missed), and halving to 6/s for an hour made rounds slower than needed. Now a refusal slows us to 75% and every clean 10 minutes adds 1 request/s back (cap 12, floor 3), so the pace settles just under what Greenhouse allows and rounds stay as short as it permits."},
    {"version": "2.61.0", "date": "2026-12-17", "status": "active", "change": "Faster Greenhouse, Ashby and Lever: v2.60.0 proved the polite pace works (all 2,626 Greenhouse boards read each round, 0 refusals), so they are now read every 5 minutes instead of 10 (Greenhouse 12 requests/s, Ashby 10/s, Lever 6/s): a new job there waits about 2.5 minutes on average, 5 at worst. Safety net: if a site starts refusing (HTTP 429), ScoutPilot halves its own pace for an hour on its own (never below a quarter), except in the first 10 minutes after a deploy, when every board is re-read in full. Reviewed by Claude's review agent."},
    {"version": "2.60.0", "date": "2026-12-17", "status": "active", "change": "Greenhouse was refusing us: the v2.59.0 counters showed HTTP 429 on 24-41% of Greenhouse boards each round (four shards started together, ~32 requests in flight, ~2,600 in ten seconds), so a refused board waited for a later round: the 38-minute median. Now one limiter per API host is shared by every sweep (Greenhouse 8 requests/s, 6 in flight; Lever and Ashby 6/6), a 429 pauses the host for its Retry-After (15s default, 2 min cap) and the refused board is read once more at the end of the same pass. Those shard workers now run every 10 minutes start to start, so the slower polite round does not stretch the cadence. Found by Codex's counters, built by Claude, reviewed by Claude's review agent."},
    {"version": "2.59.0", "date": "2026-12-18", "status": "active", "change": "Speed release, written by Codex and reviewed by Claude and its review agent (shared notes): Indeed fast pass every 5 minutes for the last hour (main titles every pass, remote required, pauses 30 minutes after 3 empty passes so a block is never hammered); new jobs are scored ~2 seconds after they land instead of up to a minute; board refresh fixes (bounded catch-up, no repeated heavy refetch, Just Found groups by found time, Found-in-X badge, LinkedIn shown as paused); Workday relative dates (Posted Today / N Days Ago) stored date-only instead of a made-up clock time; debug counts read both time formats; per-request HTTP logs off (Railway was dropping our log lines) and Greenhouse sweeps now log status, cache and shard counters to explain its 38-minute median."},
    {"version": "2.58.1", "date": "2026-12-18", "status": "active", "change": "Freshness meter measures the right thing (agreed with Codex after the first live read): the main view is now jobs POSTED in the last 48h, so it answers how fast fresh jobs are caught. Jobs FOUND in the window stay as a second view with found_late (posted more than 48h before we saw them), which is what dominated v2.58.0: Greenhouse median ~47 days came from old postings at newly added companies. Workday is labelled an estimate (relative Posted N Days Ago)."},
    {"version": "2.58.0", "date": "2026-12-17", "status": "active", "change": "Freshness meter, the scoreboard for the owner's goal of being among the first 20-30 applicants: GET /api/debug/freshness shows, per source, minutes from the employer posting a job to ScoutPilot first seeing it (median, p90, share found within 5/15/30/60/120 minutes), for relevant jobs found in the last 72h, plus the same view for jobs found since the last deploy. Only minute-precise posted times are measured; date-only, missing, unreadable and future times are counted by reason. Planned with Codex in the shared notes and reviewed by it."},
    {"version": "2.57.4", "date": "2026-12-17", "status": "active", "change": "Board fixes found by Codex (patch reviewed by Claude): Just Found now really sorts by when we found the job (the browser re-sorted every view by posted time); the auto-refresh uses the sort, direct-only and saved/applied window the owner picked; an empty board keeps polling instead of stopping forever; stale or overlapping refresh responses are dropped."},
    {"version": "2.57.3", "date": "2026-12-17", "status": "active", "change": "Owner: \"WHY ARE THEY DOWN WHEN YOU JUST FETCHED THEM\". Built In's day labels (Yesterday, N Days Ago) were stored as found-time minus 24h, a made-up clock time, so a Built In job posted yesterday sat ~13h below an Indeed job posted the same day (Indeed dates are date-only and the board ranks them at the next midnight). Day labels are now stored date-only like Indeed's; hour labels stay precise. Boot repair converts the rows already stored."},
    {"version": "2.57.2", "date": "2026-12-17", "status": "active", "change": "Two non-data jobs at 100 on the remote board, owner's report. Data Conversion Analyst (ABC Fitness) on the Data Analyst profile: data conversion and data migration analysts now route to the implementation family, so the fence caps them at 22. Intelligence Analyst (Ideal Innovations) on the Business Intelligence profile: the sanitizer drops Intelligence Analyst from that profile's variants, but the own-variant check still read the raw list, so the title skipped the gate; it now reads the sanitized list. Boot rescore re-judges the board. tests/test_gate_identity.py."},
    {"version": "2.57.1", "date": "2026-12-17", "status": "active", "change": "Built In multi-location cards read the place list from the tooltip instead of storing '5 Locations'."},
    {"version": "2.57.0", "date": "2026-12-17", "status": "active", "change": "Built In (builtin.com) added, owner's request: fast and steady. Its own worker every 5 minutes reads Built In search pages for jobs posted in the last day (remote board: /jobs/remote), three profile titles per profile per pass, rotating so every title is searched in turn. Cards are server-rendered and answer Railway with plain HTTP 200, no proxy. Easy Apply cards (applied inside Built In) are skipped; the rest keep title, company, location, pay, posted time, the page's own summary and top skills. Rows are board rows (Built In asks name and email before forwarding to the employer), like LinkedIn. A mixed workplace label (Remote or Hybrid) is never called remote from the label alone. Every pass logs one [BuiltIn] pass done line. Dry-run check: /api/debug/builtin-probe?q=."},
    {"version": "2.56.0", "date": "2026-10-29", "status": "active", "change": "Remote and relevance, rules only (no AI). Remote: the employer's own text beats an aggregator's Remote flag at insert and in the boot re-derive (Fidelity Smithfield RI: onsite working model, 100% onsite presence); a title or location saying Remote is only overruled by a sentence about this role, and then becomes hybrid. Relevance reads duties: a title carrying Reporting Analyst whose description is accounting (cost reports, GL, GAAP, reconciliations; at most one data tool) is capped at 22 for data profiles. The board is shared, so jobs anyone applied to stay on it."},
    {"version": "2.55.1", "date": "2026-10-04", "status": "active", "change": "Cost cut, second pass. 12 h after v2.55.0 the box averaged 0.25 vCPU / 1.5 GB (from 1.17 / 5.5) and idled at 0.03; the profiler showed 98% idle, so what was left was bursts: the 6-hourly full re-read of every board (0.7 vCPU peaks) and workers on short clocks. BOARD_PRINT_TTL 6 h -> 24 h (ETag 304s catch real changes in between), Scoring 20 s -> 60 s, Workday-Seed live tenant guessing 3 min -> 1 h, Light + Enrich-ATS 5 -> 15 min, JobSpy/Indeed 15 -> 30 min. Intake stayed 2-15 rows an hour through the night, same as before the cut."},
    {"version": "2.55.0", "date": "2026-10-03", "status": "active", "change": "COST CUT. Measured on Railway: 1.17 vCPU and 5.5 GB around the clock (~$78/mo, 87% of the bill) for 2-22 inserted rows an hour. 58% of CPU was re-downloading every ATS board every 1-3 minutes with full descriptions and inserting nothing; the write lock was held 114 s of every 120 s refusing rows the cheap pre-check let through, one new SQLite connection each; every sweep ran once PER PROFILE so each board was fetched twice. Fixes: (1) BoardClient remembers each board's ETag + content print — Greenhouse, Ashby, Lever and SmartRecruiters answer If-None-Match with 304 and 0 bytes, others match on bytes — and an unchanged board reads as an empty payload of the same shape, so nothing is parsed or inserted; a print older than 6 h is ignored so every board is read in full a few times a day. (2) One sweep per platform shard for ALL profiles (union of terms; _home_profile re-homes). (3) Non-US and cross-source refusals moved before the lock, on one shared reader connection, counted under their real reason. (4) Concurrency 32 -> 8 per platform; cadence greenhouse/ashby/lever/smartrecruiters 10 min, workday + enterprise platforms 15 min, small platforms 20 min, JobSpy 15 min. Sweep-done line now reports unchanged boards. Target: <0.2 vCPU, ~1 GB. Rollback tag known-good-2026-10-03-pre-costcut."},
    {"version": "2.54.0", "date": "2026-09-24", "status": "active", "change": "Board quality, from the owner's 2-day remote board: SynergisticIT (training-programme bait, 6 of 81 rows) and RemoteJobsOne (reposter) blocklisted, existing rows hidden at boot. A title naming another kind of job (intern, co-op, apprentice, student, coder, clerk, coordinator, representative, technician, nurse...) is capped at 22 however much Data Analytics it carries, unless the profile itself uses the word."},
    {"version": "2.53.0", "date": "2026-09-24", "status": "active", "change": "JazzHR ({slug}.applytojob.com) added as an ATS platform: fetcher reads the server-rendered board (title, link, location incl. Remote), harvest recognises applytojob links, name-fuzz covers it, seeded with the boards our aggregator jobs linked to."},
    {"version": "2.52.0", "date": "2026-09-24", "status": "active", "change": "GovernmentJobs.com (NEOGOV) added: one keyword search across every US public agency; 128 aggregator jobs in a week linked there. Only cards labelled New (just posted) are taken, pages read until the New labels stop. Chosen by evidence: aggregator_link_hosts in the pipeline diagnostic ranks the career hosts our aggregator jobs link to."},
    {"version": "2.51.0", "date": "2026-09-24", "status": "active", "change": "Workable works again: the v3 POST answers 429 (Cloudflare) to every Railway request, so the fetcher and the discovery check now use the public widget API (/api/v1/widget/accounts/{slug}?details=true), measured 200 JSON from Railway, which also carries the description. /api/debug/http-probe added (allowlisted ATS hosts)."},
    {"version": "2.50.0", "date": "2026-09-24", "status": "active", "change": "Workday-Seed worker: walks a list of ~370 big US employers (banks, insurers, health systems, pharma, retail, telecom, defense, universities), verifies each live with the host+robots.txt finder, and adds only real boards to the Workday roster. 12 per 3-minute pass."},
    {"version": "2.49.0", "date": "2026-09-24", "status": "active", "change": "Indeed: every search returned its newest 200 and inserted 0 (refused as already-have: Indeed hands every analyst query the same top 200). Now reads up to 1,000 deep, uses Indeed's own remote filter, and looks back 2 days. Google Jobs added through JobSpy (free, no key), one rotating query per pass."},
    {"version": "2.48.0", "date": "2026-09-24", "status": "active", "change": "Logins survive deploys. Sessions lived only in memory, so every deploy signed the owner out and the board went blank ('NOTHING SHOWS'). Session ids are now HMAC-signed with a key derived from the site password. Also 2.47.1-2.47.3: unreadable posted dates fall back to scrape time; the date parser no longer strips the timezone '+' (Ashby dates were unreadable, months-old posts looked fresh) with a boot repair for stored rows; Adzuna/Jooble/CareerJet rotate through every title variant with 'remote' instead of the bare title."},
    {"version": "2.47.0", "date": "2026-09-24", "status": "active", "change": "Owner: POSTED and SEEN (when we scraped it) is what brings a job to screen; a job is only worth it in the first ~2 days after posting. The board time window is now measured from the posted date, with the scrape time standing in only when a site gives no posted date, so an old posting found today stays off. Default view: Last 2 Days (posted), sorted Newest Posted. Greenhouse dates come from first_published before updated_at (an edited old job looked new). Jobs are kept 7 days (was 3). tests/test_fresh_window.py."},
    {"version": "2.46.0", "date": "2026-09-24", "status": "active", "change": "FOUND WHY EVERYTHING WAS SLOW. The box sat at ~1 CPU core (the whole budget of one Python thread) all day. /api/debug/profile on Railway: 96% of the event loop in discovery verification and ~70% inside the HTTP client cookie jar (set_cookie, deepvalues, is_expired). One long-lived client touched thousands of company hosts, kept every cookie and rescanned the whole jar on each request, so sweeps crawled (Greenhouse 41/536 companies in 8 minutes), the write lock waited up to 334s, and Scoring/Arbeitnow/JobSpy/Indeed crashed with database is locked. Discovery, ATS sweep, enrichment and probe clients now refuse cookies (none of the public job APIs need them). tests/test_no_cookies.py."},
    {"version": "2.45.0", "date": "2026-09-24", "status": "active", "change": "Sweeps were crawling (Greenhouse 41/536 companies in 8 minutes, Oracle 1/11) with every slot started and not done, while nearly every row seen was a duplicate. insert_job now refuses a row we already hold (hash or URL, indexed read) BEFORE joining the process-wide write queue, and the write lock logs its wait and hold times every 2 minutes ([WriteLock]) so the next stall names its holder."},
    {"version": "2.44.2", "date": "2026-09-24", "status": "active", "change": "Workday discovery learns the board name. Name-guessed tenants were probed as /None/jobs and never joined the roster (Disney, UBS, TransUnion, Roche, MemorialCare seen failing in logs). Wrong board on the real host answers 404, wrong host 422 (measured), so discovery finds the host then tries the 17 board names that cover the roster."},
    {"version": "2.44.1", "date": "2026-09-24", "status": "active", "change": "Oracle Cloud boards searched with the profile titles (finder keyword=) and paged per title, instead of the newest 200 postings of the whole site."},
    {"version": "2.44.0", "date": "2026-09-24", "status": "active", "change": "Workday boards are SEARCHED with the profile titles and paged per title, instead of reading the first 100 postings of the whole board. Abbott has 2,000 postings, 3M 694, Adobe 579; the first 100 at Abbott were Vietnam sales jobs, so ~95% of every big Workday board was never read."},
    {"version": "2.43.3", "date": "2026-09-22", "status": "active", "change": "The head of the board was still showing unjudged rows at the schema default of 50. scored_at is TEXT DEFAULT '' since the v2.1.0 migration, so an unscored row carries '' rather than NULL, and the 2.42.0 feed rule (scored_at IS NOT NULL) matched nothing. Both the feed and the remote_feed diagnostic now require a non-empty scored_at. Seen on the live remote head with 16 rows at exactly 50 from the new platforms while the scorer was still queued behind their first sweep."},
    {"version": "2.43.2", "date": "2026-09-22", "status": "active", "change": "Jobvite from the Railway snippet: each job is one <li class=row> whose whole row is the anchor, with jv-job-list-name and jv-job-list-location divs inside it — parsed that way now (was a table guess, 0 rows). iCIMS confirmed at 88 rows on the probe after 2.43.1. Also: a non-US location is out even when the title says Remote ('Remote, International' in the UK), matching every other fetcher."},
    {"version": "2.43.1", "date": "2026-09-22", "status": "active", "change": "First Railway probes of the new platforms: UKG 12 rows, Oracle 156, ADP 19, Rippling 454, Jobvite 7 parsed; iCIMS 0 although every host answered 200 on three pages. Fixes from the shape logs: UKG's JobLocationType is its workplace field and is now read; Jobvite rows are parsed per table row so the location cell is found wherever it sits; iCIMS anchors are matched in any attribute order with absolute or relative hrefs, and the first response per process is logged with a snippet so the next mismatch is visible in the log, not guessed."},
    {"version": "2.43.0", "date": "2026-09-22", "status": "active", "change": "SEVEN MORE ATS PLATFORMS, owner's instruction ('You need to be scrapping them too thats why we have workers for them too.. whatever you need to do'): UKG Pro (recruiting.ultipro.com JobBoard search), Oracle Cloud Recruiting (recruitingCEJobRequisitions), ADP WorkforceNow (career-center job-requisitions), Rippling (board API), BambooHR (careers/list), Jobvite and iCIMS (server-rendered lists). All in ats_more.py with the same fetcher contract; one worker each; sources registered; careers pages in /api/ats-pages; the harvest recognises their job links (UKG org+board, Oracle host+site, ADP cid+ccId, Rippling/BambooHR/Jobvite slugs, iCIMS hosts) and name-fuzzes the slug-only three. Nothing was probed from a laptop, per the owner ('not here.. on the website and railway'): each fetcher logs the SHAPE of its first response, and GET /api/debug/ats-probe?ats=&slug=&tenant=&site= runs a fetcher for one company with inserts OFF and returns what it parsed — the verification lives on Railway. Rosters start from seed tenants found in public search results and grow through the harvest."},
    {"version": "2.42.2", "date": "2026-09-22", "status": "active", "change": "HIMALAYAS AND JOBICY GO DARK AGAIN, owner's call the same evening: 'it does want you apply from their site and i dont like that.. its like easy apply'. v2.42.0 repaired their fetchers and lit them through ENABLE_SOURCES, repeating the exact mistake the signup-wall block warns about — treating zero rows as a bug without asking why the source was off. The signup-wall list is now module-level (SIGNUP_WALL_SOURCES), ENABLE_SOURCES refuses those keys, and the boot block keeps disabling them and hiding their rows. The fetcher repairs stay in the code for the day a direct link is exposed."},
    {"version": "2.42.1", "date": "2026-09-22", "status": "active", "change": "Data Entry Analyst (100) and AI Training Data Acquisition Analyst (100) were on the remote Data Analyst board: their words contain data + analyst, so they cleared the gate and token_set_ratio scored the word-subset at 100. The analyst-domain qualifiers now route data entry / data acquisition / annotation / data collection / business development to the family they belong to, so the fence caps them at 22. remote_feed diagnostic now withholds unscored rows exactly as the feed does."},
    {"version": "2.42.0", "date": "2026-09-22", "status": "active", "change": "THREE FREE SOURCES HAD NEVER PRODUCED A ROW, and it was how they were asked. Jobicy was fetched unfiltered (its 50 newest jobs worldwide) and matched locally; the API takes the search words as tag= and geo=usa, verified live to return 50 US data-analyst rows. Himalayas read the newest 100 of a 102,934-job feed by deprecated offset, five times per term; now one cursor-paged read of the newest 500, cached 10 minutes and shared by every term, filtered to US-or-anywhere by the feed's own locationRestrictions. TheMuse read the first 5 pages of the unfiltered public stream (20,638 pages); now category=Data and Analytics / Data Science with location=Flexible / Remote, ten pages each, cached. ZipRecruiter was tried and dropped: JobSpy's ZipRecruiter path answers 403 'forbidden aa' from any address. Glassdoor answers 403 from Railway. ENABLE_SOURCES=<keys> switches named sources on at boot (the Sources panel is behind the password) — set to adzuna,jooble,careerjet,jobicy,himalayas,themuse on the owner's instruction to use every site. TWO MORE LEAKS measured on the live remote feed after 2.41.0: (a) the skill-signature rescue fired on one foundation hit plus one toolkit hit (SQL + Tableau, in nearly every data-engineering posting), so Data Engineer 100, Senior Software Engineer (Data) 79 and Analytics Engineering Manager 81 sat on a BI board — when the TITLE names another family, the description must now also name the role as a phrase before the fence is overridden; unknown-family titles keep the tool-based rescue. (b) rows the Scoring worker had not reached yet showed at the head of the board at the schema default of 50 — the feed now withholds a row until it has been judged."},
    {"version": "2.41.0", "date": "2026-09-22", "status": "active", "change": "ONE SHARED WORD IS NOT A ROLE. With the AI off, the head of the board against the Business Intelligence profile read Relationship Banker Business Specialist (55), Customer Service Rep on Business Center Drive (51), Sr Data Scientist (51), Danaher Business System Leader (53). Cause: the modifier gate stripped head nouns before building each role identity, so 'Business Analytics Analyst' reduced to the one word 'business' and 'Data Analytics Analyst' to 'data' — and any title containing either word cleared the gate and rode token_set_ratio past the floor. A role with fewer than two distinctive words now keeps its head nouns in its identity ({business, analytics, analyst}, {data, analyst}), and the job side of the subset test keeps its head nouns too, so the job must also be analyst-, analytics- or developer-shaped. Replayed against the live sample feed before shipping. The boot-time rescore backfill re-judges the visible backlog with the new gate. Also, owner's instruction: deleting a profile is now a full purge (row, jobs, archive), and profiles soft-deleted under older builds are purged at startup. /api/debug/pipeline gains remote_feed: the head of the board exactly as the remote-only owner sees it."},
    {"version": "2.40.1", "date": "2026-09-18", "status": "active", "change": "/api/ats-pages is now open (no password) on the owner's explicit instruction to host the dynamic list publicly: Claude takes the list and scrapes the ATS pages itself, without going through this site. Exposes only public company names and public careers/feed URLs; read-only; every other route stays gated."},
    {"version": "2.40.0", "date": "2026-09-18", "status": "active", "change": "New endpoint /api/ats-pages (behind the site password; Claude in Chrome uses the owner's logged-in session): every company on the live ATS roster with its exact careers page and JSON feed URL, so the owner can hand exact pages to a browser agent for on-demand scraping. Filters: ats=greenhouse,lever,... q=name, format=txt|csv|json, limit/offset. Reads the merged roster (seed file + discovered DB) on every call, so it grows with the harvest worker. Read-only, no spend."},
    {"version": "2.39.1", "date": "2026-09-14", "status": "active", "change": "Spend kill switches. Removing the secrets from Railway was not something Claude could do (secret-store writes are denied), and a cost cut that depends on a variable being absent is fragile anyway. config.py now has ai_enabled and proxy_enabled, both default False; a model validator blanks anthropic_api_key and proxy_url at load time while they are off, so every existing guard in the codebase sees them as unset even if the variables are still present on Railway. Proven locally: with ANTHROPIC_API_KEY and PROXY_URL both set in the environment, classify_jobs_batch returns {} and run_discovery_round returns []. Set AI_ENABLED=true / PROXY_ENABLED=true to switch spend back on deliberately."},
    {"version": "2.39.0", "date": "2026-09-14", "status": "active", "change": "COST CUT, owner's call: nothing in this app may spend money. The DataImpulse residential proxy had run dry — every LinkedIn guest request was answering 407 TRAFFIC_EXHAUSTED, so the three LinkedIn workers and the LinkedIn description enricher were burning cycles for zero rows. PROXY_URL and ANTHROPIC_API_KEY are removed from Railway. Code-side: the LinkedIn workers and the LinkedIn enricher now check for a proxy before doing anything and skip with a single log line when there is none (Railway is a datacenter IP, which LinkedIn answers with 403 outright — measured 1 job ever without a proxy — so a proxyless cycle is pure noise). Every Anthropic call site was already guarded by the key check, so with the key gone scoring runs on the fuzzy scorer alone, discovery name-guessing stops, and the ATS harvest keeps growing the roster for free. /api/status now reports has_proxy. To bring LinkedIn back: set PROXY_URL. To bring AI scoring back: set ANTHROPIC_API_KEY. Nothing else changes."},
    {"version": "2.38.0", "date": "2026-09-02", "status": "active", "change": "THE BOARD WAS FILTERED FOUR TIMES OVER, AND I HAD ONLY BEEN TUNING TWO OF THEM. The access logs show what the browser actually asks for: min_relevance=50 and hours=72. So the UI carried its OWN relevance floor of 50, on top of the server relevance_hide_below — moving the server number from 50 to 30 changed nothing the owner could see, because the page still demanded 50. Two thresholds for one decision, one of them invisible. The UI relevance filter now defaults to Any and the server floor is the single source of truth; the time window defaults to 7 days instead of 3. THIRD BUG, and the reason the board could look frozen: the 5-second auto-refresh poll was returning 401 and feeding the error body straight into `data.jobs || []`, so an expired session was indistinguishable from no new jobs — silently, forever. It now stops the poll and shows a sign-in banner. Verified through the real HTTP endpoint: a remote job scoring 35 is invisible under the old UI defaults and visible under the new ones."},
    {"version": "2.37.0", "date": "2026-09-02", "status": "active", "change": "Relevance floor 50 -> 30, and work_type now reads the job description. The floor was set to 50 while onsite jobs were still shown; remote-only is already a hard filter removing ~80% of the board, and stacking both took the visible feed from 8,019 to 1,190 in one hour. Two aggressive filters in series is one too many. On work_type: Greenhouse, Workday and SmartRecruiters publish NO workplace field — over 25,000 rows — and were classified from the location string and title alone. The old comment said descriptions were too noisy (remote-friendly culture boilerplate); measured on 5,917 live Greenhouse jobs that does not hold, because scraper._detect_work_type demands strong phrases, kills them next to a conditional, and will not let prose override a concrete City, ST. Disagreements on 4,390 US rows: onsite->hybrid 115, remote->hybrid 15, onsite->remote 6. Hybrid was badly undercounted (38 vs a true 168); the remote feed changes by only -15/+6 of 484. CORRECTION to what I reported earlier: the ~130 figure I gave for jobs mislabelled Remote was wrong — it was mostly onsite->hybrid, which never touched the remote view. The real remote error is 15, about 3%. The startup repair also used to look ONLY at rows already tagged remote and could only demote them, so onsite rows whose JD said fully remote stayed onsite forever; it now corrects in every direction, over rows that have a description to judge on, with batched writes outside the lock. Lifted out of a closure so it is testable."},
    {"version": "2.36.0", "date": "2026-09-02", "status": "active", "change": "REMOTE-ONLY BOARD, owner's call. Implemented strictly as a feed filter: an unset work_type now resolves to remote instead of all. Onsite and hybrid rows keep being scraped, scored and stored — they are simply not shown. This must NEVER become a scrape-time discard again: every ATS fetcher used to gate on remote and hardcode work_type=remote on the survivors, which threw away every onsite and hybrid US job across 4,374 companies (greenhouse went 0 to 499 per company when that was removed in v2.12). Flip settings.remote_only or set REMOTE_ONLY=false on Railway and the whole board returns with no re-scrape. The All Types dropdown option now sends work_type=all rather than an empty string, so it stays a live control instead of a button that silently does nothing — an empty value cannot mean both no-preference and deliberately-everything. Verified through the real HTTP endpoint: default returns remote only, all returns all four, hybrid and onsite each return their own, and no row is deleted."},
    {"version": "2.35.0", "date": "2026-09-02", "status": "active", "change": "Enrich-ATS: found it. The counter added last build settled it — a 20-row pass reported started {workable: 20} but attempted {workable: 9}, so all 20 coroutines ran (the event loop was fine) and the semaphore slots were simply blocked. The slowest completed fetch was 8.2s, yet the pass burned 242s. The write was happening inline while still holding the platform semaphore, and _write_lock() is process-wide with ~18 ATS insert workers queued on it — so a coroutine that had finished its 8-second fetch sat on its slot waiting its turn to write. Network throughput was never the problem; write-lock contention was, and it was being paid once per row. Fetching and writing are now separate phases: fetch concurrently under the semaphores, then write every result in ONE lock acquisition. Per-pass cap back to 60. This is also the honest answer to the earlier guesses — concurrency in 2.34.3 and the smaller bite in 2.34.5 were both treating symptoms, and neither would have fixed it."},
    {"version": "2.34.4", "date": "2026-09-02", "status": "active", "change": "Making Enrich-ATS diagnosable instead of guessing at it. Two passes in a row logged '80 candidates this pass' and then nothing at all — no completion, no error — so every failure mode inside it was invisible, and adding concurrency did not change that. Now: a 240s hard deadline on the pass so it ALWAYS reports, a 12s per-request timeout instead of the sweep's 25s (these are single small payloads, not board sweeps), and the result line carries elapsed time, per-source attempt counts, the slowest request per source and the full reason breakdown. 'Updated none' and 'never finished' are different failures and the old logging could not tell them apart. No theory about the cause is being shipped with this — the next log line decides it."},
    {"version": "2.34.3", "date": "2026-09-02", "status": "active", "change": "Enrich-ATS was never finishing a pass. The live worker logged '80 candidates this pass' and no completion line seven minutes later: it walked the queue strictly one row at a time with a 0.6s sleep between each, and a Workable fetch goes through the rotating residential proxy. Now fetches concurrently per platform — Workable 3, Breezy 4, matching the sweep's own limits and keeping Workable low because its Cloudflare once answered ~40 quick probes with a 24-hour IP ban. The politeness delay moved inside the semaphore so it throttles one platform's rate instead of stalling the whole pass. Measured on 36 real Workable and Breezy jobs: 36/36 enriched in 4.1s, all un-hidden and re-queued. Separately, the startup rescore backfill now plans outside the write lock and applies in batches of 200 — scoring 6,300 rows while holding the process-wide lock was wrong on its own terms, though the logs show it completed in 3s and did NOT cause the one 'database is locked' crash seen after the last deploy. That crash is still unexplained and is being watched."},
    {"version": "2.34.2", "date": "2026-09-02", "status": "active", "change": "The ATS enrichment band was excluding 94% of its own queue. Of 480 description-less Workable and Breezy rows only 29 sat inside the 25-95 window, so the worker was draining at ~6 rows per pass and would never reach the rest. Dropped the lower bound entirely for these two platforms. A sub-25 score normally means the gate or the family fence rejected the role structurally — but that verdict was reached on a BARE TITLE, because the platform never sent a description, and the skill-signature rescue that exists to catch a role its title hides cannot run on a row with no text. Refusing to fetch the description because the description-less score is low is circular. 480 one-time fetches of a 6KB and a 22KB payload is affordable. Cadence 600s to 300s and cap 60 to 80 so the backlog drains in about an hour instead of a day."},
    {"version": "2.34.1", "date": "2026-09-02", "status": "active", "change": "Fixed a catch-22 the new relevance floor created for Workable and Breezy. Those platforms ship jobs with no description, so the row is scored on its title alone, which now puts it under 50 and hides it — and the enrichment queue only looked at VISIBLE rows, so it could never fetch the description that would rescue it. The ATS enricher now reaches into the hidden band too (unlike the LinkedIn one, which stays visible-only because each page is ~300KB through the metered proxy; a Workable payload is ~6KB and Breezy is unproxied). It also restores status to new alongside clearing scored_at, because get_unscored_jobs filters on status=new — a hidden row with a fresh description and a null scored_at is invisible to the Scoring worker and would keep its stale score forever. The next pass re-hides it if the description does not actually rescue it."},
    {"version": "2.34.0", "date": "2026-09-02", "status": "active", "change": "RELEVANCE FLOOR 25 -> 50, owner's call. The 25 floor was set on Aug 28 reasoning that the role-family fence hard-caps real mismatches at 22, so anything above had passed a real test — but v2.32.0 found that fence leaking jobs at 100, so the premise was wrong. Sort stays JUST FOUND: newest discovery first, now among solid matches only. The startup backfill was also rebuilt to stop conflating two different jobs. RE-JUDGING only touches rows stored ABOVE the 25-75 AI band, because those carry a pure fuzzy score the classifier never saw — exactly the kind Intelligence Analyst inflated to 100. Rows at or below 75 had AI input and keep it; overwriting a judgement with a title heuristic is a downgrade. A re-judged row that lands under 25 was structurally rejected by the gate or the fence and is hidden; one that lands in the band gets scored_at cleared and stays VISIBLE while it waits, because get_unscored_jobs only picks up status=new and hiding it first would strand it forever. APPLYING THE THRESHOLD is separate and needs no rescoring — it is the only thing that acts on a hide_below change, since dedup means an existing job is never re-scraped. Verified on the pre-fix feed: 39 visible -> 22, 11 structurally rejected, 6 hidden by the new floor, everything still showing scores 62 or better."},
    {"version": "2.33.0", "date": "2026-09-02", "status": "active", "change": "THE SCORER FIX DIDN'T REACH THE BOARD. v2.32.0 stopped criminal-intelligence jobs from ever scoring 100 again, but every one already on the board kept its old score and its place at the top: dedup means a job is never re-scraped, and scoring only runs on new rows. The admin rescue endpoint is behind the site password. New startup backfill re-validates every VISIBLE job against the current scorer once per boot — fuzzy only, no AI calls, no tokens — and hides what now falls under the threshold. Only visible rows are scanned because this class of fix can only lower a score, so nothing already hidden can be wrongly hidden. Rows that land in the 25-75 ambiguous band get scored_at cleared instead of being frozen at a fuzzy number, so the classifier still gets the last word where it is owed one; below 25 nothing is owed, because that is exactly what a fresh scrape of the same title would score today. Verified on a database seeded with all 40 rows of the real feed head at their real live scores: 16 hidden, 3 re-queued, and the visible head is now Infrastructure Engineer III, Lead Platform Engineer, Finance and BI Analyst, Customer Insights Analyst rather than Top Secret clearance work."},
    {"version": "2.32.0", "date": "2026-09-02", "status": "active", "change": "THE FEED WAS FULL OF SPY JOBS. Head of the live feed was Criminal Intelligence Analyst (100), Journeyman Intelligence Analyst (100), Cryptocurrency Intelligence Analyst (100), Senior Intelligence Analyst All Source (100) and Intelligence Analyst - Top Secret clearance required (100) — military and law-enforcement intelligence work sitting on top of a Business Intelligence board. Two independent causes, both fixed at the door. (1) The AI had expanded 'Business Intelligence Analyst' to the variant 'Intelligence Analyst'. Shaving a leading qualifier off a title does not give a synonym, it gives a different profession, and the variant then matches EXACTLY so the job scores 100. _sanitize_expansions now rejects any variant that is a contiguous word-subsequence of the target title, and the expansion prompt says so explicitly with this exact example. (2) The modifier gate asked only that a job share ONE word with the profile vocabulary, so 'intelligence' alone cleared it and token_set_ratio carried the job to 88 anyway — and the vocabulary was built from the RAW expansions, so the bad variant had donated a free-standing 'intelligence' to it. The gate now requires the job title to contain EVERY distinctive word of at least one of the profile's roles, and the vocabulary is built from sanitized expansions. Measured on the real feed head: 7 of 40 rows newly hidden, all of them junk (also caught Operations Lead at a grocery warehouse and GIS Programmer), and every legitimate row — Business Intelligence Architect, Finance and BI Analyst, Data Analyst I, Infrastructure Engineer III — kept its exact score. Jobs with a real description keep the skill-signature rescue as an escape hatch. Also: /api/admin/rescore-all-jobs now applies VISIBILITY (status follows relevance_hide_below) instead of only writing a score — visibility here is status-driven, so a rescore alone left poisoned rows sitting at the top of the feed — and its archive threshold defaults to off instead of silently archiving the 25-39 band."},
    {"version": "2.31.0", "date": "2026-09-02", "status": "active", "change": "WORKABLE AND BREEZY WERE 100% BLIND. Both platforms return a job LIST with no description field at all — fetch_workable literally set description to an empty string, and fetch_breezy read an item.description key that Breezy never sends. Every one of their 486 rows (199 workable + 287 breezy) was scored on its title alone, which means the skill-signature rescue — the whole mechanism for catching a role whose title hides it — could never fire for the most valuable rows on the board: direct-apply employer jobs. New Enrich-ATS worker (600s, 60 rows/pass) backfills them. Workable via the v1 per-job API (the v3 path 404s), joining description + requirements + benefits because the requirements block is where the matched skills live. Breezy via its schema.org JobPosting block, falling back to the description div — verified that Breezy emits JSON-LD on some postings and not others, and that the div class has to be matched as a whole token ('position-description' also contains 'description') with the closing tag found by counting depth. Measured 11/11 Breezy boards and 3/3 Workable jobs yielding real text; end-to-end test inserts two blind rows and confirms 4000 and 3445 chars land with scored_at cleared for re-judging."},
    {"version": "1.9.6", "date": "2026-04-13", "status": "active", "change": "SKILL SIGNATURE — description-based rescue for disguised roles. Plus on top of the family fence, not a replacement. Each profile now gets a one-time AI-generated 'skill signature' (foundation skills + toolkit + bonus signals) cached forever in the DB. At runtime, when the family fence would hard-cap a job at 22, the scorer first walks the JOB DESCRIPTION (zero AI cost) looking for signature matches. If it finds enough — e.g. SQL + Tableau + dashboards + KPIs in a Solutions Engineer description — it overrides the fence with a 60-100 score. This rescues legit-but-disguised roles: Solutions Engineer that's really a DA, Product Analyst that's really a DA, Business Systems Analyst + EDW, Growth Specialist with SQL/Looker. Built-in fallback signatures for 9 common roles (Data Analyst, BI Analyst, Data Engineer, Data Scientist, Software Engineer, DevOps, Security, Product Manager, UX Designer) so rescue works even before AI generates a custom one. New POST /api/admin/generate-signatures backfills existing profiles. Total cost: 1 AI call per profile (one-time), 0 AI calls per job. Direct mismatches (SWE / Web Dev / Marketing for a DA profile) still get capped at 22."},
    {"version": "1.9.5", "date": "2026-04-13", "status": "active", "change": "RELEVANCE HARDENING: Kills the 'Data Analyst filter showing QA Engineer / Web Developer / Marketing' class of leak. Three fixes. (1) AI title-expansion prompt is now STRICT — it forbids generic single-word variants (Developer, Engineer, Manager, Analyst, Designer, Specialist…) and cross-family matches (Data Analyst ≠ Software Engineer, UX Designer ≠ Frontend Dev). (2) New role-family fence in the fuzzy scorer — jobs whose title clearly belongs to a different family than the target are hard-capped at 22 regardless of keyword overlap. Families: data_analytics, data_engineering, data_science, software_engineering, devops_platform, security, design, product, marketing, sales_cs, qa, finance, hr, support. (3) Keywords (Python, SQL, Tableau, AWS) are NO LONGER sent to scrapers as standalone search queries — they bring back noisy SWE/QA/Marketing jobs that merely mention those tools. Keywords still count for relevance scoring. Plus partial_ratio only runs for multi-token targets ≥ 12 chars; old polluted expansions are sanitized on load; int() return for type safety. New POST /api/admin/rescore-all-jobs and /api/admin/re-expand-titles flush the existing noise."},
    {"version": "1.9.4", "date": "2026-04-13", "status": "active", "change": "THREE-PATH AUTO-DISCOVERY: Discovery now runs three paths in order. (1) URL extraction from direct_apply_url/source_url — now also captures JobSpy's job_url_direct field, which is the real employer ATS link for Indeed rows (JobSpy already resolved it during its scrape, we just weren't reading it). (2) HTML second-link fetch — for aggregator URLs (Indeed/LinkedIn/Glassdoor/SimplyHired/Wellfound/BuiltIn/etc), ScoutPilot GETs the listing page and regex-extracts any embedded ATS apply URL. (3) Name-based slug fuzzing — generates slug variants from unknown company names, probes each ATS, and fuzzy-matches the returned board name against the expected company (rapidfuzz threshold 70) to prevent false positives. Negative results cached in discovery_checked.json so repeat probes are free. The list now grows from Indeed/LinkedIn jobs too, not just direct-ATS jobs."},
    {"version": "1.9.3", "date": "2026-04-13", "status": "active", "change": "ATS AUTO-DISCOVERY: ScoutPilot now self-grows its company list. Every 6th scrape cycle (~30min) it scans recent job URLs from ALL sources (Indeed, LinkedIn, JobSpy, etc), extracts Greenhouse/Lever/Ashby/Workday/SmartRecruiters slugs via regex, verifies them against live ATS APIs, and auto-adds any new companies. Also exposes POST /api/admin/ats-discover for on-demand runs. The list compounds over time — every new company hiring through a supported ATS gets picked up automatically."},
    {"version": "1.9.2", "date": "2026-04-13", "status": "active", "change": "ATS EXPANSION: Added Workday (41 tenants — NVIDIA, Salesforce, Adobe, PayPal, Capital One, Walmart, Target, Boeing, Disney, Intel + more) and SmartRecruiters (Bosch, Visa, Experian, ServiceNow) adapters. Total 206 company boards across 5 ATS platforms. All ATS sources ship disabled by default — enable from Sources panel."},
    {"version": "1.9.1", "date": "2026-04-12", "status": "active", "change": "ATS COMPANY LIST EXPANDED: Mega-probed 300+ candidates → 159 verified (116 Greenhouse, 40 Ashby, 3 Lever). Admin CRUD endpoints for ats-companies."},
    {"version": "1.8.0", "date": "2026-04-12", "status": "active", "change": "SOURCE MANAGEMENT: Enable/disable any of the 14+ job sources from the dashboard. New 'Sources' button in header opens toggle UI. Disabled sources skip scraping entirely. Settings persist in database."},
    {"version": "1.6.0", "date": "2026-04-10", "status": "active", "change": "6 NEW SOURCES: USAJobs (gov engineering/analyst), Jooble (8M+ aggregator), Adzuna (massive aggregator), CareerJet (global), FindWork.dev (tech), JustRemote (RSS). Now 13 sources total. All fire every cycle for every profile."},
    {"version": "1.4.9", "date": "2026-04-10", "status": "active", "change": "Scraper reliability overhaul — JobSpy runs SEQUENTIAL with 3s delays (was hundreds of parallel calls causing IP bans), profiles run sequentially (not parallel), Remotive broad fetch + client filter (server search too strict), Jobicy list crash fixed, limited to 5 JobSpy terms/profile"},
    {"version": "1.4.3", "date": "2026-04-10", "status": "active", "change": "Source fixes verified — Jobicy: removed tag filter (was returning 0), Himalayas: removed q param (irrelevant results), both use broad client-side matching now. Glassdoor removed (403 confirmed). TheMuse 5 pages. Diagnostic endpoint added."},
    {"version": "1.4.2", "date": "2026-04-10", "status": "active", "change": "Source fixes — upgrade JobSpy 1.1.75→1.1.82 (Glassdoor/ZipRecruiter community fixes), Himalayas pagination+search (was requesting 50, API max=20), Jobicy/Himalayas/Arbeitnow throttled to 1 call/profile (was per-term = rate limited), Arbeitnow paginated"},
    {"version": "1.4.1", "date": "2026-04-10", "status": "active", "change": "Show ALL jobs — Work Type default 'All Types' (was 'Remote' hiding 80% of results), archive after 3 days (was 5), purge after 30 days"},
    {"version": "1.4.0", "date": "2026-04-09", "status": "active", "change": "FULL OVERHAUL — scrape EVERYTHING (no remote/onsite filter), all free APIs hit for ALL profiles, AI generates 25+ title variants, WeWorkRemotely RSS added, 50 results/query, 72h search window, 3-day default display, independent profile bots"},
    {"version": "1.3.2", "date": "2026-04-09", "status": "active", "change": "Max freshness — ALL search terms every cycle (not rotating 3), scrape every 5min, smarter status display showing new job counts"},
    {"version": "1.3.1", "date": "2026-04-09", "status": "active", "change": "Live feed — client-side sort, time group headers (Just Now/Today/Yesterday), slide-in animations, warm cards, auto-refresh 45s, scrape every 7min with 60% more results"},
    {"version": "1.3.0", "date": "2026-04-09", "status": "active", "change": "Fix sorting (newest posted first with fallback), restore freshness animations, slash API costs — wider fuzzy gate, shorter prompts, heuristic trust, deep sweep every 12h"},
    {"version": "1.1.0", "date": "2026-04-08", "status": "active", "change": "Smart title expansion — AI generates distinct role families (BI Analyst ≈ Data Analyst ≈ Reporting Analyst etc.), 5 terms/cycle, 15 term rotation, re-expands on every deploy"},
    {"version": "1.0.9", "date": "2026-04-08", "status": "active", "change": "MAX scraping — 7 sources (JobSpy 5 boards + Remotive + RemoteOK + Arbeitnow + TheMuse + SerpApi + JSearch), 3 terms/profile, 25 results, remote default"},
    {"version": "1.0.8", "date": "2026-04-08", "status": "active", "change": "Fix dead page — all AI calls now async (were blocking event loop, freezing API during scoring)"},
    {"version": "1.0.7", "date": "2026-04-07", "status": "active", "change": "Fix empty page — default filter widened to 30 days so existing jobs always show on load."},
    {"version": "1.0.6", "date": "2026-04-07", "status": "active", "change": "Pure AI scoring — no fuzzy gates, AI decides relevance for every new job. Removed background re-score that killed the page."},
    {"version": "1.0.5", "date": "2026-04-07", "status": "active", "change": "AI-powered relevance scoring — Haiku understands Data Analyst ≈ BI Analyst ≈ BI Developer, fuzzy as fast pre-filter"},
    {"version": "1.0.4", "date": "2026-04-07", "status": "active", "change": "Add 'remote' to search queries for remote-only profiles — Data Analyst/BI/Security now specifically search for remote jobs"},
    {"version": "1.0.3", "date": "2026-04-07", "status": "active", "change": "Tighter relevance scoring — keyword boosts only when title matches, default min relevance 85, re-score on startup"},
    {"version": "1.0.2", "date": "2026-04-07", "status": "active", "change": "All 10 profiles scraped every cycle (1 rotating search term each) — no more skipping Data Analyst for 20min"},
    {"version": "1.0.1", "date": "2026-04-06", "status": "active", "change": "Scrape each site individually (Indeed/LinkedIn/Google) so one slow site doesn't block others, 2min timeout, better error logging"},
    {"version": "1.0.0", "date": "2026-04-06", "status": "active", "change": "Reliability — 60s timeout per scrape query (no more hanging), 5-day auto-archive, startup cleanup, reduced to 3 fast sites"},
    {"version": "0.9.9", "date": "2026-03-30", "status": "active", "change": "Fast scrape — 3 profiles per cycle, JobSpy only, fuzzy scoring (no AI calls), heuristic quality checks. Deep sweep handles full AI."},
    {"version": "0.9.7", "date": "2026-03-30", "status": "active", "change": "AI data quality — verifies remote vs hybrid vs onsite from descriptions, strips fake Direct Apply (Easy Apply / Indeed)"},
    {"version": "0.9.5", "date": "2026-03-30", "status": "active", "change": "Search overhaul — keywords searched standalone to find jobs by description, scoring checks descriptions not just titles, best-match scoring across profiles"},
    {"version": "0.9.3", "date": "2026-03-29", "status": "active", "change": "Keyword-powered search — profile keywords (MicroStrategy, Domo, etc.) now generate actual search queries, not just scoring"},
    {"version": "0.9.1", "date": "2026-03-29", "status": "active", "change": "AI engine live — dedup catches near-duplicates, auto-detects direct apply URLs, 5-min scrape interval"},
    {"version": "0.9.0", "date": "2026-03-28", "status": "active", "change": "Visual redesign — premium glass styling for stats and filters, refined search bar"},
    {"version": "0.8.4", "date": "2026-03-28", "status": "active", "change": "Compact layout — Smart Search beside stats, profiles managed in modal only"},
    {"version": "0.8.3", "date": "2026-03-28", "status": "active", "change": "Profile management panel with add/remove in one window"},
    {"version": "0.8.2", "date": "2026-03-28", "status": "active", "change": "Multi-skill filter — search and select multiple skill tags with OR logic"},
]  # Keep only last 5 entries
import asyncio
import logging
import json
import time
import traceback

import freshness  # at startup, so freshness.BOOT_AT is the deploy time (Codex review)
from datetime import datetime, timezone
from contextlib import asynccontextmanager

import hashlib
import secrets

import csv
import io

from fastapi import FastAPI, Query, Request, Form
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.middleware.base import BaseHTTPMiddleware
from apscheduler.schedulers.asyncio import AsyncIOScheduler

from config import settings

# Messages that would otherwise repeat every worker cycle (e.g. "no proxy,
# skipping LinkedIn" every 5 minutes). Logged once per process.
_logged_once: set = set()


def _log_once(key: str, msg: str) -> None:
    if key not in _logged_once:
        _logged_once.add(key)
        logger.warning(msg)
from database import (
    init_db, get_jobs, get_job_count, update_job_status,
    update_job_scores, create_profile, get_profiles,
    update_profile, delete_profile, insert_job,
    init_archive_table, cleanup_old_jobs, get_retention_stats,
    init_source_settings, get_source_settings, update_source_setting,
    bulk_update_source_settings,
)
from scraper import run_scrape_cycle, scrape_jobspy
from ai_engine import expand_title_ai, score_relevance_ai, score_trust_ai, score_trust_heuristic

# Logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
)
logger = logging.getLogger("scoutpilot")
# Per-request HTTP logs obscure actual sweep summaries on Railway.
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

# Scheduler
scheduler = AsyncIOScheduler()
last_scrape_result = {"status": "idle", "timestamp": None}
_scrape_running = False  # Lock to prevent overlapping cycles

# Ring buffer for scraper logs — last 500 log entries visible at /api/debug/scrape-log
from collections import deque
_scrape_log = deque(maxlen=500)

class ScrapeLogHandler(logging.Handler):
    def emit(self, record):
        try:
            msg = self.format(record)
            _scrape_log.append({"ts": record.created, "level": record.levelname, "msg": msg})
        except Exception:
            pass

_slh = ScrapeLogHandler()
_slh.setFormatter(logging.Formatter("%(asctime)s %(levelname)s: %(message)s"))
logging.getLogger("scoutpilot").addHandler(_slh)
logging.getLogger("scraper").addHandler(_slh)


def _build_profile_data(profiles: list[dict]) -> list[dict]:
    """Normalize profiles into the compact dicts the scorer/classifier use."""
    out = []
    for profile in profiles:
        kws = profile.get("keywords", [])
        if isinstance(kws, str):
            kws = [k.strip() for k in kws.split(",") if k.strip()]
        excl = profile.get("excluded_keywords", [])
        if isinstance(excl, str):
            excl = [k.strip() for k in excl.split(",") if k.strip()]
        out.append({
            "id": profile.get("id"),
            "title": profile["title"],
            "expanded": profile.get("expanded_titles", []),
            "keywords": kws,
            "excluded": excl,
            "signature": profile.get("skill_signature") or {},
        })
    return out


def _home_profile(title: str, description: str, fetched_pd: dict | None, all_pd: list[dict],
                  hide_below: int) -> tuple[dict | None, int, bool]:
    """Which profile a job belongs to, and its fuzzy score there.

    Every ATS sweep runs once per profile, so a row is tagged by whichever
    profile's sweep inserted it FIRST — a "Data Analyst Senior Manager" fetched
    by the Business Intelligence sweep sits under BI even though the Data
    Analyst profile is the one that matches it. Before v2.41.0 that was hidden
    by the gate's leak (one shared word passed). Now that the gate is strict,
    a row must be judged where it belongs: if the fetching profile's gate
    rejects it (at or under the family-fence cap) and another active profile
    scores it at or above the floor, it moves there. Returns (profile, score,
    moved). A job no profile wants keeps its fetching profile and its low score.
    """
    from ai_engine import score_relevance_fuzzy

    def _sc(pd):
        return score_relevance_fuzzy(
            title, description or "", pd["title"], pd["expanded"], pd["keywords"],
            skill_signature=pd.get("signature"))

    fetched_score = _sc(fetched_pd) if fetched_pd else -1
    if fetched_pd is not None and fetched_score > _FAMILY_FENCE_CAP:
        return fetched_pd, fetched_score, False
    best_pd, best = fetched_pd, fetched_score
    for cand in all_pd:
        if cand is fetched_pd:
            continue
        sc = _sc(cand)
        if sc > best:
            best_pd, best = cand, sc
    if best_pd is not fetched_pd and best >= hide_below:
        return best_pd, best, True
    if fetched_pd is None:
        return best_pd, best, False
    return fetched_pd, fetched_score, False


async def _classify_and_store(new_jobs: list[dict], profiles: list[dict]) -> tuple[int, int]:
    """v2.2.0 relevance gate — the single scoring path for both the regular cycle
    and the deep sweep.

    Groups unscored jobs by the profile that fetched them (or best fuzzy match),
    then classifies each batch of ~18 with ONE Haiku call (title-first, JD snippet
    to disambiguate) and HIDES clearly-wrong roles. Bounded cost (batched +
    once-per-job). Falls back to fuzzy per-job if AI is unavailable.
    Returns (scored_count, hidden_count).
    """
    from config import settings as _cfg
    from ai_engine import score_relevance_fuzzy, classify_jobs_batch, pop_ai_call_stats

    if not new_jobs:
        return (0, 0)

    all_pd = _build_profile_data(profiles)
    if not all_pd:
        return (0, 0)
    pdata_by_id = {pd["id"]: pd for pd in all_pd if pd.get("id") is not None}

    HIDE_BELOW = _cfg.relevance_hide_below
    BATCH = 18

    # Assign each job to a profile: the one that fetched it unless that
    # profile's gate rejects it and another active profile wants it.
    groups: dict = {}
    moved_to: dict[int, int] = {}
    for job in new_jobs:
        fetched = pdata_by_id.get(job.get("search_profile_id"))
        pd, _f, moved = _home_profile(job["title"], job.get("description", ""),
                                      fetched, all_pd, HIDE_BELOW)
        if pd is None:
            pd = all_pd[0]
        if moved and pd.get("id") is not None:
            moved_to[job["id"]] = pd["id"]
        groups.setdefault(pd["title"], (pd, []))[1].append(job)

    ai_scored = 0
    hidden_count = 0
    for _title, (pd, jobs_for_pd) in groups.items():
        for i in range(0, len(jobs_for_pd), BATCH):
            chunk = jobs_for_pd[i:i + BATCH]

            # Score with fuzzy FIRST, then send only the genuinely ambiguous
            # band to the classifier. Previously every job went to the AI, so a
            # pass cost one Haiku call per 18 jobs no matter how obvious they
            # were — which is why 12,352 of 30,977 jobs sat unscored, showing
            # the schema's DEFAULT 50 as if it were a real judgement and
            # sailing straight through a "relevance 50+" filter.
            # Below _AI_BAND_LOW the family fence has already rejected it;
            # above _AI_BAND_HIGH the title is an unambiguous match. The AI adds
            # nothing at either extreme, so skipping them cuts token spend and
            # lets the worker actually clear its backlog.
            fuzzy_by_id = {}
            for job in chunk:
                fuzzy_by_id[job["id"]] = score_relevance_fuzzy(
                    job["title"], job.get("description", ""),
                    pd["title"], pd["expanded"], pd["keywords"],
                    skill_signature=pd.get("signature"),
                )
            ambiguous = [j for j in chunk
                         if _AI_BAND_LOW <= fuzzy_by_id[j["id"]] <= _AI_BAND_HIGH]
            scores = {}
            if ambiguous:
                scores = await classify_jobs_batch(
                    pd["title"], pd["keywords"], pd["excluded"], ambiguous,
                )

            for job in chunk:
                fuzzy = fuzzy_by_id[job["id"]]
                if job["id"] in scores:
                    relevance = scores[job["id"]]
                    # The classifier was rating a "Senior DevOps Engineer" above
                    # 50 for a Data Analyst profile and putting it on the board.
                    # A fuzzy score at or below the fence cap means two things at
                    # once: different role family AND nothing in the description
                    # the skill signature recognises — the disguised-role rescue
                    # would have lifted it above the cap otherwise. That is
                    # stronger evidence than the classifier's opinion, so it wins.
                    if fuzzy <= _FAMILY_FENCE_CAP:
                        relevance = min(relevance, fuzzy)
                else:
                    relevance = fuzzy
                trust = score_trust_heuristic(
                    job["title"], job.get("company_name", ""),
                    job.get("description", ""), job.get("salary_min", 0),
                    job.get("salary_max", 0), job.get("company_domain", ""),
                    job.get("source", ""),
                )
                hide = relevance < HIDE_BELOW
                await update_job_scores(job["id"], relevance, trust, hide=hide,
                                        profile_id=moved_to.get(job["id"]))
                ai_scored += 1
                if hide:
                    hidden_count += 1

    if ai_scored:
        _stats = pop_ai_call_stats()
        logger.info(
            f"[Relevance] Classified {ai_scored} jobs | hid {hidden_count} off-target "
            f"| Haiku calls: {_stats['total']}"
        )
    return (ai_scored, hidden_count)


async def scheduled_scrape(cycle_number: int = 1):
    """Background scrape cycle — with overlap prevention and per-source rate limiting."""
    global last_scrape_result, _scrape_running

    # Skip if a cycle is already running
    if _scrape_running:
        logger.info("[Scrape] Skipping — previous cycle still running")
        return
    _scrape_running = True

    try:
        profiles = await get_profiles()
        if not profiles:
            last_scrape_result = {
                "status": "no_profiles",
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
            return

        logger.info(f"Starting scheduled scrape for {len(profiles)} profiles...")
        last_scrape_result = {
            "status": "running",
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        result = await run_scrape_cycle(profiles, cycle_number=cycle_number)

        # Score new jobs — AI-powered relevance scoring
        # Uses Haiku for smart matching: understands "Data Analyst" ≈ "BI Analyst" ≈ "BI Developer"
        # Fuzzy runs first as fast pre-filter; AI only called when score is ambiguous (20-85)
        from database import get_jobs as _get_jobs, get_db as _get_db, get_unscored_jobs
        from ai_engine import score_relevance_ai, score_relevance_fuzzy, extract_direct_link_ai
        # v2.1.0 COST FIX: only fetch jobs that have NEVER been scored.
        # Previously this used get_jobs(status='new', hours=72, limit=500), which
        # re-fetched the same jobs every 5-min cycle and re-ran Haiku on each for
        # up to 72h (~800x per job). scored_at makes AI scoring run once per job.
        new_jobs = await get_unscored_jobs(limit=400)

        # v2.2.0: AI batch relevance gate — classify + hide off-target jobs.
        await _classify_and_store(new_jobs, profiles)

        # AI enhancements for new jobs (capped at 20 per cycle to keep it fast)
        # Light pass — heuristic-only quality checks (NO API calls)
        # Full AI scoring (relevance AI, trust AI, skills, work type, direct links) runs in deep sweep
        if new_jobs:
            from ai_engine import verify_direct_apply_ai
            quality_fixes = 0

            for job in new_jobs[:50]:
                # Heuristic direct apply check only — no Claude API calls
                try:
                    is_direct, clean_url = await verify_direct_apply_ai(
                        job.get("source_url", ""),
                        job.get("direct_apply_url", ""),
                        job.get("source", ""),
                    )
                    corrections = {}
                    if not is_direct and (job.get("direct_apply_url") or job.get("source_url")):
                        corrections["is_direct_apply"] = False
                        corrections["direct_apply_url"] = ""
                    elif is_direct and clean_url:
                        corrections["is_direct_apply"] = True
                        corrections["direct_apply_url"] = clean_url

                    if corrections:
                        db = await _get_db()
                        try:
                            sets = []
                            vals = []
                            for k, v in corrections.items():
                                sets.append(f"{k} = ?")
                                vals.append(v)
                            vals.append(job["id"])
                            await db.execute(
                                f"UPDATE jobs SET {', '.join(sets)} WHERE id = ?",
                                vals,
                            )
                            await db.commit()
                            quality_fixes += 1
                        finally:
                            await db.close()
                except Exception as e:
                    logger.debug(f"[AI Quality] Error for job {job['id']}: {e}")

            if quality_fixes:
                logger.info(f"[Quality] Fixed {quality_fixes} jobs (work type / direct apply corrections)")

        last_scrape_result = {
            "status": "ok",
            "new_jobs": result["new_jobs"],
            "errors": result.get("errors", []),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        logger.info(f"Scrape complete: {result['new_jobs']} new jobs")
    except Exception as e:
        logger.error(f"Scheduled scrape failed: {e}")
        last_scrape_result = {
            "status": "error",
            "error": str(e),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
    finally:
        _scrape_running = False


async def scheduled_deep_sweep():
    """Deep sweep — looks back 7 days to catch jobs missed by regular scrapes.
    Runs every 6 hours. Uses more results per query and wider time window."""
    global last_scrape_result, _scrape_running

    # Don't deep sweep while a regular scrape is running
    if _scrape_running:
        logger.info("[Deep Sweep] Skipping — regular scrape is running")
        return

    _scrape_running = True
    try:
        profiles = await get_profiles()
        if not profiles:
            return

        logger.info(f"[Deep Sweep] Starting 7-day lookback for {len(profiles)} profiles...")
        total_new = 0
        for profile in profiles:
            title = profile["title"]
            expanded = profile.get("expanded_titles", [])
            locations = profile.get("locations", [])
            profile_id = profile["id"]

            # v1.9.5: sanitize expansions and do NOT use keywords as standalone
            # search terms (they bring back noisy SWE/QA/Marketing results that
            # happen to mention "Python" or "SQL").
            from ai_engine import _sanitize_expansions
            clean_expanded = _sanitize_expansions(title, expanded)
            search_terms = [title] + [t for t in clean_expanded if t.lower() != title.lower()]

            for term in search_terms[:5]:  # cap terms for deep sweep
                for loc in (locations if locations else [""]):
                    try:
                        new_jobs = await scrape_jobspy(
                            search_term=term,
                            location=loc,
                            results_wanted=150,
                            hours_old=72,  # 3 days = retention (v2.63.0)
                            profile_id=profile_id,
                        )
                        total_new += len(new_jobs)
                    except Exception as e:
                        logger.error(f"[Deep Sweep] Error: {e}")

        # Score any new finds — same AI batch relevance gate as the regular cycle.
        if total_new > 0:
            from database import get_unscored_jobs
            new_jobs = await get_unscored_jobs(limit=400)
            await _classify_and_store(new_jobs, profiles)

        logger.info(f"[Deep Sweep] Complete — {total_new} new jobs discovered")
        if total_new > 0:
            last_scrape_result = {
                "status": "ok",
                "new_jobs": total_new,
                "errors": [],
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "sweep": True,
            }
    except Exception as e:
        logger.error(f"[Deep Sweep] Failed: {e}")
    finally:
        _scrape_running = False


async def scheduled_cleanup():
    """Daily cleanup: archive old jobs and purge ancient archives."""
    try:
        result = await cleanup_old_jobs()
        # Deleting rows does not shrink a SQLite file — without this the DB
        # only ever grows and eventually fills the volume.
        try:
            from database import reclaim_space
            rec = await reclaim_space()
            logger.info(f"[Retention] reclaim: {rec.get('steps')} "
                        f"freed={rec.get('freed_mb')}MB")
        except Exception as e:
            logger.error(f"[Retention] reclaim_space failed: {e}")
        logger.info(
            f"[Retention] Archived {result['archived']} jobs, "
            f"purged {result['purged']}. "
            f"Active: {result['active_jobs']}, Archived: {result['archived_jobs']}"
        )
    except Exception as e:
        logger.error(f"[Retention] Cleanup failed: {e}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    await init_archive_table()
    await init_source_settings()
    logger.info("Database initialized (with archive table + source settings)")

    # Self-heal a full volume BEFORE anything tries to write. Once SQLite is
    # raising "database or disk is full" every scraper insert fails silently,
    # so this has to happen ahead of the workers, not on a daily timer.
    try:
        from database import emergency_reclaim, CRITICAL_FREE_MB
        er = await emergency_reclaim()
        if er.get("freed_mb"):
            logger.warning(
                f"[Storage] EMERGENCY RECLAIM: {er['start_free_mb']}MB -> "
                f"{er['end_free_mb']}MB free, db {er.get('start_db_mb')}MB -> "
                f"{er.get('end_db_mb')}MB. Steps: {er['steps']}")
        else:
            logger.info(f"[Storage] {er['steps']}")
    except Exception as e:
        logger.error(f"[Storage] emergency_reclaim failed: {e}")

    try:
        from database import repair_mangled_posted_at
        _n_pa = await repair_mangled_posted_at()
        if _n_pa:
            logger.info(f"[Repair] restored the '+' timezone on {_n_pa} posted_at stamps")
    except Exception as e:
        logger.error(f"[Repair] posted_at timezone repair failed: {e}")

    # Re-show jobs that only became hidden because the old threshold was
    # stricter. update_job_scores() writes status='hidden' at scrape time, so
    # lowering relevance_hide_below alone would apply to NEW jobs only and the
    # existing backlog would stay invisible.
    try:
        from config import settings as _s
        from database import get_db as _gdb
        _db = await _gdb()
        try:
            _cur = await _db.execute(
                "SELECT COUNT(*) FROM jobs WHERE status='hidden' "
                "AND relevance_score >= ?", (_s.relevance_hide_below,))
            _n = (await _cur.fetchone())[0]
            if _n:
                await _db.execute(
                    "UPDATE jobs SET status='new' WHERE status='hidden' "
                    "AND relevance_score >= ?", (_s.relevance_hide_below,))
                await _db.commit()
                logger.warning(
                    f"[Retention] un-hid {_n} jobs now at/above the "
                    f"relevance threshold ({_s.relevance_hide_below})")
        finally:
            await _db.close()
    except Exception as e:
        logger.error(f"[Retention] unhide backfill failed: {e}")

    # Runs AFTER the un-hide backfill above, which re-shows any hidden row scoring
    # >= the threshold whatever hid it (it undid this hide once, 24 Sep).
    # Blocklist is checked at insert only, so a company added to it later
    # (SynergisticIT, RemoteJobsOne — 24 Sep) keeps its rows on the board.
    try:
        from scraper import BLOCKED_COMPANIES
        from database import get_db as _gdb_b, _write_lock as _wl_b
        _terms = sorted(BLOCKED_COMPANIES)
        _where = " OR ".join("lower(company_name) LIKE ?" for _ in _terms)
        async with _wl_b():
            _dbb = await _gdb_b()
            try:
                _c = await _dbb.execute(
                    f"UPDATE jobs SET status='hidden' WHERE status NOT IN ('hidden','saved','applied') "
                    f"AND ({_where})", [f"%{t}%" for t in _terms])
                await _dbb.commit()
                if _c.rowcount:
                    logger.info(f"[Repair] hid {_c.rowcount} rows from blocklisted reposters")
            finally:
                await _dbb.close()
    except Exception as e:
        logger.error(f"[Repair] blocklist hide failed: {e}")


    # One-time consistency repair: rows written before is_remote was derived
    # from work_type can disagree, and the card badge treats is_remote=1 as
    # Remote regardless of work_type — so a hybrid row rendered as Remote.
    try:
        from database import get_db as _gdb2
        _db2 = await _gdb2()
        try:
            _c = await _db2.execute(
                "SELECT COUNT(*) FROM jobs WHERE (work_type='remote') != (is_remote=1)")
            _n2 = (await _c.fetchone())[0]
            if _n2:
                await _db2.execute(
                    "UPDATE jobs SET is_remote = CASE WHEN work_type='remote' "
                    "THEN 1 ELSE 0 END WHERE (work_type='remote') != (is_remote=1)")
                await _db2.commit()
                logger.warning(f"[Integrity] realigned is_remote on {_n2} rows")
        finally:
            await _db2.close()
    except Exception as e:
        logger.error(f"[Integrity] is_remote realign failed: {e}")

    # REVERSING v2.18.0. Those three sources were dark on purpose, not by
    # accident: Himalayas puts the job itself behind account creation —
    # clicking Apply lands on himalayas.app/signup/talent?redirect=... — which
    # is exactly the kind of board to avoid. Treating "produced zero jobs" as a
    # bug without asking WHY it was off put signup-wall jobs back on the board.
    # Jobicy is the same shape, so it goes dark too.
    _SIGNUP_WALL_SOURCES = SIGNUP_WALL_SOURCES
    try:
        from database import get_db as _gdb3
        _db3 = await _gdb3()
        try:
            _q = ",".join("?" for _ in _SIGNUP_WALL_SOURCES)
            _cur3 = await _db3.execute(
                f"UPDATE source_settings SET enabled = 0 "
                f"WHERE source_key IN ({_q}) AND enabled = 1", _SIGNUP_WALL_SOURCES)
            _off = _cur3.rowcount
            # Existing rows from those sources are dead ends — hide them.
            _cur4 = await _db3.execute(
                f"UPDATE jobs SET status = 'hidden' "
                f"WHERE source IN ({_q}) AND status = 'new'", _SIGNUP_WALL_SOURCES)
            _hid = _cur4.rowcount
            if _off or _hid:
                await _db3.commit()
                logger.warning(
                    f"[Sources] disabled {_off} signup-wall sources, "
                    f"hid {_hid} of their jobs")
        finally:
            await _db3.close()
    except Exception as e:
        logger.error(f"[Sources] signup-wall disable failed: {e}")

    # Re-apply the role-family fence to rows already scored. Scores are written
    # once (scored_at is set, so the Scoring worker skips them), which means a
    # scorer change only affects NEW jobs and the backlog keeps whatever the old
    # logic decided — that is why "Senior Software Engineer" was still sitting
    # in a Data Analyst feed after the fence was fixed. Fuzzy-only, so this
    # costs no API calls.
    try:
        from database import get_db as _gdb4, get_profiles as _gp4
        from ai_engine import score_relevance_fuzzy as _fz, _get_fallback_signature as _sig4
        _profs = await _gp4()
        if _profs:
            _pd = _build_profile_data(_profs)
            _by_id = {p["id"]: p for p in _pd if p.get("id") is not None}
            _db4 = await _gdb4()
            try:
                _cur4 = await _db4.execute(
                    "SELECT id, title, description, search_profile_id, relevance_score "
                    "FROM jobs WHERE status NOT IN ('saved','applied')")
                _rows = await _cur4.fetchall()
                _fixed = 0
                for _r in _rows:
                    _p = _by_id.get(_r["search_profile_id"]) or (_pd[0] if _pd else None)
                    if not _p:
                        continue
                    _f = _fz(_r["title"] or "", (_r["description"] or "")[:3000],
                             _p["title"], _p["expanded"], _p["keywords"],
                             skill_signature=_p.get("signature"))
                    # Only ever demote here: this pass exists to remove roles the
                    # fence now rejects, not to promote anything the AI scored low.
                    if _f <= _FAMILY_FENCE_CAP and (_r["relevance_score"] or 0) > _f:
                        await _db4.execute(
                            "UPDATE jobs SET relevance_score = ?, status = "
                            "CASE WHEN status IN ('saved','applied') THEN status "
                            "ELSE 'hidden' END WHERE id = ?", (_f, _r["id"]))
                        _fixed += 1
                if _fixed:
                    await _db4.commit()
                    logger.warning(
                        f"[Rescore] fence re-applied to {_fixed} previously-scored jobs")
            finally:
                await _db4.close()
    except Exception as e:
        logger.error(f"[Rescore] fence backfill failed: {e}")

    # Repair rows written before the entity decoding and the tightened remote
    # detection. Both are display-facing: a title reading "R&amp;D Finance" and
    # a Boston job badged Remote are visible defects, and existing rows are
    # never rewritten by re-scraping because dedup rejects them.
    try:
        from database import get_db as _gdb5, _clean_text as _ct
        from scraper import _detect_work_type as _dwt
        _db5 = await _gdb5()
        try:
            _cur = await _db5.execute(
                "SELECT id, title, company_name, location FROM jobs "
                "WHERE title LIKE '%&%;%' OR company_name LIKE '%&%;%' "
                "   OR location LIKE '%&%;%'")
            _ents = [dict(r) for r in await _cur.fetchall()]
            for _r in _ents:
                await _db5.execute(
                    "UPDATE jobs SET title=?, company_name=?, location=? WHERE id=?",
                    (_ct(_r["title"]), _ct(_r["company_name"]),
                     _ct(_r["location"]), _r["id"]))
            if _ents:
                await _db5.commit()
                logger.warning(f"[Repair] decoded HTML entities in {len(_ents)} rows")

            # Re-derive work_type where the label contradicts a concrete
            # location. Only ever demotes remote -> hybrid/onsite here.
            _cur = await _db5.execute(
                "SELECT id, title, location, description FROM jobs "
                "WHERE work_type='remote' AND location != '' "
                "  AND location NOT LIKE '%remote%' AND location NOT LIKE '%anywhere%' "
                "  AND location LIKE '%,%'")
            _susp = [dict(r) for r in await _cur.fetchall()]
            _demoted = 0
            for _r in _susp:
                _wt = _dwt({"title": _r["title"], "location": _r["location"],
                            "description": _r["description"] or ""})
                if _wt != "remote":
                    await _db5.execute(
                        "UPDATE jobs SET work_type=?, is_remote=0 WHERE id=?",
                        (_wt, _r["id"]))
                    _demoted += 1
            if _demoted:
                await _db5.commit()
                logger.warning(
                    f"[Repair] re-labelled {_demoted}/{len(_susp)} rows that claimed "
                    f"remote with a concrete location")
        finally:
            await _db5.close()
    except Exception as e:
        logger.error(f"[Repair] backfill failed: {e}")

    # Purge rows the previous US filter let through: open-ended locations
    # qualified by a non-US region ("Anywhere In South America"), European
    # cities that were not in the list (Cologne, Dusseldorf, Nuremberg), and
    # German-language postings identifiable by their (m/w/d) gender marker.
    try:
        from database import get_db as _gdb6, is_us_location as _isus, \
            looks_non_us_posting as _nonus
        _db6 = await _gdb6()
        try:
            _cur6 = await _db6.execute(
                "SELECT id, title, location FROM jobs WHERE status != 'hidden'")
            _rows6 = [dict(r) for r in await _cur6.fetchall()]
            _kill = [r["id"] for r in _rows6
                     if ((r["location"] or "").strip()
                         and not _isus(r["location"]))
                     or _nonus(r["title"] or "")]
            for _i in range(0, len(_kill), 400):
                _chunk = _kill[_i:_i + 400]
                await _db6.execute(
                    f"UPDATE jobs SET status='hidden' WHERE id IN "
                    f"({','.join('?' for _ in _chunk)})", _chunk)
            if _kill:
                await _db6.commit()
                logger.warning(f"[Repair] hid {len(_kill)} non-US rows")
        finally:
            await _db6.close()
    except Exception as e:
        logger.error(f"[Repair] non-US purge failed: {e}")

    # LinkedIn rows already stored as remote on the strength of its f_WT
    # filter alone. A live f_WT=2 query returned Lockheed Martin in Lexington
    # KY and CACI in Washington DC, so any city-anchored LinkedIn "remote" row
    # is downgraded to hybrid — honest, and it keeps them out of the Remote
    # filter until a description proves otherwise.
    try:
        from database import get_db as _gdb7
        _db7 = await _gdb7()
        try:
            _cur7 = await _db7.execute(
                "UPDATE jobs SET work_type='hybrid', is_remote=0 "
                "WHERE source='linkedin' AND work_type='remote' "
                "  AND location != '' "
                "  AND lower(location) NOT LIKE '%remote%' "
                "  AND lower(location) NOT LIKE '%anywhere%' "
                "  AND lower(location) NOT IN ('united states','usa','us') "
                "  AND (location LIKE '%,%' OR lower(location) LIKE '%area%' "
                "       OR lower(location) LIKE '%metro%' OR lower(location) LIKE '%greater%')")
            if _cur7.rowcount:
                await _db7.commit()
                logger.warning(
                    f"[Repair] downgraded {_cur7.rowcount} city-anchored LinkedIn "
                    f"'remote' rows to hybrid")
        finally:
            await _db7.close()
    except Exception as e:
        logger.error(f"[Repair] linkedin remote downgrade failed: {e}")

    # Run cleanup on startup to archive stale jobs immediately
    try:
        result = await cleanup_old_jobs()
        logger.info(
            f"[Startup Cleanup] Archived {result['archived']} jobs older than the retention window, "
            f"purged {result['purged']}. Active: {result['active_jobs']}"
        )
    except Exception as e:
        logger.error(f"[Startup Cleanup] Failed: {e}")

    # One-time cleanup: remove jobs from old/deleted profiles (v1.8.1)
    try:
        from database import get_db
        db = await get_db()
        active_profiles = await get_profiles()
        active_ids = {p["id"] for p in active_profiles}
        if active_ids:
            placeholders = ",".join("?" for _ in active_ids)
            cursor = await db.execute(
                f"SELECT COUNT(*) FROM jobs WHERE search_profile_id IS NOT NULL AND search_profile_id NOT IN ({placeholders})",
                list(active_ids),
            )
            orphan_count = (await cursor.fetchone())[0]
            if orphan_count > 0:
                await db.execute(
                    f"DELETE FROM jobs WHERE search_profile_id IS NOT NULL AND search_profile_id NOT IN ({placeholders})",
                    list(active_ids),
                )
                await db.commit()
                logger.info(f"[Startup Cleanup] Removed {orphan_count} jobs from old/deleted profiles")
        await db.close()
    except Exception as e:
        logger.error(f"[Startup Cleanup] Old profile cleanup failed: {e}")

    # A profile deleted from the UI is now purged outright (row, jobs, archive)
    # — and any profile soft-deleted under the old build is finished off here.
    try:
        from database import purge_inactive_profiles
        for gone in await purge_inactive_profiles():
            logger.info(f"[Startup Cleanup] Purged deleted profile #{gone['id']} "
                        f"'{gone['title']}': {gone['jobs']} jobs, {gone['archived']} archived")
    except Exception as e:
        logger.error(f"[Startup Cleanup] Inactive profile purge failed: {e}")

    # PURGE_PROFILES=Devops — the owner's instruction on 22 Sep 2026 ("remove it
    # for now … clear all its related data too"), carried out at boot because
    # the delete route sits behind the site password.
    try:
        from config import settings as _ps
        wanted = {t.strip().lower() for t in (_ps.purge_profiles or "").split(",") if t.strip()}
        if wanted:
            from database import get_db as _gdb, _purge_profile_rows, _write_lock as _wl
            for p in await get_profiles():
                if (p.get("title") or "").strip().lower() in wanted:
                    async with _wl():
                        _db = await _gdb()
                        try:
                            gone = await _purge_profile_rows(_db, p["id"])
                            await _db.commit()
                        finally:
                            await _db.close()
                    logger.warning(f"[Startup Cleanup] PURGE_PROFILES: removed profile "
                                   f"#{p['id']} '{p['title']}' with {gone['jobs']} jobs")
    except Exception as e:
        logger.error(f"[Startup Cleanup] PURGE_PROFILES failed: {e}")

    # ENABLE_SOURCES=adzuna,jooble,... — switch named sources on at boot.
    try:
        from config import settings as _es
        keys = [t.strip().lower() for t in (_es.enable_sources or "").split(",") if t.strip()]
        if keys:
            from database import update_source_setting, get_enabled_sources
            refused = [k for k in keys if k in SIGNUP_WALL_SOURCES]
            if refused:
                logger.warning(f"[Startup] ENABLE_SOURCES: refusing apply-inside boards {refused}")
            keys = [k for k in keys if k not in SIGNUP_WALL_SOURCES]
            before = await get_enabled_sources()
            for key in keys:
                if key not in before:
                    await update_source_setting(key, True)
            after = await get_enabled_sources()
            lit = [k for k in keys if k in after and k not in before]
            logger.warning(f"[Startup] ENABLE_SOURCES: {len(lit)} switched on {lit}; "
                           f"already on: {[k for k in keys if k in before]}; "
                           f"unknown: {[k for k in keys if k not in after]}")
    except Exception as e:
        logger.error(f"[Startup] ENABLE_SOURCES failed: {e}")

    # NOTE: removed startup score inflation (was forcing all jobs to 75)
    # Let real AI/fuzzy scores stand — filter handles visibility

    # Report which optional API keys are configured
    from config import settings as _cfg
    _keys = {
        "USAJOBS_API_KEY": bool(_cfg.usajobs_api_key),
        "JOOBLE_API_KEY": bool(_cfg.jooble_api_key),
        "ADZUNA_APP_ID/KEY": bool(_cfg.adzuna_app_id and _cfg.adzuna_app_key),
        "CAREERJET_AFFID": bool(_cfg.careerjet_affid),
        "FINDWORK_TOKEN": bool(_cfg.findwork_token),
        "SERPAPI_KEY": bool(_cfg.serpapi_key),
        "RAPIDAPI_KEY": bool(_cfg.rapidapi_key),
    }
    configured = [k for k, v in _keys.items() if v]
    missing = [k for k, v in _keys.items() if not v]
    logger.info(f"[Startup] API keys configured: {configured or 'NONE'}")
    if missing:
        logger.warning(f"[Startup] API keys MISSING (sources will be skipped): {missing}")

    # Continuous scrape loop — smart cooldowns based on what sources ran
    # Fast cycles (Remotive/RemoteOK/WWR only): 30s cooldown
    # JobSpy cycles: 90s cooldown (anti-bot needs breathing room)
    # Full cycles (all sources): 120s cooldown
    # ── v2.3.0: Independent per-source workers ──
    # Instead of one loop where sources take turns behind a shared cooldown, each
    # source group runs in its OWN loop at its OWN cadence, all in parallel. They
    # all write to the shared DB (deduped on insert, WAL handles concurrent
    # writers); a separate Scoring worker classifies unscored jobs and hides
    # off-target ones. No source waits on any other.
    async def _for_each_profile(fn, *args):
        profiles = await get_profiles()
        for p in (profiles or []):
            try:
                await fn(p, *args)
            except Exception as e:
                logger.error(f"[Worker] {getattr(fn, '__name__', 'fn')} failed for {p.get('title')}: {e}")

    async def _worker(name: str, interval: int, body, *, wait=asyncio.sleep,
                      start_to_start: bool = False):
        await asyncio.sleep(3)  # small startup stagger
        while True:
            t0 = time.monotonic()
            try:
                await body()
            except Exception as e:
                logger.error(f"[Worker:{name}] crashed: {e}")
            # v2.60.0: rate-limited ATS sweeps now take minutes (every board read,
            # politely), so their interval runs start to start; a fixed sleep
            # after the body would stretch a 10-minute cadence to ~15.
            elapsed = time.monotonic() - t0
            await wait(max(30.0, interval - elapsed) if start_to_start else interval)

    # One independent worker per ATS platform — each rotates its own companies
    # at its own cadence, so a slow platform (Workday POST+pagination) never
    # holds up the fast ones (Greenhouse/Ashby).
    _ats_cycles = {}

    def _make_ats_body(platform: str, shard: int = 0, shards: int = 1):
        """One body per platform SHARD. Greenhouse alone has ~1,700 companies;
        a single worker sweeps them sequentially, so a job posted just after
        its company was visited waits a full sweep to be found. Splitting the
        roster across parallel workers cuts that wait by the shard count."""
        _key = f"{platform}#{shard}"
        _ats_cycles[_key] = 0
        async def _body():
            # One sweep for ALL profiles (3 Oct 2026: per-profile sweeps fetched every board twice)
            from scraper import scrape_ats_all_profiles
            _ats_cycles[_key] += 1
            await scrape_ats_all_profiles(
                await get_profiles() or [], _ats_cycles[_key], [platform],
                shard, shards)
        return _body

    _jobspy_cycle = {"n": 0}

    indeed_cycle = 0

    async def _indeed_fast_body():
        nonlocal indeed_cycle
        from scraper import indeed_fast_pass
        await indeed_fast_pass(await get_profiles(), indeed_cycle)
        indeed_cycle += 1

    async def _jobspy_body():
        from scraper import scrape_jobspy_for_profile
        _jobspy_cycle["n"] += 1
        # Pass the cycle number so the term window rotates across all
        # profile-correct titles over time (not just the first 8 every run).
        await _for_each_profile(scrape_jobspy_for_profile, _jobspy_cycle["n"])

    async def _builtin_body():
        from builtin_source import builtin_pass
        from database import get_enabled_sources
        if "builtin" not in await get_enabled_sources():
            return
        profiles = await get_profiles()
        if profiles:
            await builtin_pass(profiles, remote_default=settings.remote_only)

    async def _light_body():
        from scraper import scrape_light_for_profile
        await _for_each_profile(scrape_light_for_profile)

    def _make_linkedin_body(work_type: str):
        """One worker per workplace type. They were running sequentially inside
        a single body, so a cycle was 6 terms x 3 types x up to 12 pages before
        it came round again. Running the three in parallel cuts that wait to a
        third."""
        _st = {"cycle": 0}

        async def _body():
            from scraper import scrape_linkedin_guest, _build_profile_terms
            from database import get_enabled_sources
            if "linkedin" not in await get_enabled_sources():
                return
            if not settings.proxy_url:
                # v2.64.0: Railway's own IP answered LinkedIn's guest search with
                # 200 + 10 cards on 18 Dec (v2.39.0 had seen 403s). Without a
                # proxy only the remote worker runs, as a small fresh-first pass
                # with a circuit breaker (scraper.linkedin_free_pass); hybrid and
                # onsite stay proxy-only.
                if work_type != "remote":
                    _log_once(f"linkedin-no-proxy-{work_type}",
                              f"[LinkedIn] {work_type}: proxy-only; free mode runs remote only.")
                    return
                from scraper import linkedin_free_pass
                await linkedin_free_pass(await get_profiles() or [])
                return
            profiles = await get_profiles()
            if not profiles:
                return
            _st["cycle"] += 1
            cycle = _st["cycle"]
            total = 0
            for profile in profiles:
                terms = _build_profile_terms(profile) or [profile["title"]]
                window = 6
                start = (cycle * window) % max(len(terms), 1)
                picked = [terms[(start + i) % len(terms)]
                          for i in range(min(window, len(terms)))]
                for term in picked:
                    try:
                        r = await scrape_linkedin_guest(
                            term, "United States", profile["id"],
                            pages=12, days=1, work_type=work_type)
                        total += len(r)
                    except Exception as e:
                        logger.error(f"[LinkedInGuest] '{term}'/{work_type}: {e}")
                    await asyncio.sleep(1.5)
            logger.info(f"[LinkedInGuest/{work_type}] cycle {cycle}: +{total} new")
        return _body

    async def _linkedin_body():
        """LinkedIn via its public guest feed — ~2.9KB/job instead of JobSpy's
        ~200KB, so it can run continuously without draining proxy bandwidth.
        Rotates a small term window per cycle to widen coverage over time."""
        from scraper import scrape_linkedin_guest, _build_profile_terms
        from database import get_enabled_sources
        if "linkedin" not in await get_enabled_sources():
            return
        profiles = await get_profiles()
        if not profiles:
            return
        cycle = _linkedin_state["cycle"] = _linkedin_state["cycle"] + 1
        total = 0
        for profile in profiles:
            terms = _build_profile_terms(profile) or [profile["title"]]
            window = 6
            start = (cycle * window) % max(len(terms), 1)
            picked = [terms[(start + i) % len(terms)] for i in range(min(window, len(terms)))]
            for term in picked:
                # One pass per workplace type. The cards carry no remote hint and
                # no description, so querying them together made every LinkedIn
                # row default to onsite. Asking LinkedIn per type is the only way
                # to label remote/hybrid correctly.
                for wt in ("remote", "hybrid", "onsite"):
                    try:
                        # days=1: only postings from the last 24h, so deep
                        # pagination spends its pages on genuinely new jobs
                        # instead of re-walking the same week.
                        # pages=12 is a CEILING, not a cost — the scraper stops
                        # after two pages that add nothing new, so a quiet cycle
                        # still costs two pages.
                        r = await scrape_linkedin_guest(
                            term, "United States", profile["id"],
                            pages=12, days=1, work_type=wt)
                        total += len(r)
                    except Exception as e:
                        logger.error(f"[LinkedInGuest] '{term}'/{wt}: {e}")
                    await asyncio.sleep(1.5)
        logger.info(f"[LinkedInGuest] cycle {cycle}: +{total} new jobs")

    async def _enrich_body():
        from scraper import enrich_missing_descriptions
        if not settings.proxy_url:
            # This enricher only serves LinkedIn rows (300KB pages that need
            # the residential proxy). No proxy = nothing it can fetch.
            _log_once("enrich-no-proxy",
                      "[Enrich] no PROXY_URL configured — LinkedIn enricher idle.")
            return
        await enrich_missing_descriptions(limit=12)

    async def _enrich_ats_body():
        from ats_scraper import enrich_ats_descriptions
        # Back to 60 now that writes no longer block the fetch loop. The
        # earlier cut to 20 was compensating for write-lock contention that has
        # since been removed at its source.
        await enrich_ats_descriptions(limit=60)

    async def _scoring_body():
        global last_scrape_result
        from database import get_unscored_jobs
        profiles = await get_profiles()
        if not profiles:
            return
        # 1500, was 400. Most jobs now resolve on fuzzy alone (no network call),
        # so a pass is far cheaper and the 12k unscored backlog can drain
        # instead of growing behind the ATS intake.
        jobs = await get_unscored_jobs(limit=1500)
        scored = 0
        if jobs:
            scored, _ = await _classify_and_store(jobs, profiles)
        # Heartbeat so /api/status reflects the live worker model.
        last_scrape_result = {
            "status": "running",
            "mode": "workers",
            "last_classified": scored,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    # Rotates the LinkedIn guest-feed search-term window across cycles.
    _linkedin_state = {"cycle": 0}

    # Always-on AI discovery bot — grows the ATS roster by itself.
    _disc = {"keys": None}

    async def _seed_disc_keys():
        if _disc["keys"] is None:
            from ats_scraper import load_companies
            from database import get_discovered_companies
            keys = {(c["slug"].lower(), c["ats"].lower()) for c in load_companies()}
            for c in await get_discovered_companies():
                keys.add((c["slug"].lower(), c["ats"].lower()))
            _disc["keys"] = keys
            logger.info(f"[Discovery] seeded with {len(keys)} known companies")

    async def _discovery_body():
        from discovery import run_discovery_round
        from database import add_discovered_company, count_discovered_companies
        await _seed_disc_keys()
        found = await run_discovery_round(_disc["keys"])
        for c in found:
            await add_discovered_company(c)
        if found:
            total = await count_discovered_companies()
            sample = ", ".join(f"{c['name']}({c['ats']}:{c['jobs_seen']})" for c in found[:8])
            logger.info(f"[Discovery] +{len(found)} new companies (bot total {total}) — {sample}")

    async def _ats_harvest_body():
        """URL-harvest discovery: pull real ATS slugs out of jobs we already
        scraped. Free (no LLM), far higher yield than name-guessing. This was
        only reachable from the legacy run_scrape_cycle path, so in workers
        mode it never ran — that is why the roster grew so slowly."""
        from ats_discovery import discover_new_ats_companies
        stats = await discover_new_ats_companies()
        n = stats.get("verified_new", 0)
        if n:
            from database import count_discovered_companies
            total = await count_discovered_companies()
            sample = ", ".join(
                f"{a['ats']}:{a['name']}" for a in stats.get("added", [])[:8]
            )
            logger.info(
                f"[Discovery/Harvest] +{n} companies (bot total {total}) — {sample}"
            )
        else:
            logger.info(
                f"[Discovery/Harvest] 0 new "
                f"(scanned {stats.get('jobs_scanned',0)} jobs, "
                f"{stats.get('failed_verify',0)} failed verify)"
            )

    async def _workday_discovery_body():
        # Gentle, infrequent Workday discovery (shared IP with the Workday scraper).
        from discovery import run_workday_discovery_round
        from database import add_discovered_company, count_discovered_companies
        await _seed_disc_keys()
        found = await run_workday_discovery_round(_disc["keys"])
        for c in found:
            await add_discovered_company(c)
        if found:
            total = await count_discovered_companies()
            sample = ", ".join(f"{c['name']}(wd:{c['jobs_seen']})" for c in found[:6])
            logger.info(f"[Discovery/Workday] +{len(found)} new Workday employers (bot total {total}) — {sample}")

    # One worker per ATS platform. Fast public APIs now sweep ALL their companies
    # every run (no rotation), so intervals are sized to a full sweep + politeness.
    # Sharded: several workers per platform, each taking every Nth company, so
    # the roster is swept in parallel rather than one company at a time.
    # Greenhouse ~1,700 companies / 4 shards, Ashby ~1,080 / 3, and so on.
    # Cadence (3 Oct 2026 cost audit): sweeps every 1-3 min inserted 0 rows per pass for ~1 visible
    # job an hour at 1.17 vCPU / 5.5 GB. 10-20 min loses nothing on a 2-day board; BoardClient
    # answers unchanged boards with 304/empty so a pass is now cheap anyway.
    for _sh in range(4):
        asyncio.create_task(_worker(
            f"ATS-greenhouse-{_sh+1}", 300, _make_ats_body("greenhouse", _sh, 4),
            start_to_start=True))
    for _sh in range(3):
        asyncio.create_task(_worker(
            f"ATS-ashby-{_sh+1}", 300, _make_ats_body("ashby", _sh, 3),
            start_to_start=True))
    for _sh in range(2):
        asyncio.create_task(_worker(
            f"ATS-lever-{_sh+1}", 300, _make_ats_body("lever", _sh, 2),
            start_to_start=True))
    for _sh in range(2):
        asyncio.create_task(_worker(
            f"ATS-smartrecruiters-{_sh+1}", 600,
            _make_ats_body("smartrecruiters", _sh, 2)))
    asyncio.create_task(_worker("ATS-workday", 900, _make_ats_body("workday"), start_to_start=True))           # rotates (buckets=4), WAF-sensitive
    # Cloudflare-fronted platforms: low concurrency + long intervals. Workable
    # answered ~40 quick probes with a 24-hour 429 ban, so these are swept
    # gently (and via the residential proxy when one is configured).
    asyncio.create_task(_worker("ATS-workable", 1200, _make_ats_body("workable")))
    asyncio.create_task(_worker("ATS-recruitee", 1200, _make_ats_body("recruitee")))
    asyncio.create_task(_worker("ATS-breezy", 1200, _make_ats_body("breezy")))
    # v2.43.0 — seven more platforms (ats_more.py). Owner: "You need to be
    # scrapping them too thats why we have workers for them too". Their
    # rosters start from a handful of seeds and grow through the harvest
    # (URL patterns + name-fuzz for the slug-only ones).
    for _plat, _every in (("ukg", 900), ("oracle", 900), ("adp", 900), ("rippling", 900),
                          ("bamboohr", 900), ("jobvite", 1200), ("icims", 1200), ("jazzhr", 1200)):
        asyncio.create_task(_worker(f"ATS-{_plat}", _every, _make_ats_body(_plat)))
    # Non-ATS source groups + scoring + discovery:
    # 300s, was 120s. Every remote board in this group reports "inserted 0 new"
    # cycle after cycle (Remotive 19 found -> 0 new, TheMuse 100 -> 0) because
    # cross-source dedup already has those jobs. Polling them 3x/hour instead of
    # 30x frees request budget for the ATS sweep that is actually producing.
    asyncio.create_task(_worker("Light", 900, _light_body))
    # Built In (v2.57.0): its own fast worker, every 5 minutes, last-day window.
    asyncio.create_task(_worker("BuiltIn", 300, _builtin_body))
    asyncio.create_task(_worker("Indeed-fast", 300, _indeed_fast_body))
    asyncio.create_task(_worker("JobSpy", 1800, _jobspy_body)) # LinkedIn/Indeed anti-bot: long interval
    # Three parallel LinkedIn workers, one per workplace type. Remote runs
    # most often because it is the filter the board is browsed with.
    # v2.67.0: every 10 min, start to start; each free pass reads the last 15 min
    # (scraper.LI_FREE_WINDOW_SECONDS), so consecutive windows overlap.
    asyncio.create_task(_worker("LinkedIn-remote", 600, _make_linkedin_body("remote"),
                                start_to_start=True))
    asyncio.create_task(_worker("LinkedIn-hybrid", 600, _make_linkedin_body("hybrid")))
    asyncio.create_task(_worker("LinkedIn-onsite", 600, _make_linkedin_body("onsite")))
    # Backfill descriptions on rows that arrived without one (LinkedIn's guest
    # feed has no description, and the skill-signature rescue — the mechanism
    # that catches a role hidden by its title — cannot run without one).
    # 30-min interval and a 12-row cap because each LinkedIn page is ~300KB
    # through the metered proxy; the queue drains and then idles.
    asyncio.create_task(_worker("Enrich", 1800, _enrich_body))
    # Workable and Breezy hand back a job LIST with no description field at all,
    # so 100% of their rows (199 + 287 measured 2026-09-02) were being scored
    # blind — and a blind row can never trigger the skill-signature rescue.
    # These are direct-apply employer jobs, the most valuable kind on the board.
    # Runs 3x more often than the LinkedIn enricher with a 5x cap because the
    # payloads are ~6KB of JSON and ~22KB of HTML, not a ~300KB LinkedIn render.
    # Deliberately a backfill and not a fetch-time call: here the row has already
    # survived the US and title filters, so only jobs that made the board cost
    # a second request.
    asyncio.create_task(_worker("Enrich-ATS", 900, _enrich_ats_body))
    from database import wait_for_scoring
    # Keep paid inference on its existing batch cadence.
    score_wait = asyncio.sleep if settings.anthropic_api_key else wait_for_scoring
    asyncio.create_task(_worker("Scoring", 60, _scoring_body, wait=score_wait))# classify + hide, keeps up with inflow
    asyncio.create_task(_worker("Discovery", 900, _discovery_body)) # AI finds new companies, forever
    # v2.69.0 (agreed with Codex 21 Dec): during the shared-pace trial the only
    # Workday traffic is the paced sweep. Discovery and Seed send raw requests
    # outside the shared limiter, so they stay off; the roster is 2,200+ already.
    from ats_scraper import WORKDAY_TRIAL_QUIET   # v2.69.2: one shared switch
    if not WORKDAY_TRIAL_QUIET:
        asyncio.create_task(_worker("Discovery-Workday", 5400, _workday_discovery_body)) # gentle, every 90min

    async def _workday_seed_body():
        """Walk sources/workday_seed_tenants.txt: big US employers likely on
        Workday. Each guess is verified live by _find_workday_site (host by
        404-vs-422, board from robots.txt) and only real boards join the
        roster. 12 guesses per pass, already-known tenants skipped."""
        import pathlib
        import httpx
        from ats_discovery import _find_workday_site
        from ats_scraper import load_companies_merged, no_cookie_jar
        from database import add_discovered_company
        f = pathlib.Path(__file__).parent / "sources" / "workday_seed_tenants.txt"
        names = [ln.strip().lower() for ln in f.read_text().splitlines()
                 if ln.strip() and not ln.startswith("#")]
        known = {(c.get("tenant") or c.get("slug") or "").lower()
                 for c in await load_companies_merged() if c.get("ats") == "workday"}
        todo = [n for n in dict.fromkeys(names) if n not in known and n not in _wd_seed_tried]
        if not todo:
            return
        batch = todo[:12]
        added = []
        async with httpx.AsyncClient(timeout=15, cookies=no_cookie_jar(),
                                     headers={"User-Agent": "Mozilla/5.0"}) as client:
            for t in batch:
                _wd_seed_tried.add(t)
                try:
                    found = await _find_workday_site(client, t)
                except Exception as e:
                    logger.debug(f"[Workday-Seed] {t}: {e}")
                    continue
                if found:
                    await add_discovered_company({
                        "slug": found["tenant"], "ats": "workday", "name": t,
                        "tenant": found["tenant"], "wd": found["wd"], "site": found["site"],
                        "jobs_seen": found.get("total", 0)})
                    added.append(f"{t}:{found['site']}({found.get('total')})")
        logger.info(f"[Workday-Seed] tried {len(batch)}, added {len(added)} "
                    f"({len(todo) - len(batch)} left): {', '.join(added)}")

    if not WORKDAY_TRIAL_QUIET:
        asyncio.create_task(_worker("Workday-Seed", 3600, _workday_seed_body))
    asyncio.create_task(_worker("Discovery-Harvest", 600, _ats_harvest_body))  # URL-harvest: free, high-yield roster growth

    # Re-validate everything currently VISIBLE against the current scorer, once
    # per boot. A scorer fix does nothing to the backlog on its own: dedup means
    # a job is never re-scraped, and update_job_scores() only ever runs on new
    # rows — so when "Intelligence Analyst" was removed as a Business
    # Intelligence variant, the criminal-intelligence jobs it had already scored
    # 100 stayed exactly where they were, at the top of the feed.
    #
    # Only visible rows need checking. This class of fix can only ever LOWER a
    # score, so a row already hidden below the threshold cannot be wrongly
    # hidden; scanning the visible head is both sufficient and ~5x cheaper.
    # Fuzzy only — no AI calls, no tokens. Runs as a task so it never delays boot.
    asyncio.create_task(_rescore_visible_backfill())
    from builtin_source import repair_stored_day_labels
    asyncio.create_task(repair_stored_day_labels())
    logger.info("[Workers] Launched 10 workers — 5 ATS platforms + Light + JobSpy + Scoring + Discovery + Discovery-Workday")

    # Keep deep sweep and cleanup on scheduler
    scheduler.add_job(
        scheduled_deep_sweep,
        "interval",
        hours=12,
        id="deep_sweep",
        replace_existing=True,
    )
    # Hourly, not once at 3AM. Retention is 3 days with no archive step, and the
    # ATS layer now ingests onsite/hybrid too, so waiting a full day between
    # sweeps lets the volume pile up on a 454MB disk.
    scheduler.add_job(
        scheduled_cleanup,
        "interval",
        hours=1,
        id="hourly_cleanup",
        replace_existing=True,
    )
    scheduler.start()
    logger.info("[Scheduler] Parallel source workers running. Deep sweep 12h, cleanup hourly.")

    # Self-healing title expansion — only re-expands profiles whose search terms
    # look polluted (heuristic seniority junk from a past AI outage). Clean
    # profiles are skipped, so this costs ~0 AI calls once healed.
    asyncio.create_task(_re_expand_profiles())

    # Reprocess existing jobs to fix direct_apply and posted_at on startup
    asyncio.create_task(_reprocess_existing_jobs())

    # One-time fix: clear fake posted_at where it was set to scrape time
    # LinkedIn doesn't give real post dates, so posted_at=first_seen_at is fake
    async def _fix_fake_posted_at():
        from database import get_db
        db = await get_db()
        try:
            result = await db.execute(
                "UPDATE jobs SET posted_at = '' WHERE posted_at = first_seen_at AND posted_at != ''"
            )
            await db.commit()
            logger.info(f"[Startup] Cleared {result.rowcount} fake posted_at timestamps")
        except Exception as e:
            logger.error(f"[Startup] Fix fake posted_at failed: {e}")
        finally:
            await db.close()
    asyncio.create_task(_fix_fake_posted_at())

    # Re-derive work_type for every row that has a description to judge on.
    # See _fix_work_types for the measurement behind it.
    asyncio.create_task(_fix_work_types())

    yield
    scheduler.shutdown()
    try:
        from database import close_reader
        await close_reader()
    except Exception:
        pass


app = FastAPI(title="ScoutPilot", lifespan=lifespan)
app.mount("/static", StaticFiles(directory="static"), name="static")
templates = Jinja2Templates(directory="templates")

# ──────────────────────────────────────────────
# Password Protection
# ──────────────────────────────────────────────

# Generate a random session token on startup (changes each deploy = extra safe)
_AUTH_TOKEN = secrets.token_hex(32)

# Valid session tokens (in-memory, survives for the life of this process)
_valid_sessions: set[str] = set()

# Parse comma-separated passwords (supports multiple users)
_passwords: set[str] = {p.strip() for p in settings.site_password.split(",") if p.strip()}


# Sessions used to live only in _valid_sessions (process memory), so EVERY
# deploy signed the owner out and the board went blank until he logged in
# again — 24 Sep, ~20 deploys, "NOTHING SHOWS". A session id is now a nonce plus
# an HMAC keyed by the site password(s): it survives restarts, and changing the
# password still revokes every session.
_wd_seed_tried: set = set()

_SESSION_KEY = hashlib.sha256(("scoutpilot-session|" + "|".join(sorted(_passwords))).encode()).digest()


def _sign_nonce(nonce: str) -> str:
    import hmac
    return hmac.new(_SESSION_KEY, nonce.encode(), hashlib.sha256).hexdigest()[:32]


def _make_session_id() -> str:
    """Create a new signed session ID."""
    nonce = secrets.token_hex(16)
    return f"{nonce}.{_sign_nonce(nonce)}"


def _session_ok(session_id: str) -> bool:
    import hmac
    if not session_id:
        return False
    if session_id in _valid_sessions:
        return True
    nonce, _, sig = session_id.partition(".")
    return bool(nonce and sig) and hmac.compare_digest(sig, _sign_nonce(nonce))


def _validate_xhire_jwt(token: str) -> bool:
    """Xhire Suite SSO — verify a JWT minted by the Xhire app using the shared
    HS256 secret. Returns True only for a valid, non-suspended token.

    Fully guarded: if the secret is unset or PyJWT isn't installed, returns
    False so the caller falls back to normal password auth. Never raises.
    """
    if not token or not settings.jwt_secret:
        return False
    try:
        import jwt as _pyjwt
        payload = _pyjwt.decode(token, settings.jwt_secret, algorithms=["HS256"])
        if payload.get("suspended"):
            return False
        return True
    except Exception:
        return False


class AuthMiddleware(BaseHTTPMiddleware):
    """Block all routes except /login when SITE_PASSWORD is set and user has no session."""

    OPEN_PATHS = {"/login", "/favicon.ico", "/healthz", "/api/test-sources", "/api/debug/scrape-log", "/api/debug/sources", "/api/debug/outbound-ip", "/api/debug/storage", "/api/debug/storage-reclaim", "/api/debug/pipeline", "/api/status", "/api/ats-pages", "/api/debug/ats-probe", "/api/debug/workday-raw", "/api/debug/workday-matrix", "/api/debug/ua-matrix", "/api/debug/workday-root", "/api/debug/workday-find", "/api/debug/profile", "/api/debug/http-probe", "/api/debug/builtin-probe", "/api/debug/freshness"}

    async def dispatch(self, request: Request, call_next):
        # If no password configured, let everything through
        if not _passwords:
            return await call_next(request)

        path = request.url.path

        # Always allow login page and static assets
        if path in self.OPEN_PATHS or path.startswith("/static"):
            return await call_next(request)

        # Check for valid session cookie
        session_id = request.cookies.get("sp_session")
        if _session_ok(session_id):
            return await call_next(request)

        # Xhire Suite SSO — accept a valid Xhire JWT (query param on first hit,
        # cookie, or Authorization: Bearer). On success, mint an sp_session and
        # set the cookie so subsequent requests use the normal session path.
        # This is purely additive: password login is unchanged, and if the
        # shared secret is unset this whole block is a no-op.
        xhire_tok = (
            request.query_params.get("xhire_token")
            or request.cookies.get("xhire_token")
            or (request.headers.get("authorization", "").replace("Bearer ", "")
                if request.headers.get("authorization", "").startswith("Bearer ") else "")
        )
        if xhire_tok and _validate_xhire_jwt(xhire_tok):
            new_sid = _make_session_id()
            _valid_sessions.add(new_sid)
            response = await call_next(request)
            response.set_cookie(
                "sp_session", new_sid,
                httponly=True, max_age=60 * 60 * 24 * 30, samesite="lax",
            )
            # Persist the Xhire token (httponly) so the "Prep for this job"
            # feature can call the Xhire API server-side on the user's behalf.
            response.set_cookie(
                "xhire_token", xhire_tok,
                httponly=True, max_age=60 * 60 * 24 * 30, samesite="lax",
            )
            return response

        # Not authenticated — redirect browser requests, block API calls
        if path.startswith("/api/"):
            return JSONResponse({"error": "unauthorized"}, status_code=401)
        return RedirectResponse("/login", status_code=302)


app.add_middleware(AuthMiddleware)


@app.get("/healthz")
async def healthz():
    """Unauthenticated health check — shows DB path and job count."""
    import os
    from database import get_db, DB_PATH
    info = {"db_path": DB_PATH, "db_exists": os.path.exists(DB_PATH), "version": BUILD_VERSION}
    try:
        db = await get_db()
        row = await db.execute("SELECT COUNT(*) as cnt FROM jobs")
        result = await row.fetchone()
        info["job_count"] = result[0] if result else 0
        await db.close()
    except Exception as e:
        info["db_error"] = str(e)
    # Check if /data/ directory exists and list contents
    try:
        info["data_dir_exists"] = os.path.isdir("/data")
        if info["data_dir_exists"]:
            info["data_dir_contents"] = os.listdir("/data")
    except Exception as e:
        info["data_dir_error"] = str(e)
    return info


@app.get("/api/test-sources")
async def test_sources():
    """Test each scraper source from the server — returns HTTP status and sample data."""
    import httpx
    results = {}
    headers = {"User-Agent": "ScoutPilot/1.0 (job search aggregator)"}

    async with httpx.AsyncClient(timeout=20, headers=headers) as client:
        # 1. Remotive
        try:
            r = await client.get("https://remotive.com/api/remote-jobs", params={"limit": 3})
            jobs = r.json().get("jobs", [])
            results["remotive"] = {"status": r.status_code, "jobs": len(jobs), "sample": jobs[0]["title"] if jobs else None}
        except Exception as e:
            results["remotive"] = {"error": str(e)}

        # 2. RemoteOK
        try:
            r = await client.get("https://remoteok.com/api")
            data = r.json()
            jobs = [j for j in data if isinstance(j, dict) and j.get("position")]
            results["remoteok"] = {"status": r.status_code, "jobs": len(jobs), "sample": jobs[0]["position"] if jobs else None}
        except Exception as e:
            results["remoteok"] = {"error": str(e)}

        # 3. Jobicy
        try:
            r = await client.get("https://jobicy.com/api/v2/remote-jobs", params={"count": 50})
            results["jobicy"] = {"status": r.status_code, "body_preview": r.text[:300]}
            if r.status_code == 200:
                data = r.json()
                jobs = data.get("jobs", [])
                results["jobicy"]["jobs"] = len(jobs)
                if jobs:
                    results["jobicy"]["sample"] = jobs[0].get("jobTitle")
        except Exception as e:
            results["jobicy"] = {"error": str(e)}

        # 4. Himalayas
        try:
            r = await client.get("https://himalayas.app/jobs/api", params={"limit": 20})
            results["himalayas"] = {"status": r.status_code, "body_preview": r.text[:300]}
            if r.status_code == 200:
                data = r.json()
                jobs = data.get("jobs", [])
                results["himalayas"]["jobs"] = len(jobs)
                if jobs:
                    results["himalayas"]["sample"] = jobs[0].get("title")
        except Exception as e:
            results["himalayas"] = {"error": str(e)}

        # 5. Arbeitnow
        try:
            r = await client.get("https://www.arbeitnow.com/api/job-board-api", params={"page": 1})
            results["arbeitnow"] = {"status": r.status_code, "body_preview": r.text[:300]}
            if r.status_code == 200:
                data = r.json()
                items = data.get("data", [])
                results["arbeitnow"]["jobs"] = len(items)
                if items:
                    results["arbeitnow"]["sample"] = items[0].get("title")
        except Exception as e:
            results["arbeitnow"] = {"error": str(e)}

        # 6. TheMuse
        try:
            r = await client.get("https://www.themuse.com/api/public/jobs", params={"page": 1, "category": "Data Science"})
            results["themuse"] = {"status": r.status_code}
            if r.status_code == 200:
                data = r.json()
                jobs = data.get("results", [])
                results["themuse"]["jobs"] = len(jobs)
                if jobs:
                    results["themuse"]["sample"] = jobs[0].get("name")
        except Exception as e:
            results["themuse"] = {"error": str(e)}

        # 7. WeWorkRemotely RSS
        try:
            r = await client.get("https://weworkremotely.com/categories/remote-programming-jobs.rss")
            results["weworkremotely"] = {"status": r.status_code, "content_length": len(r.text)}
        except Exception as e:
            results["weworkremotely"] = {"error": str(e)}

        # 8. Glassdoor (via JobSpy — just test if site is reachable)
        try:
            r = await client.get("https://www.glassdoor.com/", follow_redirects=True)
            results["glassdoor"] = {"status": r.status_code, "reachable": r.status_code < 400}
        except Exception as e:
            results["glassdoor"] = {"error": str(e)}

        # 9. ZipRecruiter
        try:
            r = await client.get("https://www.ziprecruiter.com/", follow_redirects=True)
            results["ziprecruiter"] = {"status": r.status_code, "reachable": r.status_code < 400}
        except Exception as e:
            results["ziprecruiter"] = {"error": str(e)}

    # Also get DB source counts
    try:
        from database import get_db
        db = await get_db()
        rows = await db.execute("""
            SELECT source, COUNT(*) as cnt,
                   MAX(first_seen_at) as newest_seen,
                   SUM(CASE WHEN datetime(first_seen_at) > datetime('now', '-1 hour') THEN 1 ELSE 0 END) as last_hour
            FROM jobs
            GROUP BY source ORDER BY cnt DESC
        """)
        db_sources = [dict(r) for r in await rows.fetchall()]
        results["_db_source_counts"] = db_sources
    except Exception as e:
        results["_db_error"] = str(e)

    return results


LOGIN_PAGE_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>ScoutPilot — Login</title>
<link rel="icon" type="image/svg+xml" href="/static/favicon.svg">
<style>
  :root { --bg: #0f1117; --surface: #1a1d2e; --border: #2a2d3e; --text: #e2e8f0; --muted: #94a3b8; --accent: #818cf8; }
  * { margin: 0; padding: 0; box-sizing: border-box; }
  body { background: var(--bg); color: var(--text); font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif; min-height: 100vh; display: flex; align-items: center; justify-content: center; }
  .login-box { background: var(--surface); border: 1px solid var(--border); border-radius: 16px; padding: 40px 36px; width: 100%%; max-width: 380px; text-align: center; box-shadow: 0 8px 32px rgba(0,0,0,0.4); }
  h1 { font-size: 1.6rem; background: linear-gradient(90deg, #818cf8, #c084fc); -webkit-background-clip: text; -webkit-text-fill-color: transparent; margin-bottom: 6px; }
  .sub { color: var(--muted); font-size: 0.85rem; margin-bottom: 24px; }
  input[type=password] { width: 100%%; padding: 12px 16px; border-radius: 10px; border: 1px solid var(--border); background: var(--bg); color: var(--text); font-size: 1rem; outline: none; margin-bottom: 16px; transition: border 0.2s; }
  input[type=password]:focus { border-color: var(--accent); }
  button { width: 100%%; padding: 12px; border-radius: 10px; border: none; background: linear-gradient(135deg, #818cf8, #6366f1); color: #fff; font-size: 1rem; font-weight: 600; cursor: pointer; transition: opacity 0.2s; }
  button:hover { opacity: 0.9; }
  .error { color: #f87171; font-size: 0.8rem; margin-top: 12px; }
  .lock { font-size: 2.5rem; margin-bottom: 12px; }
</style>
</head>
<body>
<div class="login-box">
  <div class="lock">🔒</div>
  <h1>ScoutPilot</h1>
  <p class="sub">Enter the access password to continue</p>
  <form method="POST" action="/login">
    <input type="password" name="password" placeholder="Password" autofocus required>
    <button type="submit">Unlock</button>
  </form>
  {error}
</div>
</body>
</html>"""


@app.get("/login", response_class=HTMLResponse)
async def login_page():
    if not _passwords:
        return RedirectResponse("/", status_code=302)
    return HTMLResponse(LOGIN_PAGE_HTML.replace("{error}", ""))


@app.post("/login")
async def login_submit(password: str = Form(...)):
    if not _passwords:
        return RedirectResponse("/", status_code=302)

    if password in _passwords:
        session_id = _make_session_id()
        _valid_sessions.add(session_id)
        response = RedirectResponse("/", status_code=302)
        response.set_cookie(
            "sp_session", session_id,
            httponly=True, secure=True, samesite="lax",
            max_age=60 * 60 * 24 * 30,  # 30 days
        )
        return response

    html = LOGIN_PAGE_HTML.replace("{error}", '<p class="error">Wrong password. Try again.</p>')
    return HTMLResponse(html, status_code=401)


@app.get("/logout")
async def logout():
    response = RedirectResponse("/login", status_code=302)
    response.delete_cookie("sp_session")
    return response


# ──────────────────────────────────────────────
# Dashboard
# ──────────────────────────────────────────────

@app.get("/", response_class=HTMLResponse)
async def dashboard(request: Request):
    return templates.TemplateResponse(request=request, name="index.html")


# ──────────────────────────────────────────────
# Jobs API
# ──────────────────────────────────────────────

@app.get("/api/jobs")
async def api_get_jobs(
    hours: int = Query(24, ge=1, le=720),
    posted_hours: int = Query(0, ge=0, le=720),
    min_relevance: int = Query(0, ge=0, le=100),
    min_trust: int = Query(0, ge=0, le=100),
    source: str = "",
    status: str = "",
    work_type: str = "",
    sort_by: str = "first_seen_at",  # newest FOUND first; posted time breaks ties
    sort_dir: str = "DESC",
    limit: int = Query(200, ge=1, le=500),
    offset: int = Query(0, ge=0),
    search: str = "",
    direct_only: str = "",
    location: str = "",
    skill: str = "",
    profile: str = "",
):
    try:
        # Remote-only board: an unset work_type means remote, not "all".
        # "all" is the explicit escape hatch, so the dropdown's All Types option
        # is still a live control rather than a button that silently does
        # nothing — an empty string could not mean both "no preference" and
        # "deliberately everything".
        from config import settings as _rs
        if work_type == "all":
            work_type = ""
        elif _rs.remote_only and not work_type:
            work_type = "remote"

        # Parse profile — supports comma-separated IDs for multi-select
        profile_ids = []
        for chunk in profile.split(","):
            chunk = chunk.strip()
            if chunk.isdigit() and int(chunk) > 0:
                profile_ids.append(int(chunk))

        # When searching, expand time window to search ALL jobs (not just last 24h)
        effective_hours = 720 if search.strip() else hours
        # Opt-IN filter. Job boards (LinkedIn, Indeed, Glassdoor) are wanted as
        # sources — what is not wanted is being forced to apply INSIDE them. So
        # they stay visible by default and carry a "Direct Apply" badge when the
        # link lands on the employer's own posting; the toggle narrows to those.
        is_direct = direct_only in ("1", "true", "yes")
        jobs = await get_jobs(
            hours=effective_hours, posted_hours=posted_hours,
            min_relevance=min_relevance, min_trust=min_trust,
            source=source, status=status, work_type=work_type,
            sort_by=sort_by, sort_dir=sort_dir,
            limit=limit, offset=offset, search=search,
            direct_only=is_direct, location=location,
            skill=skill, profile_ids=profile_ids,
        )
        stats = await get_job_count(hours)
        return {"jobs": jobs, "stats": stats}
    except Exception as e:
        tb = traceback.format_exc()
        logger.error(f"API /api/jobs error: {tb}")
        return JSONResponse({"error": str(e), "traceback": tb}, status_code=500)


@app.patch("/api/jobs/{job_id}/status")
async def api_update_status(job_id: int, status: str = "seen"):
    if status not in ("new", "viewed", "applied", "hidden", "saved"):
        return JSONResponse({"error": "Invalid status"}, 400)
    await update_job_status(job_id, status)
    return {"ok": True}


# ──────────────────────────────────────────────
# Search Profiles API
# ──────────────────────────────────────────────

@app.get("/api/profiles")
async def api_get_profiles():
    return await get_profiles()


@app.post("/api/profiles")
async def api_create_profile(request: Request):
    data = await request.json()
    if not data.get("title"):
        return JSONResponse({"error": "Title is required"}, 400)

    # Auto-expand titles with AI
    expanded = await expand_title_ai(data["title"])
    data["expanded_titles"] = expanded

    # v1.9.6: also generate the skill signature so description-rescue
    # works on day one. One AI call per profile, cached forever.
    try:
        from ai_engine import generate_skill_signature_ai
        sig = await generate_skill_signature_ai(data["title"], data.get("keywords"))
        if sig:
            data["skill_signature"] = sig
    except Exception as e:
        logger.error(f"[Profile] Signature generation failed: {e}")

    profile_id = await create_profile(data)
    return {"id": profile_id, "expanded_titles": expanded, "skill_signature": data.get("skill_signature", {})}


@app.put("/api/profiles/{profile_id}")
async def api_update_profile(profile_id: int, request: Request):
    data = await request.json()
    # Only auto-expand if title changed AND no manual expanded_titles provided
    if data.get("title") and "expanded_titles" not in data:
        expanded = await expand_title_ai(data["title"])
        data["expanded_titles"] = expanded
    await update_profile(profile_id, data)
    return {"ok": True}


@app.delete("/api/profiles/{profile_id}")
async def api_delete_profile(profile_id: int):
    await delete_profile(profile_id)
    return {"ok": True}


# ──────────────────────────────────────────────
# Skills API
# ──────────────────────────────────────────────

@app.get("/api/skills")
async def api_top_skills():
    """Return the top skills across all jobs, sorted by frequency."""
    from database import get_db
    db = await get_db()
    try:
        cursor = await db.execute(
            "SELECT skills FROM jobs WHERE skills IS NOT NULL AND skills != ''"
        )
        rows = await cursor.fetchall()
        counts: dict[str, int] = {}
        for row in rows:
            for skill in row[0].split(","):
                s = skill.strip()
                if s and s != "_none":
                    counts[s] = counts.get(s, 0) + 1
        # Sort by frequency descending
        top = sorted(counts.items(), key=lambda x: -x[1])
        return [{"skill": s, "count": c} for s, c in top[:50]]
    finally:
        await db.close()


# ──────────────────────────────────────────────
# Source Settings (Enable/Disable sources)
# ──────────────────────────────────────────────

@app.get("/api/sources")
async def api_get_sources():
    """Return all source settings with their enabled/disabled status."""
    sources = await get_source_settings()
    return sources


@app.put("/api/sources/{source_key}")
async def api_update_source(source_key: str, request: Request):
    """Enable or disable a single source."""
    data = await request.json()
    enabled = data.get("enabled", True)
    await update_source_setting(source_key, enabled)
    return {"ok": True, "source_key": source_key, "enabled": enabled}


@app.put("/api/sources")
async def api_bulk_update_sources(request: Request):
    """Bulk update source settings. Body: {sources: {source_key: bool, ...}}"""
    data = await request.json()
    settings_map = data.get("sources", {})
    if settings_map:
        await bulk_update_source_settings(settings_map)
    return {"ok": True, "updated": len(settings_map)}


# ──────────────────────────────────────────────
# Debug / Source Stats
# ──────────────────────────────────────────────

@app.get("/api/debug/sources")
async def api_debug_sources():
    """Show job counts per source — helps diagnose which scrapers are working."""
    from database import get_db
    db = await get_db()
    try:
        cursor = await db.execute(
            "SELECT source, COUNT(*) as cnt, "
            "MIN(first_seen_at) as first_seen, MAX(first_seen_at) as last_seen "
            "FROM jobs GROUP BY source ORDER BY cnt DESC"
        )
        rows = await cursor.fetchall()
        sources = [
            {"source": r[0], "count": r[1], "first_seen": r[2], "last_seen": r[3]}
            for r in rows
        ]
        # Also check last 24h
        cursor2 = await db.execute(
            "SELECT source, COUNT(*) as cnt FROM jobs "
            "WHERE datetime(first_seen_at) > datetime('now', '-24 hours') "
            "GROUP BY source ORDER BY cnt DESC"
        )
        rows2 = await cursor2.fetchall()
        recent = [{"source": r[0], "count": r[1]} for r in rows2]
        # Work type distribution
        cursor3 = await db.execute(
            "SELECT work_type, COUNT(*) as cnt FROM jobs GROUP BY work_type ORDER BY cnt DESC"
        )
        rows3 = await cursor3.fetchall()
        work_types = [{"work_type": r[0], "count": r[1]} for r in rows3]

        return {"all_time": sources, "last_24h": recent, "work_type_dist": work_types}
    finally:
        await db.close()


@app.get("/api/debug/scrape-log")
async def api_debug_scrape_log(filter: str = "", level: str = ""):
    """Show recent scraper log entries — helps diagnose what each source is doing.
    ?filter=USAJobs,Jooble — show only entries containing these strings
    ?level=WARNING,ERROR — show only these log levels
    """
    entries = list(_scrape_log)
    if filter:
        keywords = [k.strip().lower() for k in filter.split(",") if k.strip()]
        entries = [e for e in entries if any(kw in e["msg"].lower() for kw in keywords)]
    if level:
        levels = [l.strip().upper() for l in level.split(",") if l.strip()]
        entries = [e for e in entries if e["level"] in levels]
    return {"log": entries, "count": len(entries), "total_in_buffer": len(_scrape_log)}


@app.get("/api/debug/outbound-ip")
async def api_debug_outbound_ip():
    """Show the outbound IP address of this Railway instance.
    Use this to whitelist in services like CareerJet that require IP declaration.
    """
    import httpx
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.get("https://api.ipify.org?format=json")
            ip_data = resp.json()
            return {"outbound_ip": ip_data.get("ip", "unknown"), "note": "Railway Hobby plan IPs can change on redeploy. Check after each deploy."}
    except Exception as e:
        return {"error": str(e), "note": "Could not determine outbound IP"}


# ──────────────────────────────────────────────
# Export
# ──────────────────────────────────────────────

@app.get("/api/export/csv")
async def api_export_csv(
    hours: int = Query(24, ge=1, le=720),
    search: str = "",
    status: str = "",
    work_type: str = "",
    source: str = "",
    location: str = "",
    direct_only: str = "",
    skill: str = "",
):
    """Export current filtered jobs as CSV."""
    effective_hours = 720 if search.strip() else hours
    is_direct = direct_only in ("1", "true", "yes")
    jobs = await get_jobs(
        hours=effective_hours, search=search, status=status,
        work_type=work_type, source=source, location=location,
        direct_only=is_direct, skill=skill, limit=500,
    )

    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(["Title", "Company", "Location", "Work Type", "Source",
                      "Posted", "Salary Min", "Salary Max", "Direct Apply",
                      "Skills", "Status", "Apply URL"])
    for j in jobs:
        writer.writerow([
            j.get("title", ""), j.get("company_name", ""),
            j.get("location", ""), j.get("work_type", ""),
            j.get("source", ""), j.get("posted_at", ""),
            j.get("salary_min", 0), j.get("salary_max", 0),
            "Yes" if j.get("is_direct_apply") else "No",
            j.get("skills", ""),
            j.get("status", ""),
            j.get("direct_apply_url") or j.get("source_url", ""),
        ])

    output.seek(0)
    return StreamingResponse(
        iter([output.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=scoutpilot-jobs.csv"},
    )


# ──────────────────────────────────────────────
# Manual Controls
# ──────────────────────────────────────────────

_background_tasks = set()  # prevent GC of background tasks

@app.post("/api/prep-for-job")
async def api_prep_for_job(request: Request):
    """Xhire Suite — turn a ScoutPilot listing into a pre-filled Xhire
    interview-prep session. Server-side so the Xhire JWT stays httponly.

    Isolation-safe: this only touches Xhire over the network. Any failure
    (no token, Xhire down, error) returns a friendly JSON error and never
    affects ScoutPilot's own operation.
    """
    from database import get_job_by_id

    xhire_tok = request.cookies.get("xhire_token", "")
    if not xhire_tok or not _validate_xhire_jwt(xhire_tok):
        return JSONResponse(
            {"error": "not_linked",
             "message": "Open Job Scout from your Xhire launcher to prep interviews."},
            status_code=403,
        )

    try:
        body = await request.json()
    except Exception:
        body = {}
    job_id = body.get("job_id")
    if not job_id:
        return JSONResponse({"error": "missing_job_id"}, status_code=400)

    job = await get_job_by_id(int(job_id))
    if not job:
        return JSONResponse({"error": "job_not_found"}, status_code=404)

    payload = {
        "company": job.get("company_name", "") or "",
        "role": job.get("title", "") or "",
        "jd": job.get("description", "") or "",
        "resume": "",
    }

    try:
        import httpx
        async with httpx.AsyncClient(timeout=20) as client:
            r = await client.post(
                f"{settings.xhire_base_url.rstrip('/')}/api/sessions",
                json=payload,
                headers={"Authorization": f"Bearer {xhire_tok}"},
            )
        if r.status_code >= 400:
            # Surface Xhire's own message (e.g. plan limit) without crashing.
            try:
                msg = r.json().get("error", "Could not create prep session.")
            except Exception:
                msg = "Could not create prep session."
            return JSONResponse({"error": "xhire_error", "message": msg}, status_code=502)
        data = r.json()
        session_id = data.get("id")
        return {
            "ok": True,
            "session_id": session_id,
            "session_url": f"{settings.xhire_base_url.rstrip('/')}/launcher",
        }
    except Exception as e:
        logger.error(f"[Prep] Xhire session creation failed: {e}")
        return JSONResponse(
            {"error": "xhire_unreachable",
             "message": "Xhire is unreachable right now — try again shortly."},
            status_code=502,
        )


@app.post("/api/scrape")
async def api_trigger_scrape():
    """Manually trigger a scrape cycle."""
    if _scrape_running:
        return {"status": "already_running", "message": "A scrape cycle is already in progress"}
    task = asyncio.create_task(scheduled_scrape(cycle_number=1))  # Manual = full sweep (cycle 1 hits all sources)
    _background_tasks.add(task)
    task.add_done_callback(_background_tasks.discard)
    return {"status": "started", "message": "Scrape cycle triggered"}


@app.post("/api/reprocess")
async def api_reprocess_jobs():
    """Re-scan existing jobs to fix direct_apply detection and posted_at normalization."""
    asyncio.create_task(_reprocess_existing_jobs())
    return {"status": "started", "message": "Reprocessing jobs in background"}


# Seniority / generic prefixes that a GOOD AI expansion never produces. Their
# presence means the profile's expanded_titles came from the heuristic fallback
# (generated during an AI outage) — junk search terms like "Head of Data Analyst"
# that return nothing and crowd out real variants (BI Analyst, Reporting Analyst).
_POLLUTION_PREFIXES = (
    "senior ", "sr ", "sr. ", "junior ", "jr ", "jr. ", "lead ", "staff ",
    "principal ", "head of ", "director ", "vp ", "chief ",
)


def _titles_polluted(expanded: list) -> bool:
    """True if a profile's expanded_titles look like heuristic junk and should
    be regenerated: too few, or containing seniority-prefixed variants."""
    clean = [t for t in (expanded or []) if isinstance(t, str) and t.strip()]
    if len(clean) < 4:
        return True
    for t in clean:
        tl = t.strip().lower()
        if any(tl.startswith(p) for p in _POLLUTION_PREFIXES):
            return True
    return False


async def _re_expand_profiles():
    """Self-healing title expansion. Runs on startup but only re-expands profiles
    whose expanded_titles look polluted (heuristic seniority junk) — so it fixes
    bad search terms without spending an AI call on already-clean profiles."""
    try:
        await asyncio.sleep(5)  # Let the app fully start first
        profiles = await get_profiles()
        for profile in profiles:
            title = profile["title"]
            if not _titles_polluted(profile.get("expanded_titles", [])):
                logger.info(f"[Startup] '{title}' titles already clean — skipping re-expansion")
                continue
            logger.info(f"[Startup] '{title}' titles polluted — re-expanding...")
            try:
                expanded = await expand_title_ai(title)
                if expanded and len(expanded) > 3:
                    await update_profile(profile["id"], {"expanded_titles": expanded})
                    logger.info(f"[Startup] '{title}' expanded to {len(expanded)} clean role names: {expanded}")
                else:
                    logger.info(f"[Startup] '{title}' expansion returned too few results, keeping existing")
            except Exception as e:
                logger.error(f"[Startup] Failed to expand '{title}': {e}")
        logger.info("[Startup] Profile re-expansion complete")
    except Exception as e:
        logger.error(f"[Startup] Profile re-expansion failed: {e}")


async def _reprocess_existing_jobs():
    """Fix direct_apply and posted_at for all existing jobs.

    24 Sep: this used to clear is_direct_apply on EVERY row, then walk all
    ~21k rows re-setting ~15k of them one UPDATE at a time inside one open
    transaction, outside the write lock — on every boot. It changed nothing
    net ("Fixed 15473 direct-apply flags" each restart) but held SQLite's write
    lock for minutes, so GovJobs/Scoring/work-type writes died with "database
    is locked" after every deploy. Now: read, compute the target values, and
    write ONLY rows that differ, in one short batch under the write lock."""
    from scraper import _is_direct_url, _normalize_posted_at
    from database import get_db, _write_lock

    db = await get_db()
    try:
        cursor = await db.execute(
            "SELECT id, source_url, direct_apply_url, posted_at, is_direct_apply FROM jobs")
        rows = [dict(r) for r in await cursor.fetchall()]
    finally:
        await db.close()

    updates = []
    fixed_direct = fixed_posted = 0
    for row in rows:
        # A stored employer link (JobSpy's job_url_direct for Indeed rows) is
        # kept when it is itself direct — the old reset wiped it on every boot,
        # which also starved the ATS harvest that reads these links.
        cur_url = row["direct_apply_url"] or ""
        u = row["source_url"] or ""
        if cur_url and _is_direct_url(cur_url):
            want_direct, want_url = 1, cur_url
        elif u and _is_direct_url(u):
            want_direct, want_url = 1, u
        else:
            want_direct, want_url = 0, ""
        posted = row["posted_at"] or ""
        want_posted = (_normalize_posted_at(posted) or posted) if posted else posted
        if (int(row["is_direct_apply"] or 0) != want_direct
                or (row["direct_apply_url"] or "") != want_url
                or want_posted != posted):
            if int(row["is_direct_apply"] or 0) != want_direct:
                fixed_direct += 1
            if want_posted != posted:
                fixed_posted += 1
            updates.append((want_direct, want_url, want_posted, row["id"]))

    if updates:
        try:
            async with _write_lock():
                db = await get_db()
                try:
                    await db.executemany(
                        "UPDATE jobs SET is_direct_apply = ?, direct_apply_url = ?, posted_at = ? WHERE id = ?",
                        updates)
                    await db.commit()
                finally:
                    await db.close()
        except Exception as e:
            logger.error(f"[Reprocess] Error: {e}")
            return
    logger.info(f"[Reprocess] {len(updates)} rows changed ({fixed_direct} direct-apply, "
                f"{fixed_posted} posted_at) out of {len(rows)} jobs")


# ──────────────────────────────────────────────
# Data Retention API
# ──────────────────────────────────────────────

@app.get("/api/debug/pipeline")
async def api_debug_pipeline():
    """Where jobs actually end up: status split, hidden counts per source, score
    distribution, and the ATS roster size per platform. Open, aggregate counts
    only — this answers 'the DB has jobs but the page looks empty'."""
    try:
        from config import settings as _s
        from database import get_db, ATS_SOURCES
        from ats_scraper import load_companies_merged
        out: dict = {"hide_below": _s.relevance_hide_below}
        db = await get_db()
        try:
            async def rows(sql, args=()):
                cur = await db.execute(sql, args)
                return [dict(r) for r in await cur.fetchall()]

            out["by_status"] = await rows(
                "SELECT status, COUNT(*) AS n FROM jobs GROUP BY status ORDER BY n DESC")
            out["by_source_status"] = await rows(
                "SELECT source, "
                "  SUM(CASE WHEN status='hidden' THEN 1 ELSE 0 END) AS hidden, "
                "  SUM(CASE WHEN status!='hidden' THEN 1 ELSE 0 END) AS visible, "
                "  COUNT(*) AS total "
                "FROM jobs GROUP BY source ORDER BY total DESC")
            out["score_buckets"] = await rows(
                "SELECT CASE "
                "  WHEN relevance_score IS NULL THEN 'unscored' "
                "  WHEN relevance_score < 25 THEN '00-24' "
                "  WHEN relevance_score < 40 THEN '25-39' "
                "  WHEN relevance_score < 60 THEN '40-59' "
                "  WHEN relevance_score < 80 THEN '60-79' "
                "  ELSE '80-100' END AS bucket, COUNT(*) AS n "
                "FROM jobs GROUP BY bucket ORDER BY bucket")
            out["visible_last_24h"] = await rows(
                "SELECT COUNT(*) AS n FROM jobs "
                "WHERE status != 'hidden' AND datetime(first_seen_at) > datetime('now','-1 day')")
            # What the PAGE actually shows: the first 50 rows in default sort.
            # "Only Workday shows up" is a sort-order question, not a fetching
            # one, so measure the head of the feed rather than raw totals.
            out["feed_top50_by_source"] = await rows(
                "SELECT source, COUNT(*) AS n FROM ("
                "  SELECT source FROM jobs WHERE status != 'hidden' "
                "  ORDER BY CASE "
                "    WHEN posted_at != '' AND posted_at IS NOT NULL AND posted_at NOT LIKE '%T00:00:00%' "
                "      THEN datetime(posted_at) "
                "    WHEN posted_at != '' AND posted_at IS NOT NULL "
                "      THEN MIN(datetime(first_seen_at), datetime(posted_at, '+1 day')) "
                "    ELSE datetime(first_seen_at) END DESC, datetime(first_seen_at) DESC "
                "  LIMIT 50) GROUP BY source ORDER BY n DESC")
            # Posted-time quality per source decides who wins that ordering.
            out["posted_quality"] = await rows(
                "SELECT source, "
                "  SUM(CASE WHEN posted_at != '' AND posted_at IS NOT NULL "
                "       AND posted_at NOT LIKE '%T00:00:00%' THEN 1 ELSE 0 END) AS precise_time, "
                "  SUM(CASE WHEN posted_at LIKE '%T00:00:00%' THEN 1 ELSE 0 END) AS date_only, "
                "  SUM(CASE WHEN posted_at IS NULL OR posted_at='' THEN 1 ELSE 0 END) AS no_posted "
                "FROM jobs WHERE status != 'hidden' GROUP BY source ORDER BY source")
            # The question that matters: how many jobs actually survive the
            # filters the user browses with (work type + relevance), per
            # profile. Totals hide this — a big board can still show an empty
            # page if the relevance gate is eating everything.
            out["remote_by_relevance"] = await rows(
                "SELECT CASE WHEN relevance_score >= 70 THEN 'rel_70+' "
                "            WHEN relevance_score >= 50 THEN 'rel_50-69' "
                "            WHEN relevance_score >= 25 THEN 'rel_25-49' "
                "            ELSE 'rel_under25' END AS band, "
                "       work_type, COUNT(*) AS n "
                "FROM jobs WHERE status != 'hidden' "
                "GROUP BY band, work_type ORDER BY band, n DESC")
            out["visible_by_profile"] = await rows(
                "SELECT COALESCE(p.title,'(unassigned)') AS profile, j.work_type, "
                "       SUM(CASE WHEN j.relevance_score >= 50 THEN 1 ELSE 0 END) AS rel50plus, "
                "       COUNT(*) AS visible "
                "FROM jobs j LEFT JOIN search_profiles p ON p.id = j.search_profile_id "
                "WHERE j.status != 'hidden' "
                "GROUP BY profile, j.work_type ORDER BY visible DESC LIMIT 24")
            # Data-integrity checks: work_type must agree with is_remote, and
            # nothing non-US should have reached the table.
            out["work_type_mismatch"] = await rows(
                "SELECT work_type, is_remote, COUNT(*) AS n FROM jobs "
                "WHERE (work_type='remote') != (is_remote=1) "
                "GROUP BY work_type, is_remote ORDER BY n DESC")
            # Is the Scoring worker keeping up? An unscored row keeps the
            # schema default of 50 for both scores, which lands right on the
            # user's "relevance 50+" filter and looks like a real judgement.
            out["scoring_backlog"] = await rows(
                "SELECT SUM(CASE WHEN scored_at IS NULL OR scored_at='' THEN 1 ELSE 0 END) AS unscored, "
                "       SUM(CASE WHEN relevance_score = 50 AND trust_score = 50 THEN 1 ELSE 0 END) AS both_default, "
                "       COUNT(*) AS total FROM jobs")
            out["unscored_visible"] = await rows(
                "SELECT COUNT(*) AS n FROM jobs "
                "WHERE status != 'hidden' AND (scored_at IS NULL OR scored_at='')")
            # P2: is trust actually discriminating, or stuck at the default 50?
            out["trust_distribution"] = await rows(
                "SELECT CASE WHEN trust_score >= 80 THEN '80-100' "
                "            WHEN trust_score >= 60 THEN '60-79' "
                "            WHEN trust_score = 50 THEN 'exactly-50' "
                "            WHEN trust_score >= 40 THEN '40-49' "
                "            ELSE 'under40' END AS band, COUNT(*) AS n "
                "FROM jobs WHERE status != 'hidden' GROUP BY band ORDER BY n DESC")
            # P5: are the profiles' expanded titles wide enough?
            out["profiles"] = await rows(
                "SELECT id, title, "
                "  LENGTH(expanded_titles) AS expanded_len, "
                "  expanded_titles, keywords "
                "FROM search_profiles WHERE is_active = 1")
            # How many rows the Enrich worker can actually act on. A worker that
            # logs nothing is either idle by design or silently broken, and on
            # this codebase that has twice been the latter.
            out["enrich_queue"] = await rows(
                "SELECT source, "
                "  SUM(CASE WHEN relevance_score BETWEEN 25 AND 79 THEN 1 ELSE 0 END) AS in_band, "
                "  COUNT(*) AS no_desc_visible "
                "FROM jobs WHERE (description IS NULL OR description='') "
                "  AND status NOT IN ('hidden') GROUP BY source ORDER BY no_desc_visible DESC")
            # Look at the ACTUAL rows the user sees, ordered exactly as the feed
            # orders them. Aggregates cannot show a mangled title or a remote
            # label that contradicts its own location.
            out["sample_feed"] = await rows(
                "SELECT j.title, j.company_name, j.location, j.work_type, "
                "       j.is_remote, j.relevance_score, j.source, "
                "       COALESCE(p.title,'(none)') AS profile "
                "FROM jobs j LEFT JOIN search_profiles p ON p.id = j.search_profile_id "
                "WHERE j.status != 'hidden' "
                "ORDER BY datetime(j.first_seen_at) DESC LIMIT 40")
            # The head of the board AS THE OWNER SEES IT: remote only, active
            # profiles, ordered like the feed. sample_feed above ignores the
            # remote-only filter, so it cannot show what he is looking at.
            out["remote_feed"] = await rows(
                "SELECT j.title, j.company_name, j.location, j.relevance_score, "
                "       j.source, j.first_seen_at, COALESCE(p.title,'(none)') AS profile "
                "FROM jobs j LEFT JOIN search_profiles p ON p.id = j.search_profile_id "
                "WHERE j.status != 'hidden' AND j.work_type = 'remote' "
                "  AND j.scored_at IS NOT NULL AND j.scored_at != '' "
                "  AND (j.search_profile_id IS NULL OR p.is_active = 1) "
                "ORDER BY datetime(j.first_seen_at) DESC, datetime(j.posted_at) DESC LIMIT 80")
            # Titles still carrying raw HTML entities (&amp; &#39; &quot; ...).
            out["entity_titles"] = await rows(
                "SELECT COUNT(*) AS n FROM jobs "
                "WHERE title LIKE '%&amp;%' OR title LIKE '%&#%' OR title LIKE '%&quot;%' "
                "   OR title LIKE '%&lt;%' OR title LIKE '%&gt;%' OR title LIKE '%&nbsp;%'")
            out["entity_examples"] = await rows(
                "SELECT title, source FROM jobs "
                "WHERE title LIKE '%&amp;%' OR title LIKE '%&#%' LIMIT 8")
            # work_type=remote on a row whose location names a concrete city.
            out["suspect_remote"] = await rows(
                "SELECT COUNT(*) AS n FROM jobs "
                "WHERE status != 'hidden' AND work_type='remote' "
                "  AND location NOT LIKE '%remote%' AND location NOT LIKE '%anywhere%' "
                "  AND location != '' AND location LIKE '%,%'")
            out["suspect_remote_examples"] = await rows(
                "SELECT title, location, source FROM jobs "
                "WHERE status != 'hidden' AND work_type='remote' "
                "  AND location NOT LIKE '%remote%' AND location NOT LIKE '%anywhere%' "
                "  AND location != '' AND location LIKE '%,%' LIMIT 10")
            # Real intake rate. "Not enough jobs" is either a low arrival rate
            # or a filter eating them, and only an hourly breakdown separates
            # the two.
            out["intake_per_hour"] = await rows(
                "SELECT strftime('%Y-%m-%d %H:00', first_seen_at) AS hour, "
                "       COUNT(*) AS inserted, "
                "       SUM(CASE WHEN status != 'hidden' THEN 1 ELSE 0 END) AS visible "
                "FROM jobs WHERE datetime(first_seen_at) > datetime('now','-8 hours') "
                "GROUP BY hour ORDER BY hour DESC")
            out["intake_by_source_1h"] = await rows(
                "SELECT source, COUNT(*) AS n, "
                "       SUM(CASE WHEN status != 'hidden' THEN 1 ELSE 0 END) AS visible "
                "FROM jobs WHERE datetime(first_seen_at) > datetime('now','-1 hours') "
                "GROUP BY source ORDER BY n DESC")
            # Exactly what the owner's filter yields: remote + relevance>=50,
            # per profile, over the windows the UI offers.
            out["user_filter_yield"] = await rows(
                "SELECT COALESCE(p.title,'(none)') AS profile, "
                "  SUM(CASE WHEN datetime(j.first_seen_at) > datetime('now','-1 hours') THEN 1 ELSE 0 END) AS last_1h, "
                "  SUM(CASE WHEN datetime(j.first_seen_at) > datetime('now','-24 hours') THEN 1 ELSE 0 END) AS last_24h, "
                "  SUM(CASE WHEN datetime(j.first_seen_at) > datetime('now','-72 hours') THEN 1 ELSE 0 END) AS last_3d "
                "FROM jobs j LEFT JOIN search_profiles p ON p.id = j.search_profile_id "
                "WHERE j.status != 'hidden' AND j.work_type='remote' "
                "  AND j.relevance_score >= 50 "
                "GROUP BY profile ORDER BY last_3d DESC")
            # Hidden rows whose TITLE looks like the owner's field. "Less jobs"
            # is either nothing arriving or the scorer killing real ones; this
            # shows which, title by title.
            _rel = ("(lower(j.title) LIKE '%analyst%' OR lower(j.title) LIKE '%analytics%' "
                    " OR lower(j.title) LIKE '%business intelligence%' OR lower(j.title) LIKE '%bi %' "
                    " OR lower(j.title) LIKE '%reporting%' OR lower(j.title) LIKE '%insight%' "
                    " OR lower(j.title) LIKE '%power bi%' OR lower(j.title) LIKE '%tableau%')")
            out["hidden_relevant_by_source"] = await rows(
                "SELECT j.source, COUNT(*) AS n, "
                "  SUM(CASE WHEN j.work_type='remote' THEN 1 ELSE 0 END) AS remote "
                f"FROM jobs j WHERE j.status='hidden' AND {_rel} "
                "GROUP BY j.source ORDER BY n DESC")
            out["hidden_relevant_titles"] = await rows(
                "SELECT j.title, j.relevance_score, j.source, j.work_type, j.location, "
                "  COALESCE(p.title,'(none)') AS profile, "
                "  CASE WHEN j.description IS NULL OR j.description='' THEN 0 ELSE 1 END AS has_desc "
                "FROM jobs j LEFT JOIN search_profiles p ON p.id = j.search_profile_id "
                f"WHERE j.status='hidden' AND {_rel} "
                "ORDER BY datetime(j.first_seen_at) DESC LIMIT 400")
            out["posted_at_samples"] = await rows(
                "SELECT source, posted_at, first_seen_at, datetime(posted_at) AS p_parsed, "
                "  datetime(first_seen_at) AS f_parsed FROM jobs "
                "WHERE status != 'hidden' AND work_type='remote' "
                "  AND source IN ('indeed','workday','ashby','greenhouse','adzuna') "
                "GROUP BY source, substr(posted_at, 11) LIMIT 40")
            # Which employer career hosts do aggregator jobs link to? Picks the
            # next ATS to build by evidence (24 Sep).
            _hosts = await rows(
                "SELECT COALESCE(NULLIF(direct_apply_url,''), source_url) AS u FROM jobs "
                "WHERE source IN ('indeed','adzuna','jooble','careerjet','usajobs','findwork') "
                "  AND datetime(first_seen_at) > datetime('now','-7 days')")
            import collections as _c, re as _re
            _hc = _c.Counter()
            for _r in _hosts:
                _m = _re.match(r"https?://([^/]+)", _r.get("u") or "")
                if _m:
                    _h = _m.group(1).lower()
                    _parts = _h.split(".")
                    _hc[".".join(_parts[-2:]) if len(_parts) >= 2 else _h] += 1
            out["aggregator_link_hosts"] = _hc.most_common(40)
            _want = ("governmentjobs.com", "paylocity.com", "applytojob.com", "avature.net",
                     "taleo.net", "dayforcehcm.com", "paycomonline.net")
            _samp: dict = {}
            for _r in _hosts:
                _u = _r.get("u") or ""
                for _w in _want:
                    if _w in _u and len(_samp.setdefault(_w, [])) < 4:
                        _samp[_w].append(_u)
            out["aggregator_link_samples"] = _samp
            out["visible_remote_by_source"] = await rows(
                "SELECT source, COUNT(*) AS n FROM jobs "
                "WHERE status != 'hidden' AND work_type='remote' "
                "GROUP BY source ORDER BY n DESC")
            out["no_description"] = await rows(
                "SELECT source, COUNT(*) AS n FROM jobs "
                "WHERE (description IS NULL OR description='') GROUP BY source ORDER BY n DESC")
        finally:
            await db.close()

        companies = await load_companies_merged()
        per: dict = {}
        for c in companies:
            per[c.get("ats", "?")] = per.get(c.get("ats", "?"), 0) + 1
        out["ats_companies"] = dict(sorted(per.items(), key=lambda kv: -kv[1]))
        out["ats_companies_total"] = len(companies)
        out["ats_platforms_implemented"] = sorted(
            s["source_key"] for s in ATS_SOURCES)
        return out
    except Exception as e:
        logger.exception("[Debug] pipeline failed")
        return JSONResponse({"error": str(e)}, status_code=500)


@app.get("/api/debug/freshness")
async def api_debug_freshness(hours: int = Query(48, ge=1, le=168),
                              min_relevance: int = Query(50, ge=0, le=100)):
    """Minutes from the employer posting a job to ScoutPilot first seeing it, per
    source. Read-only.
      posted: jobs POSTED in the last `hours` (v2.58.1, agreed with Codex): of
              fresh jobs we discovered, how fast did we catch them.
      found:  jobs FOUND in the last `hours`, with found_late = posted more than
              48h before we found it (roster growth; the board hides those).
    Only minute-precise posted times are measured; the rest are counted by
    reason. Postings we never saw cannot be counted. since_deploy views start at
    this process's start (posted time for `posted`, found time for `found`)."""
    key = (hours, min_relevance)
    hit = _FRESHNESS_CACHE.get(key)
    if hit and time.monotonic() - hit[0] < 60:
        return hit[1]
    from database import get_db
    base = ("SELECT source, posted_at, first_seen_at, work_type FROM jobs WHERE {cond} "
            "AND relevance_score >= ? AND scored_at IS NOT NULL AND scored_at != ''")
    db = await get_db()
    try:
        cur = await db.execute(base.format(
            cond="julianday(posted_at) BETWEEN julianday('now', ?) AND julianday('now')"),
            (f"-{hours} hours", min_relevance))
        posted_rows = [tuple(r) for r in await cur.fetchall()]
        cur = await db.execute(base.format(
            cond="julianday(first_seen_at) >= julianday('now', ?)"),
            (f"-{hours} hours", min_relevance))
        found_rows = [tuple(r) for r in await cur.fetchall()]
    finally:
        await db.close()
    boot = freshness.BOOT_AT
    out = {"window_hours": hours, "min_relevance": min_relevance,
           "deployed_at": boot.isoformat(),
           "note": "among jobs ScoutPilot discovered; postings it never saw are not counted",
           "posted": freshness.compute(posted_rows),
           "posted_since_deploy": freshness.compute(posted_rows, since=boot, since_field="posted"),
           "found": freshness.compute(found_rows, late_after_min=48 * 60),
           "found_since_deploy": freshness.compute(found_rows, since=boot, late_after_min=48 * 60)}
    _FRESHNESS_CACHE[key] = (time.monotonic(), out)
    return out


# Open route: cache 60s so repeated public hits cannot keep the DB scanning.
_FRESHNESS_CACHE: dict = {}


@app.get("/api/debug/storage")
async def api_debug_storage():
    """Disk/SQLite space accounting. Open (like the other /api/debug routes) so
    volume pressure can be diagnosed without a login — it exposes sizes and row
    counts only, never job or user data."""
    try:
        from database import storage_stats
        return await storage_stats()
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=500)


@app.get("/api/debug/storage-reclaim")
async def api_debug_storage_reclaim():
    """Report what an emergency reclaim WOULD do (dry run, no writes)."""
    try:
        from database import emergency_reclaim
        return await emergency_reclaim(dry_run=True)
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=500)


@app.post("/api/admin/emergency-reclaim")
async def api_emergency_reclaim():
    """Force the staged volume recovery immediately."""
    try:
        from database import emergency_reclaim
        return await emergency_reclaim()
    except Exception as e:
        logger.exception("[Admin] emergency-reclaim failed")
        return JSONResponse({"error": str(e)}, status_code=500)


@app.post("/api/admin/reclaim-space")
async def api_reclaim_space(force: str = ""):
    """Return dead SQLite pages to the filesystem (WAL truncate, then VACUUM
    when there is enough headroom)."""
    try:
        from database import reclaim_space
        return await reclaim_space(force_vacuum=force in ("1", "true", "yes"))
    except Exception as e:
        logger.exception("[Admin] reclaim-space failed")
        return JSONResponse({"error": str(e)}, status_code=500)


@app.get("/api/retention")
async def api_retention_stats():
    """Get data retention stats (active vs archived jobs, age range)."""
    try:
        stats = await get_retention_stats()
        return stats
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=500)


@app.post("/api/cleanup")
async def api_trigger_cleanup():
    """Manually trigger cleanup (archive stale + purge ancient)."""
    try:
        result = await cleanup_old_jobs()
        return {"status": "ok", **result}
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=500)


@app.post("/api/admin/re-expand-titles")
async def api_re_expand_titles():
    """Admin: re-expand all profile titles using the current (tighter) AI prompt."""
    profiles = await get_profiles()
    results = []
    for p in profiles:
        try:
            expanded = await expand_title_ai(p["title"])
            await update_profile(p["id"], {"expanded_titles": expanded})
            results.append({"id": p["id"], "title": p["title"], "count": len(expanded)})
            logger.info(f"[Admin] Re-expanded '{p['title']}' -> {len(expanded)} titles")
        except Exception as e:
            results.append({"id": p["id"], "title": p["title"], "error": str(e)})
    return {"ok": True, "profiles": results}


@app.post("/api/admin/generate-signatures")
async def api_generate_signatures(force: bool = False):
    """Admin: generate skill signatures for every profile that doesn't have
    one yet. One Haiku call per profile, cached in DB forever. Pass
    ?force=true to regenerate signatures even for profiles that already
    have one."""
    from ai_engine import generate_skill_signature_ai
    profiles = await get_profiles()
    results = []
    for p in profiles:
        existing = p.get("skill_signature") or {}
        if existing and not force:
            results.append({"id": p["id"], "title": p["title"], "status": "skipped (exists)"})
            continue
        try:
            sig = await generate_skill_signature_ai(p["title"], p.get("keywords"))
            await update_profile(p["id"], {"skill_signature": sig})
            results.append({
                "id": p["id"],
                "title": p["title"],
                "foundation": len(sig.get("foundation", [])),
                "toolkit": len(sig.get("toolkit", [])),
                "bonus": len(sig.get("bonus", [])),
            })
            logger.info(f"[Admin] Generated signature for '{p['title']}'")
        except Exception as e:
            results.append({"id": p["id"], "title": p["title"], "error": str(e)})
    return {"ok": True, "profiles": results}


@app.post("/api/admin/reclassify")
async def api_reclassify():
    """Admin: re-run the v2.2.0 AI relevance gate over the whole board.
    Classifies every active/hidden job against its profile (title + JD via
    batched Haiku) and hides the off-target ones — cleaning the current board
    in one pass. User-saved/applied jobs are left untouched."""
    from database import get_jobs_for_reclassify
    profiles = await get_profiles()
    if not profiles:
        return {"status": "no_profiles"}
    jobs = await get_jobs_for_reclassify()
    scored, hidden = await _classify_and_store(jobs, profiles)
    return {
        "status": "ok",
        "classified": scored,
        "hidden": hidden,
        "kept": scored - hidden,
    }


async def _fix_work_types() -> None:
    """Re-derive work_type for every row that has a description to judge on.

    This used to look ONLY at rows already tagged 'remote', and could only ever
    demote them. That made two whole classes of error unfixable: an onsite row
    whose JD says "this role is fully remote" stayed onsite forever, and an
    onsite row whose JD says "in-office 3 days a week" never became hybrid.
    Measured on 5,917 live Greenhouse jobs, the onsite->hybrid correction alone
    was 115 of 4,390 US rows — hybrid was undercounted 38 against a true 168.

    Restricted to rows WITH a description, because _detect_work_type falls back
    to onsite on silence: re-running it over a description-less LinkedIn row
    would blanket-demote genuinely remote jobs.

    Detection runs outside the write lock and the writes go in batches — a
    per-row write here would queue behind ~18 ATS insert workers on the
    process-wide lock, which is exactly how the ATS enricher lost 90% of its
    throughput.

    Module-level rather than a closure inside the startup routine so it can be
    driven by a test; as a nested function it was unreachable.
    """
    from database import get_db, _write_lock, remote_contradiction
    from scraper import _detect_work_type
    try:
        db = await get_db()
        try:
            cursor = await db.execute(
                "SELECT id, title, location, description, source, work_type "
                "FROM jobs WHERE description IS NOT NULL AND description != ''")
            rows = [(r[0], r[1] or "", r[2] or "", r[3] or "", r[4] or "", r[5] or "")
                    for r in await cursor.fetchall()]
        finally:
            await db.close()

        changes = []
        for jid, title, loc, desc, source, current in rows:
            new_type = _detect_work_type({
                "title": title, "location": loc,
                "description": desc, "source": source,
            })
            if new_type == "remote":
                # Same rule insert_job applies (Fault 114): the employer's
                # text saying onsite/hybrid beats a remote reading.
                new_type = remote_contradiction(title, loc, desc) or new_type
            if new_type != current:
                changes.append((jid, new_type))

        CHUNK = 200
        for i in range(0, len(changes), CHUNK):
            async with _write_lock():
                db = await get_db()
                try:
                    for jid, new_type in changes[i:i + CHUNK]:
                        await db.execute(
                            "UPDATE jobs SET work_type = ?, is_remote = ? WHERE id = ?",
                            (new_type, 1 if new_type == "remote" else 0, jid))
                    await db.commit()
                finally:
                    await db.close()
            await asyncio.sleep(0)
        from collections import Counter
        logger.warning(
            f"[Startup] work_type re-derived on {len(rows)} rows with a description "
            f"— {len(changes)} corrected {dict(Counter(c[1] for c in changes))}")
    except Exception as e:
        logger.error(f"[Startup] Fix work_type failed: {e}")


async def _rescore_visible_backfill() -> None:
    """Bring the visible board in line with the current scorer and threshold.

    Two separate jobs, deliberately not conflated:

    A. RE-JUDGE rows the AI never saw. The classifier is only consulted in the
       25-75 band, so a row stored ABOVE that band carries a pure fuzzy score —
       which is exactly the kind that "Intelligence Analyst" inflated to 100.
       Those get recomputed. Rows at or below 75 had AI input and their score is
       left alone; overwriting a judgement with a title heuristic is a downgrade.

       On the recomputed value:
         < 25   the gate or the family fence rejected it outright. That is a
                structural verdict, not a close call — hide it.
         25-75  genuinely ambiguous. Clear scored_at and let the Scoring worker
                adjudicate, rather than freezing a heuristic. Left VISIBLE while
                it waits, because get_unscored_jobs() only picks up status='new'
                — hiding it first would strand it forever.
         > 75   still a clear match. Leave it.

    B. APPLY THE THRESHOLD to every visible row. This needs no rescoring at all,
       and it is what actually acts on a change to relevance_hide_below: raising
       the number alone only affects jobs scraped afterwards, because dedup means
       an existing job is never re-scraped and never re-scored.

    Fuzzy only — no AI calls, no tokens. Runs as a task so it never delays boot.
    """
    try:
        from config import settings as _s
        from database import get_db, _write_lock
        from ai_engine import (score_relevance_fuzzy, _sanitize_expansions,
                               _get_fallback_signature)
        hide_below = _s.relevance_hide_below
        profiles = await get_profiles()
        if not profiles:
            return
        pds = []
        for p in profiles:
            kws = p.get("keywords", [])
            if isinstance(kws, str):
                kws = [k.strip() for k in kws.split(",") if k.strip()]
            pds.append({
                "id": p["id"],
                "title": p["title"],
                "expanded": _sanitize_expansions(
                    p["title"], p.get("expanded_titles", []) or []),
                "keywords": kws,
                "signature": p.get("skill_signature") or _get_fallback_signature(p["title"]),
            })

        db = await get_db()
        try:
            cur = await db.execute(
                "SELECT id, title, description, relevance_score, search_profile_id FROM jobs "
                "WHERE status IN ('new', 'viewed')")
            rows = [(r[0], r[1] or "", r[2] or "", r[3] or 0, r[4])
                    for r in await cur.fetchall()]
        finally:
            await db.close()

        # PLAN OUTSIDE THE LOCK. Scoring 6,300 rows against 3 profiles while
        # holding the process-wide write lock starved every other writer and
        # crashed the Scoring worker with "database is locked" — WAL allows a
        # single writer, and ~18 workers were queued behind a lock this pass held
        # for its entire duration. Nothing here touches the database.
        # With the AI switched off (v2.39.1) EVERY stored score is a fuzzy
        # score, the 25-75 band included, so the "rows at or below 75 had AI
        # input" premise no longer holds and every visible row is re-judged.
        # With the AI on, only the never-AI-scored band is touched, as before.
        ai_on = bool(_s.anthropic_api_key)
        pd_by_id = {pd["id"]: pd for pd in pds}
        rejudged = hidden = requeued = threshold_hidden = rehomed = 0
        plan: list[tuple[int, int | None, str | None, bool, int | None]] = []
        for jid, jtitle, jdesc, stored, pid in rows:
            new_score: int | None = None
            new_pid: int | None = None
            score = stored
            if stored > _AI_BAND_HIGH or not ai_on:
                home, best, moved = _home_profile(jtitle, jdesc, pd_by_id.get(pid), pds, hide_below)
                if moved and home is not None:
                    new_pid = home["id"]
                    rehomed += 1
                if best != stored:
                    new_score = best
                    rejudged += 1
                score = best
                if ai_on and _AI_BAND_LOW <= best <= _AI_BAND_HIGH:
                    requeued += 1
                    plan.append((jid, new_score, None, True, new_pid))
                    continue            # leave visible for the Scoring worker
                if best < _AI_BAND_LOW:
                    hidden += 1
                    plan.append((jid, new_score, "hidden", False, new_pid))
                    continue
            if score < hide_below:
                threshold_hidden += 1
                plan.append((jid, new_score, "hidden", False, new_pid))
            elif new_score is not None or new_pid is not None:
                plan.append((jid, new_score, None, False, new_pid))
            # rows needing no change are simply not planned

        # APPLY IN SMALL BATCHES, releasing the lock between each so the ATS
        # workers, the enrichers and the Scoring worker all get their turn.
        CHUNK = 200
        db_writes = 0
        for i in range(0, len(plan), CHUNK):
            async with _write_lock():
                db = await get_db()
                try:
                    for jid, new_score, status, requeue, new_pid in plan[i:i + CHUNK]:
                        if new_pid is not None:
                            await db.execute(
                                "UPDATE jobs SET search_profile_id = ? WHERE id = ?",
                                (new_pid, jid))
                        if new_score is not None:
                            await db.execute(
                                "UPDATE jobs SET relevance_score = ? WHERE id = ?",
                                (new_score, jid))
                        if status:
                            await db.execute(
                                "UPDATE jobs SET status = ? WHERE id = ?", (status, jid))
                        if requeue:
                            await db.execute(
                                "UPDATE jobs SET scored_at = NULL WHERE id = ?", (jid,))
                        db_writes += 1
                    await db.commit()
                finally:
                    await db.close()
            await asyncio.sleep(0)      # yield to the other workers
        logger.warning(
            f"[Rescore] {len(rows)} visible jobs checked — {rejudged} re-judged "
            f"({'never AI-scored' if ai_on else 'AI off: all fuzzy'}), {rehomed} moved to the "
            f"profile that matches them, {hidden} structurally rejected and hidden, "
            f"{requeued} re-queued for the classifier, {threshold_hidden} hidden "
            f"by the relevance threshold ({hide_below})")
    except Exception as e:
        logger.error(f"[Rescore] visible backfill failed: {e}")


@app.post("/api/admin/rescore-all-jobs")
async def api_rescore_all_jobs(threshold: int = 0, apply_visibility: bool = True):
    """Admin: re-score every job in the DB against all profiles using the
    current fuzzy scorer, with NO AI calls — deterministic and zero-token.

    Rescoring alone used to be half a flush. Visibility on this board is driven
    by `status`, not by relevance_score, so a row scored 100 under a poisoned
    expansion kept status='new' and stayed at the top of the feed no matter what
    its new score said. With apply_visibility (the default) the row's status is
    brought back in line with the current relevance_hide_below: rows that fall
    under it are hidden, rows that rise above it are un-hidden.

    `threshold` archives rows scoring below it and now DEFAULTS TO 0 — off.
    The old default of 40 quietly archived the whole 25-39 band, which is
    deliberately kept visible (hide_below is 25)."""
    from database import get_db
    from config import settings as _cfg
    from ai_engine import score_relevance_fuzzy, _sanitize_expansions
    profiles = await get_profiles()
    if not profiles:
        return {"error": "no profiles"}

    # Prebuild clean profile data (with skill signature for description rescue)
    from ai_engine import _get_fallback_signature
    pds = []
    for p in profiles:
        kws = p.get("keywords", [])
        if isinstance(kws, str):
            kws = [k.strip() for k in kws.split(",") if k.strip()]
        sig = p.get("skill_signature") or _get_fallback_signature(p["title"])
        pds.append({
            "title": p["title"],
            "expanded": _sanitize_expansions(p["title"], p.get("expanded_titles", []) or []),
            "keywords": kws,
            "signature": sig,
        })

    db = await get_db()
    try:
        cur = await db.execute(
            "SELECT id, title, description, status FROM jobs WHERE status != 'archived'")
        rows = await cur.fetchall()
        hide_below = _cfg.relevance_hide_below
        rescored = 0
        archived = 0
        newly_hidden = 0
        unhidden = 0
        for row in rows:
            jid, jtitle, jdesc = row[0], row[1] or "", row[2] or ""
            best = 0
            for pd in pds:
                s = score_relevance_fuzzy(
                    jtitle, jdesc, pd["title"], pd["expanded"], pd["keywords"],
                    skill_signature=pd.get("signature"),
                )
                if s > best:
                    best = s
            await db.execute("UPDATE jobs SET relevance_score = ? WHERE id = ?", (best, jid))
            rescored += 1
            if threshold and best < threshold:
                await db.execute("UPDATE jobs SET status = 'archived' WHERE id = ?", (jid,))
                archived += 1
            elif apply_visibility:
                status = row[3]
                if best < hide_below and status in ("new", "viewed"):
                    await db.execute(
                        "UPDATE jobs SET status = 'hidden' WHERE id = ?", (jid,))
                    newly_hidden += 1
                elif best >= hide_below and status == "hidden":
                    await db.execute(
                        "UPDATE jobs SET status = 'new' WHERE id = ?", (jid,))
                    unhidden += 1
        await db.commit()
        return {"ok": True, "rescored": rescored, "archived": archived,
                "newly_hidden": newly_hidden, "unhidden": unhidden,
                "hide_below": hide_below, "threshold": threshold}
    except Exception as e:
        logger.exception("[Admin] rescore failed")
        return JSONResponse({"error": str(e)}, status_code=500)
    finally:
        await db.close()


@app.post("/api/admin/clear-all-jobs")
async def api_clear_all_jobs():
    """Admin: delete ALL jobs so we can start fresh (e.g. after country change)."""
    from database import get_db
    db = await get_db()
    try:
        cursor = await db.execute("SELECT COUNT(*) FROM jobs")
        count = (await cursor.fetchone())[0]
        await db.execute("DELETE FROM jobs")
        await db.commit()
        logger.info(f"[Admin] Cleared all {count} jobs")
        return {"ok": True, "deleted": count}
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=500)
    finally:
        await db.close()


@app.get("/api/admin/ats-companies")
async def api_ats_companies_list():
    """List all configured ATS companies (for dashboard UI)."""
    try:
        from ats_scraper import load_companies
        companies = load_companies()
        from collections import Counter
        by_ats = dict(Counter(c.get("ats", "unknown") for c in companies))
        return {"ok": True, "count": len(companies), "by_ats": by_ats, "companies": companies}
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=500)


@app.post("/api/admin/ats-companies")
async def api_ats_companies_add(request: Request):
    """Add a company to the ATS list. Body: {name, slug, ats}."""
    try:
        from ats_scraper import load_companies, save_companies
        body = await request.json()
        name = (body.get("name") or "").strip()
        slug = (body.get("slug") or "").strip()
        ats = (body.get("ats") or "").strip().lower()
        if not name or not slug or ats not in ("greenhouse", "lever", "ashby"):
            return JSONResponse(
                {"error": "name, slug, and ats (greenhouse|lever|ashby) are required"},
                status_code=400,
            )
        companies = load_companies()
        # Dedupe by (ats, slug)
        if any(c.get("ats") == ats and c.get("slug") == slug for c in companies):
            return JSONResponse({"error": f"{ats}/{slug} already exists"}, status_code=409)
        companies.append({"name": name, "slug": slug, "ats": ats})
        companies.sort(key=lambda c: (c.get("ats", ""), c.get("name", "")))
        if not save_companies(companies):
            return JSONResponse({"error": "failed to save"}, status_code=500)
        logger.info(f"[Admin] Added ATS company: {ats}/{slug} ({name})")
        return {"ok": True, "count": len(companies)}
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=500)


@app.delete("/api/admin/ats-companies/{ats}/{slug}")
async def api_ats_companies_delete(ats: str, slug: str):
    """Remove a company from the ATS list."""
    try:
        from ats_scraper import load_companies, save_companies
        companies = load_companies()
        before = len(companies)
        companies = [c for c in companies if not (c.get("ats") == ats and c.get("slug") == slug)]
        if len(companies) == before:
            return JSONResponse({"error": "not found"}, status_code=404)
        if not save_companies(companies):
            return JSONResponse({"error": "failed to save"}, status_code=500)
        logger.info(f"[Admin] Removed ATS company: {ats}/{slug}")
        return {"ok": True, "count": len(companies)}
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=500)


@app.post("/api/admin/ats-discover")
async def api_ats_discover():
    """Trigger an on-demand ATS auto-discovery pass.

    Scans recent job URLs in the DB, extracts ATS slugs, verifies them
    against live APIs, and appends any newly-verified companies to the list.
    Returns stats about the run (scanned, candidates, new, failed).
    """
    try:
        from ats_discovery import discover_new_ats_companies
        stats = await discover_new_ats_companies()
        return {"ok": True, **stats}
    except Exception as e:
        logger.exception("[Admin] ats-discover failed")
        return JSONResponse({"error": str(e)}, status_code=500)


@app.get("/api/status")
async def api_status():
    return {
        "scraper": last_scrape_result,
        "mode": "continuous",
        "cooldown_seconds": 60,
        "has_anthropic_key": bool(settings.anthropic_api_key),
        "has_proxy": bool(settings.proxy_url),
        "has_serpapi_key": bool(settings.serpapi_key),
        "has_rapidapi_key": bool(settings.rapidapi_key),
        "build": {"version": BUILD_VERSION, "date": BUILD_DATE},
        "has_password": bool(_passwords),
    }


@app.get("/api/ats-pages")
async def api_ats_pages(
    ats: str = Query("", description="comma list: greenhouse,lever,ashby,..."),
    q: str = Query("", description="company name contains"),
    format: str = Query("txt", description="txt | csv | json"),
    limit: int = Query(0, ge=0),
    offset: int = Query(0, ge=0),
):
    """Every ATS company on the live roster with its exact careers page and JSON
    feed, for on-demand scraping from a browser agent run outside this site.
    Open (no password) on the owner's explicit instruction: it lists only public
    company names and public careers-page URLs. Reads the merged roster each call, so it grows as the
    harvest worker discovers companies."""
    from ats_scraper import load_companies_merged, company_pages
    wanted = {a.strip().lower() for a in ats.split(",") if a.strip()}
    needle = q.strip().lower()
    rows = []
    for c in await load_companies_merged():
        p = company_pages(c)
        if not p or (wanted and p["ats"] not in wanted) or (needle and needle not in p["name"].lower()):
            continue
        rows.append(p)
    rows.sort(key=lambda r: (r["ats"], r["name"].lower()))
    total = len(rows)
    rows = rows[offset:offset + limit] if limit else rows[offset:]
    if format == "json":
        return {"total": total, "offset": offset, "count": len(rows), "companies": rows}
    if format == "csv":
        buf = io.StringIO()
        w = csv.DictWriter(buf, fieldnames=["name", "ats", "page", "api"])
        w.writeheader()
        w.writerows(rows)
        return StreamingResponse(iter([buf.getvalue()]), media_type="text/csv",
                                 headers={"Content-Disposition": "attachment; filename=ats_pages.csv"})
    head = f"# {total} ATS companies (showing {len(rows)} from offset {offset}). name | ats | careers page | json feed\n"
    body = "\n".join(f"{r['name']} | {r['ats']} | {r['page']} | {r['api']}" for r in rows)
    return HTMLResponse(head + body + "\n", media_type="text/plain")


@app.get("/api/debug/builtin-probe")
async def api_builtin_probe(q: str = Query(..., min_length=2, max_length=80),
                            remote: bool = Query(True), pages: int = Query(1, ge=1, le=3)):
    """Run the Built In reader for one search with inserts switched off and
    return what it parsed. Open route: reads public search pages, writes nothing."""
    from builtin_source import scrape_builtin
    return await scrape_builtin(q, None, remote=remote, dry_run=True, max_pages=pages)


@app.get("/api/debug/ats-probe")
async def api_ats_probe(
    ats: str = Query(..., description="ukg | oracle | adp | rippling | bamboohr | jobvite | icims"),
    slug: str = Query("", description="org code / cid / board slug / icims host"),
    tenant: str = Query("", description="host for ukg/oracle/adp"),
    site: str = Query("", description="ukg board guid / oracle site / adp ccId"),
    name: str = Query(""),
    terms: str = Query("", description="comma list of title words; empty = every title"),
):
    """Run one ats_more fetcher for ONE company with inserts switched off and
    return what it parsed. This is how a new platform is verified where the app
    actually runs (Railway), not from a laptop. Open route: it only reads a
    public careers feed the caller names and writes nothing."""
    from ats_more import probe
    company = {"ats": ats.strip().lower(), "slug": slug.strip(), "tenant": tenant.strip(),
               "site": site.strip(), "name": name.strip() or slug.strip()}
    search_terms = [t.strip() for t in terms.split(",") if t.strip()]
    return await probe(company, search_terms)


@app.get("/api/debug/profile")
async def api_debug_profile(seconds: int = Query(20, ge=5, le=60)):
    """Sample the event-loop thread's stack every 10ms from a side thread for
    `seconds` and return the hottest functions (self and cumulative). The box
    sits at ~1 core, which is the whole budget of one Python thread; this names
    what spends it. Read-only."""
    import sys, threading, time as _t, collections
    main_id = threading.get_ident()
    self_c, cum_c = collections.Counter(), collections.Counter()
    n = {"s": 0}
    stop = threading.Event()

    def sampler():
        while not stop.is_set():
            f = sys._current_frames().get(main_id)
            if f is not None:
                n["s"] += 1
                seen = set()
                top = True
                while f is not None:
                    key = f"{f.f_code.co_filename.rsplit('/', 1)[-1]}:{f.f_code.co_name}"
                    if top:
                        self_c[key] += 1
                        top = False
                    if key not in seen:
                        cum_c[key] += 1
                        seen.add(key)
                    f = f.f_back
            _t.sleep(0.01)

    th = threading.Thread(target=sampler, daemon=True)
    th.start()
    await asyncio.sleep(seconds)
    stop.set()
    th.join(1)
    tot = max(n["s"], 1)
    return {"samples": n["s"],
            "self": [(k, round(100 * v / tot, 1)) for k, v in self_c.most_common(25)],
            "cumulative": [(k, round(100 * v / tot, 1)) for k, v in cum_c.most_common(40)]}


@app.get("/api/debug/http-probe")
async def api_http_probe(url: str = Query(...), method: str = Query("GET"),
                         request_max: int = Query(800, ge=100, le=20000), find: str = Query("")):
    """One raw request from Railway to a fixed allowlist of public ATS hosts:
    status, content type, first 800 bytes. Read-only verification of an endpoint
    shape before a fetcher is written against it."""
    import httpx
    from urllib.parse import urlparse
    from ats_scraper import no_cookie_jar
    host = (urlparse(url).hostname or "").lower()
    allowed = ("workable.com", "dayforcehcm.com", "paylocity.com", "successfactors.com",
               "taleo.net", "applytojob.com", "jazzhr.com", "teamtailor.com",
               "pinpointhq.com", "paycomonline.net", "bamboohr.com", "myworkdayjobs.com",
               "governmentjobs.com", "avature.net", "builtin.com", "linkedin.com",
               "eightfold.ai", "jobs.nvidia.com")   # 2.67.3: Codex's Eightfold lead
    if url[:8] != "https://" or not any(host == a or host.endswith("." + a) for a in allowed):
        return JSONResponse({"error": "host not allowed"}, status_code=400)
    async with httpx.AsyncClient(timeout=20, cookies=no_cookie_jar(), follow_redirects=True,
                                 headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json, text/html"}) as c:
        r = await (c.post(url, json={}) if method.upper() == "POST" else c.get(url))
    return {"status": r.status_code, "final_url": str(r.url),
            "content_type": r.headers.get("content-type"), "bytes": len(r.content),
            "body": (r.text[max(0, r.text.find(find) - 200):][:int(request_max)] if find and find in r.text
                     else r.text[:int(request_max)]),
            "find_hits": (r.text.count(find) if find else None)}


@app.get("/api/debug/ua-matrix")
async def api_ua_matrix(url: str = Query(...), method: str = Query("GET")):
    """v2.64.1: does a refusing source filter on who we say we are? The same
    request under three identities (ours, a full desktop Chrome, bare
    python-httpx), 2 s apart, from Railway. Status, final URL, size and the
    first 200 bytes each. Read-only; same style of allowlist as http-probe."""
    import httpx
    from urllib.parse import urlparse
    from ats_scraper import no_cookie_jar, HTTP_HEADERS
    host = (urlparse(url).hostname or "").lower()
    allowed = ("themuse.com", "rippling.com", "workable.com", "myworkdayjobs.com",
               "linkedin.com", "builtin.com", "bamboohr.com")
    if url[:8] != "https://" or not any(host == a or host.endswith("." + a) for a in allowed):
        return JSONResponse({"error": "host not allowed"}, status_code=400)
    chrome = {
        "User-Agent": ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
                       "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"),
        "Accept": "application/json, text/plain, text/html, */*",
        "Accept-Language": "en-US,en;q=0.9",
    }
    identities = {"scoutpilot": dict(HTTP_HEADERS), "chrome": chrome, "python": {}}
    out = {}
    for name, headers in identities.items():
        try:
            async with httpx.AsyncClient(timeout=20, cookies=no_cookie_jar(),
                                         follow_redirects=True, headers=headers) as c:
                r = await (c.post(url, json={}) if method.upper() == "POST" else c.get(url))
            out[name] = {"status": r.status_code, "final_url": str(r.url)[:120],
                         "bytes": len(r.content), "head": r.text[:200]}
        except Exception as e:
            out[name] = {"error": str(e)[:160]}
        await asyncio.sleep(2)
    return {"url": url, "results": out}


@app.get("/api/debug/workday-find")
async def api_workday_find(tenant: str = Query(...)):
    """Run discovery's Workday host + board-name finder for one tenant. Read-only."""
    import httpx, re
    from ats_discovery import _find_workday_site
    if not re.match(r"^[a-z0-9-]{2,40}$", tenant):
        return JSONResponse({"error": "bad tenant"}, status_code=400)
    async with httpx.AsyncClient(timeout=20) as c:
        return {"tenant": tenant, "found": await _find_workday_site(c, tenant)}


@app.get("/api/debug/workday-root")
async def api_workday_root(host: str = Query(..., description="{tenant}.{wd}.myworkdayjobs.com")):
    """How a Workday host answers at its root (status, redirect, body snippet):
    tells discovery how to learn a tenant's board name. Read-only."""
    import httpx, re
    if not re.match(r"^[a-z0-9-]+\.wd\d+\.myworkdayjobs\.com$", host):
        return JSONResponse({"error": "host must be tenant.wdN.myworkdayjobs.com"}, status_code=400)
    out = []
    async with httpx.AsyncClient(timeout=20, headers={"User-Agent": "Mozilla/5.0"}) as c:
        for path in ("/", "/en-US", "/robots.txt"):
            try:
                r = await c.get(f"https://{host}{path}", follow_redirects=False)
                out.append({"path": path, "status": r.status_code,
                            "location": r.headers.get("location"),
                            "body": r.text[:1500]})
            except Exception as e:
                out.append({"path": path, "error": str(e)})
    return out


@app.get("/api/debug/workday-matrix")
async def api_workday_matrix(base: str = Query(..., description="https://{tenant}.{wd}.myworkdayjobs.com/wday/cxs/{tenant}/{site}")):
    """v2.63.1 diagnostic (18 Dec): which part of OUR request draws Workday's 429?
    From the same Railway IP a plain {} POST got 200 while the sweep's requests
    got 429. Runs UA x body combinations against one tenant, 2 s apart, and
    returns only status codes. Read-only; myworkdayjobs cxs urls only."""
    import httpx, re, asyncio as _aio
    from ats_scraper import HTTP_HEADERS, no_cookie_jar
    if not re.match(r"^https://[a-z0-9-]+\.wd\d+\.myworkdayjobs\.com/wday/cxs/[^/]+/[^/]+/?$", base):
        return JSONResponse({"error": "base must be a myworkdayjobs cxs url"}, status_code=400)
    uas = {"scoutpilot": HTTP_HEADERS["User-Agent"], "generic": "Mozilla/5.0",
           "python": f"python-httpx/{httpx.__version__}"}
    bodies = {"empty": {}, "search": {"appliedFacets": {}, "limit": 20, "offset": 0, "searchText": "Data Analyst"}}
    accepts = {"json": "application/json", "json_html": "application/json, text/html"}
    out = []
    async with httpx.AsyncClient(timeout=20, cookies=no_cookie_jar()) as c:
        for ua_k, ua in uas.items():
            for b_k, body in bodies.items():
                for a_k in (("json", "json_html") if ua_k == "scoutpilot" and b_k == "search" else ("json",)):
                    try:
                        r = await c.post(base.rstrip("/") + "/jobs", json=body,
                                         headers={"User-Agent": ua, "Accept": accepts[a_k]})
                        out.append({"ua": ua_k, "body": b_k, "accept": a_k, "status": r.status_code,
                                    "total": (r.json().get("total") if r.status_code == 200 else None)})
                    except Exception as e:
                        out.append({"ua": ua_k, "body": b_k, "accept": a_k, "error": type(e).__name__})
                    await _aio.sleep(2)
    return {"base": base, "results": out}


@app.get("/api/debug/workday-raw")
async def api_workday_raw(
    base: str = Query(..., description="https://{tenant}.{wd}.myworkdayjobs.com/wday/cxs/{tenant}/{site}"),
    q: str = Query(""),
    offset: int = Query(0, ge=0),
):
    """One raw Workday CxS list call from Railway: board total, the keys a
    posting carries, and a few postings. Read-only; only myworkdayjobs hosts."""
    import httpx, re
    if not re.match(r"^https://[a-z0-9-]+\.wd\d+\.myworkdayjobs\.com/wday/cxs/[^/]+/[^/]+/?$", base):
        return JSONResponse({"error": "base must be a myworkdayjobs cxs url"}, status_code=400)
    async with httpx.AsyncClient(timeout=20) as c:
        r = await c.post(base.rstrip("/") + "/jobs",
                         json={"appliedFacets": {}, "limit": 20, "offset": offset, "searchText": q})
    try:
        d = r.json()
    except Exception:
        return {"status": r.status_code, "body": r.text[:500]}
    posts = d.get("jobPostings") or []
    keys = sorted({k for p in posts for k in p.keys()})
    return {"status": r.status_code, "total": d.get("total"), "posting_keys": keys,
            "facet_ids": [f.get("facetParameter") for f in (d.get("facets") or [])],
            "postings": posts[:6]}


@app.get("/api/discovery-stats")
async def api_discovery_stats():
    """Roster size = static file companies + companies found by the AI bot."""
    from collections import Counter
    try:
        from ats_scraper import load_companies
        from database import get_discovered_companies
        file_c = load_companies()
        disc_c = await get_discovered_companies()
        seen = {(c["slug"].lower(), c["ats"].lower()) for c in file_c}
        disc_new = [c for c in disc_c if (c["slug"].lower(), c["ats"].lower()) not in seen]
        by_ats = Counter(c["ats"] for c in file_c)
        for c in disc_new:
            by_ats[c["ats"]] += 1
        return {
            "total_companies": len(file_c) + len(disc_new),
            "base_companies": len(file_c),
            "discovered_by_ai": len(disc_new),
            "by_ats": dict(by_ats),
        }
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=500)


@app.get("/api/build")
async def api_build():
    """Build info and recent changelog."""
    return {
        "version": BUILD_VERSION,
        "date": BUILD_DATE,
        "changes": RECENT_CHANGES,
    }


# ──────────────────────────────────────────────
# Run
# ──────────────────────────────────────────────

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host=settings.host, port=settings.port, reload=False)
