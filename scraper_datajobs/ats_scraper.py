#!/usr/bin/env python3
"""
ATS monitor -> Supabase (US data jobs board)

Adapted from the GlobalRemoteHQ scraper. Polls the free public job-board APIs of
Greenhouse, Lever, Ashby, Workable, SmartRecruiters and Recruitee, keeps only
US data roles (analyst / scientist / engineer / BI / ML), and keeps your `companies`
and `jobs` tables in sync:

  * new matching jobs   -> inserted in batches (existing rows are never rewritten)
  * jobs gone from ATS  -> closed in batches
  * live jobs near expiry -> expires_at extended in batches

Schema: see schema.sql (jobs.source + jobs.external_id is the dedupe key;
external_id is stored as "<board>:<ats job id>").

Usage
  python ats_scraper.py --dry-run --once     # preview, writes nothing
  python ats_scraper.py --once               # single pass (GitHub Actions)
  python ats_scraper.py                      # run forever
Env: SUPABASE_URL, SUPABASE_SERVICE_ROLE_KEY
Optional env: MAX_AGE_DAYS (default 30, 0 = no limit), JOB_TTL_DAYS (60), CONCURRENCY (15)
Boards: seed_boards.json (+ discovered_boards.json if you copy it over from GlobalRemoteHQ)
"""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import html
import json
import logging
import os
import random
import re
import time
import unicodedata
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Awaitable, Callable, Optional

import httpx
import nh3
from dotenv import load_dotenv

load_dotenv()
log = logging.getLogger("ats")

SUPABASE_URL = os.environ.get("SUPABASE_URL", "").rstrip("/")
SUPABASE_KEY = os.environ.get("SUPABASE_SERVICE_ROLE_KEY", "")
CONCURRENCY = int(os.environ.get("CONCURRENCY", "15"))
MAX_AGE_DAYS = int(os.environ.get("MAX_AGE_DAYS", "30"))
JOB_TTL_DAYS = int(os.environ.get("JOB_TTL_DAYS", "60"))
BOARDS_CACHE = os.environ.get("BOARDS_CACHE", "discovered_boards.json")
SEED_BOARDS = os.environ.get("SEED_BOARDS", "seed_boards.json")
REJECT_CACHE = os.environ.get("REJECT_CACHE", "rejected_jobs.json")
USER_AGENT = "DataJobsBoard-Monitor/1.0"
BATCH = 50

# --------------------------------------------------------------------------- #
# Filters
# --------------------------------------------------------------------------- #
INCLUDE_TITLE = re.compile(
    r"\b(data\s+(analyst|analytics|scientist|science|engineer|architect|platform|modeler|steward)"
    r"|analytics\s+(engineer|manager|lead|analyst)"
    r"|analyst[,\s\-]+data"
    r"|business\s+intelligence"
    r"|bi\s+(analyst|developer|engineer|architect)"
    r"|machine\s+learning\s+engineer"
    r"|ml\s+engineer"
    r"|database\s+administrator"
    r"|quantitative\s+analyst)",
    re.I,
)
EXCLUDE_TITLE = re.compile(
    r"\b(data\s+entry|data\s+cent(er|re)|datacenter|sales|account\s+executive|recruit|sdr|bdr)\b", re.I
)

BLOCKED_NAMES = [
    r"staffing", r"recruit(?:ing|ment|ers?)", r"headhunt\w*", r"executive search",
    r"talent (?:marketplace|network|solutions|partners|acquisition)", r"manpower", r"randstad",
    r"adecco", r"robert half", r"kforce", r"teksystems", r"insight global", r"hays",
    r"michael page", r"kelly services", r"jobot", r"toptal", r"crossover", r"andela",
    r"braintrust", r"upwork", r"fiverr", r"freelancer", r"jobgether", r"jobright", r"himalayas",
    r"flexjobs", r"remote ?ok", r"we work remotely", r"remote ?co", r"remotive", r"working nomads",
    r"jobspresso", r"powertofly", r"dynamite jobs", r"ziprecruiter", r"indeed", r"glassdoor",
    r"linkedin", r"wellfound", r"angellist", r"jooble", r"adzuna", r"simplyhired",
    r"careerbuilder", r"snagajob", r"lensa", r"jobs? ?(?:board|portal|aggregator|marketplace)",
    r"job ?search", r"itd tech",
]
BLOCKED_RE = re.compile(r"\b(?:" + "|".join(BLOCKED_NAMES) + r")\b", re.I)
AGENCY_TEXT_RE = re.compile(
    r"on behalf of (?:our|a|an|one of our) client\b"
    r"|\bour client (?:is|has|seeks|is seeking|is looking|needs)\b"
    r"|\bwe are (?:a|an) (?:\w+ ){0,2}(?:staffing|recruiting|recruitment|executive search|headhunting)\b",
    re.I,
)


def is_blocked(*names) -> bool:
    return any(BLOCKED_RE.search(re.sub(r"[-_.]+", " ", n)) for n in names if n)


# --------------------------------------------------------------------------- #
# Location handling (US only)
# --------------------------------------------------------------------------- #
STATES = {
    "AL": "Alabama", "AK": "Alaska", "AZ": "Arizona", "AR": "Arkansas", "CA": "California",
    "CO": "Colorado", "CT": "Connecticut", "DE": "Delaware", "FL": "Florida", "GA": "Georgia",
    "HI": "Hawaii", "ID": "Idaho", "IL": "Illinois", "IN": "Indiana", "IA": "Iowa",
    "KS": "Kansas", "KY": "Kentucky", "LA": "Louisiana", "ME": "Maine", "MD": "Maryland",
    "MA": "Massachusetts", "MI": "Michigan", "MN": "Minnesota", "MS": "Mississippi",
    "MO": "Missouri", "MT": "Montana", "NE": "Nebraska", "NV": "Nevada", "NH": "New Hampshire",
    "NJ": "New Jersey", "NM": "New Mexico", "NY": "New York", "NC": "North Carolina",
    "ND": "North Dakota", "OH": "Ohio", "OK": "Oklahoma", "OR": "Oregon", "PA": "Pennsylvania",
    "RI": "Rhode Island", "SC": "South Carolina", "SD": "South Dakota", "TN": "Tennessee",
    "TX": "Texas", "UT": "Utah", "VT": "Vermont", "VA": "Virginia", "WA": "Washington",
    "WV": "West Virginia", "WI": "Wisconsin", "WY": "Wyoming", "DC": "District of Columbia",
}
# longest names first so "West Virginia" wins over "Virginia"; Georgia (the country) is code-only
NAME_TO_CODE = sorted(
    ((v.lower(), k) for k, v in STATES.items() if k != "GA"), key=lambda kv: -len(kv[0])
)
ABBR_RE = re.compile(r"(?:^|,|\s)([A-Z]{2})(?:\s*,|\s*$|\s+(?:United States|USA|US)\b)")
US_MARKER = re.compile(r"\b(united states|usa|u\.s\.a?\.?|us)\b", re.I)

NON_US_NAMES = (
    r"canada|united kingdom|uk|great britain|england|scotland|wales|ireland|germany|france|spain|"
    r"portugal|italy|netherlands|belgium|switzerland|austria|sweden|norway|denmark|finland|poland|"
    r"romania|bulgaria|czech\w*|ukraine|turkey|israel|uae|united arab emirates|saudi arabia|egypt|"
    r"nigeria|kenya|south africa|ghana|india|pakistan|bangladesh|philippines|indonesia|malaysia|"
    r"singapore|vietnam|thailand|japan|china|korea|taiwan|hong kong|australia|new zealand|brazil|"
    r"argentina|colombia|chile|peru|(?<!new )mexico|costa rica|ontario|quebec|british columbia|"
    r"alberta|emea|apac|latam|latin america|europe\w*|asia|africa|middle east|worldwide|global|"
    r"london|berlin|toronto|vancouver|amsterdam|bangalore|bengaluru|mumbai|lagos|dublin|sydney|"
    r"tokyo|lisbon|madrid|barcelona|warsaw|manila|sao paulo|mexico city"
)
NON_US_RE = re.compile(rf"(?<!\w)(?:{NON_US_NAMES})(?!\w)", re.I)


def parse_location(raw: str):
    """-> (city, state, is_remote) when the string names a US place, else None."""
    if not raw:
        return None
    remote_any = bool(re.search(r"\bremote\b", raw, re.I))
    for seg in re.split(r"[;|]", raw):
        seg = seg.strip()
        if not seg:
            continue
        seg_remote = bool(re.search(r"\bremote\b", seg, re.I))
        city = state = None

        m = ABBR_RE.search(seg)
        if m and m.group(1) in STATES:
            state = m.group(1)
            city = seg[: m.start(1)]
        else:
            low = seg.lower()
            if re.search(r"washington,?\s*d\.?c\b", low):
                state, city = "DC", "Washington"
            else:
                for name, code in NAME_TO_CODE:
                    m2 = re.search(rf"(?:,|-|–|\s){re.escape(name)}\b", low)
                    if m2:
                        state, city = code, seg[: m2.start()]
                        break
        if state:
            city = re.sub(r"^remote\s*[-–,:]*\s*", "", city or "", flags=re.I).strip(" ,-–")
            city = city.split(",")[0].strip() or None
            if city and city.lower() in ("remote", "us", "usa", "united states"):
                city = None
            return city, state, seg_remote or remote_any
        if seg_remote and US_MARKER.search(seg):
            return None, None, True
    if remote_any and US_MARKER.search(raw):
        return None, None, True
    return None


def classify_location(raw: str):
    """('us', city, state, remote) | ('unknown',) for bare 'Remote'/empty | ('non_us',)"""
    raw = (raw or "").strip()
    if not raw:
        return ("unknown",)
    loc = parse_location(raw)
    if loc:
        return ("us",) + loc
    if re.fullmatch(r"\W*remote\W*", raw, re.I):
        return ("unknown",)
    return ("non_us",)


US_EVIDENCE = re.compile(
    r"\b(?:united states|u\.s\.a?\.?|usa)\b|(?<![\w.])US[- ](?:based|remote|only)\b"
    r"|\b401\(?k\)?|authori[sz]ed to work in the (?:us|united states)",
    re.I,
)
DESC_NON_US = re.compile(
    r"\b(?:must|should|need to) (?:be|reside|live|be located|be based)(?: \w+){0,3} (?:in|within) "
    r"(?:the )?(?:canada|uk|united kingdom|europe\w*|india|australia|germany|ireland|philippines|brazil|mexico)\b",
    re.I,
)

# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def slugify(s: str) -> str:
    s = unicodedata.normalize("NFKD", s or "").encode("ascii", "ignore").decode()
    return re.sub(r"[^a-zA-Z0-9]+", "-", s.lower()).strip("-")


def now() -> datetime:
    return datetime.now(timezone.utc)


def to_dt(v) -> Optional[datetime]:
    if v in (None, ""):
        return None
    try:
        if isinstance(v, (int, float)):
            dt = datetime.fromtimestamp(v / 1000 if v > 1e11 else v, tz=timezone.utc)
        else:
            dt = datetime.fromisoformat(str(v).replace("Z", "+00:00").replace(" UTC", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
        return min(dt, now())
    except Exception:
        return None


def plain(s: Optional[str]) -> str:
    return re.sub(r"\s+", " ", re.sub(r"<[^>]*>", " ", html.unescape(s or ""))).strip()


ALLOWED_TAGS = {"p", "br", "ul", "ol", "li", "strong", "b", "em", "i", "u", "h2", "h3", "h4", "a", "blockquote"}


def clean_html(raw: Optional[str]) -> str:
    """Third-party HTML is rendered on your site, so always sanitise it."""
    raw = re.sub(r"<h1[^>]*>", "<h2>", raw or "", flags=re.I)
    raw = re.sub(r"</h1>", "</h2>", raw, flags=re.I)
    return nh3.clean(
        raw, tags=ALLOWED_TAGS, attributes={"a": {"href"}}, url_schemes={"http", "https", "mailto"},
        link_rel="noopener noreferrer nofollow",
    ).strip()


def map_employment(text: str, title: str) -> str:
    t = f"{text or ''} {title or ''}".lower()
    if "intern" in t:
        return "INTERN"
    if "part" in t and "time" in t.replace("-", " "):
        return "PART_TIME"
    if "contract" in t or "freelance" in t:
        return "CONTRACTOR"
    if "temp" in t:
        return "TEMPORARY"
    return "FULL_TIME"


def categorize(title: str) -> str:
    t = title.lower()
    if "scientist" in t or "machine learning" in t or re.search(r"\bml\b", t) or "data science" in t:
        return "data-scientist"
    if "business intelligence" in t or re.search(r"\bbi\b", t):
        return "bi-analyst"
    if "engineer" in t or "architect" in t or "database" in t:
        return "data-engineer"
    return "data-analyst"


_NUM = r"(\d{1,3}(?:,\d{3})+|\d{2,3}(?:\.\d+)?\s?[kK])"
SALARY_RE = re.compile(r"\$\s?" + _NUM + r"\s*(?:-|–|—|to)\s*(?:\$\s?)?" + _NUM)


def _to_int(s: str) -> int:
    s = s.replace(",", "").replace(" ", "")
    return int(float(s[:-1]) * 1000) if s[-1] in "kK" else int(float(s))


def sane(lo, hi):
    if lo and hi and 25_000 <= lo <= hi <= 900_000:
        return int(lo), int(hi)
    return None, None


def find_salary(text: str):
    m = SALARY_RE.search(text or "")
    return sane(_to_int(m.group(1)), _to_int(m.group(2))) if m else (None, None)


HYBRID_RE = re.compile(
    r"\bhybrid\b(?!\s+(?:role|of))"
    r"|\b(?:one|two|three|four|[1-4]) days? (?:a|per|each) week\b[^.]{0,60}\b(?:office|on-?site)"
    r"|\b(?:office|on-?site)\b[^.]{0,40}\b(?:one|two|three|four|[1-4]) days? (?:a|per|each) week",
    re.I,
)


def decide_mode(hint: str, loc_remote: bool, text: str) -> str:
    h = (hint or "").lower().replace("-", "")
    if "remote" in h:
        return "remote"
    if "hybrid" in h:
        return "hybrid"
    if "onsite" in h:
        return "onsite"
    if loc_remote:
        return "remote"
    return "hybrid" if HYBRID_RE.search(text) else "onsite"


# --------------------------------------------------------------------------- #
# Model
# --------------------------------------------------------------------------- #
@dataclass
class Job:
    ats: str
    board: str
    ext: str
    title: str
    url: str
    location: str = ""
    description_html: str = ""
    posted_at: Optional[str] = None
    mode_hint: str = ""
    employment_hint: str = ""
    salary: tuple = (None, None)
    salary_text: str = ""
    detail: Optional[Callable[["Job"], Awaitable[None]]] = None

    @property
    def external_id(self) -> str:
        return f"{self.board}:{self.ext}"


@dataclass
class Source:
    ats: str
    board: str

    @property
    def key(self) -> str:
        return f"{self.ats}:{self.board}"


def is_recent(j: Job) -> bool:
    if MAX_AGE_DAYS <= 0:
        return True
    dt = to_dt(j.posted_at)
    return bool(dt) and (now() - dt).total_seconds() <= MAX_AGE_DAYS * 86400


# --------------------------------------------------------------------------- #
# Turn one fetched job into a `jobs` row (call after detail fetch)
# --------------------------------------------------------------------------- #
def finalize(j: Job, company_id: str):
    """-> (row | None, reject_reason)"""
    desc = clean_html(j.description_html)
    text = plain(desc)
    if len(text) < 200 or not j.url:
        return None, "thin"

    kind = classify_location(j.location)
    if kind[0] == "non_us":
        return None, "non_us"
    if kind[0] == "us":
        _, city, state, loc_remote = kind
    else:  # bare "Remote": only keep it if the text says it is a US role
        if DESC_NON_US.search(text) and not US_EVIDENCE.search(text):
            return None, "non_us"
        if not (US_EVIDENCE.search(text) or j.salary[0]):
            return None, "no_us_evidence"
        city = state = None
        loc_remote = True

    if AGENCY_TEXT_RE.search(text):
        return None, "agency"

    mode = decide_mode(j.mode_hint, loc_remote, text)
    if mode != "remote" and not (city and state):
        return None, "no_city"

    lo, hi = j.salary
    if not lo:
        lo, hi = find_salary(f"{j.salary_text} {text}")

    short = hashlib.sha1(f"{j.ats}:{j.external_id}".encode()).hexdigest()[:6]
    company_slug = slugify(j.board)
    slug = "-".join(p for p in [slugify(j.title)[:60], company_slug[:30], slugify(city or "")[:20], short] if p)
    posted = to_dt(j.posted_at) or now()
    return {
        "slug": slug,
        "title": j.title.strip()[:250],
        "company_id": company_id,
        "category": categorize(j.title),
        "employment_type": map_employment(j.employment_hint, j.title),
        "work_mode": mode,
        "city": city,
        "state": state,
        "country": "US",
        "salary_min": lo,
        "salary_max": hi,
        "salary_period": "YEAR" if lo else None,
        "description_html": desc,
        "application_url": j.url,
        "source": j.ats,
        "external_id": j.external_id,
        "status": "published",
        "posted_at": posted.isoformat(),
        "expires_at": (now() + timedelta(days=JOB_TTL_DAYS)).isoformat(),
    }, ""


# --------------------------------------------------------------------------- #
# ATS adapters: each returns (company_name_hint | None, [Job])
# --------------------------------------------------------------------------- #
async def get_json(client: httpx.AsyncClient, url: str, params=None, tries: int = 3):
    for i in range(tries):
        try:
            r = await client.get(url, params=params)
            if r.status_code in (429, 500, 502, 503, 504) and i < tries - 1:
                await asyncio.sleep(2 ** i + random.random())
                continue
            r.raise_for_status()
            return r.json()
        except httpx.TransportError:
            if i == tries - 1:
                raise
            await asyncio.sleep(2 ** i)


# Greenhouse: list is light (no content); description + pay are fetched only for new matches
def _gh_detail(client, board, jid):
    async def run(job: Job):
        d = await get_json(client, f"https://boards-api.greenhouse.io/v1/boards/{board}/jobs/{jid}",
                           {"pay_transparency": "true"})
        job.description_html = html.unescape(d.get("content") or "")
        ranges = [r for r in d.get("pay_input_ranges") or []
                  if (r.get("currency_type") or "USD").upper() == "USD" and r.get("max_cents")]
        if ranges:
            lo = min((r.get("min_cents") or r["max_cents"]) for r in ranges) / 100
            hi = max(r["max_cents"] for r in ranges) / 100
            job.salary = sane(lo, hi)
    return run


async def fetch_greenhouse(client, board):
    data = await get_json(client, f"https://boards-api.greenhouse.io/v1/boards/{board}/jobs")
    out = []
    for j in data.get("jobs", []):
        job = Job("greenhouse", board, str(j["id"]), j.get("title", ""), j.get("absolute_url", ""),
                  (j.get("location") or {}).get("name", ""),
                  posted_at=j.get("first_published") or j.get("updated_at"))
        job.detail = _gh_detail(client, board, j["id"])
        out.append(job)
    return None, out


async def fetch_lever(client, board):
    data = await get_json(client, f"https://api.lever.co/v0/postings/{board}", {"mode": "json"})
    out = []
    for j in data:
        cat = j.get("categories") or {}
        locs = cat.get("allLocations") or ([cat["location"]] if cat.get("location") else [])
        parts = [j.get("description") or ""]
        for lst in j.get("lists") or []:
            parts.append(f"<h3>{html.escape(lst.get('text', ''))}</h3><ul>{lst.get('content', '')}</ul>")
        parts.append(j.get("additional") or "")
        sr = j.get("salaryRange") or {}
        salary = (None, None)
        if sr.get("currency") == "USD" and "year" in (sr.get("interval") or "") and sr.get("min"):
            salary = sane(sr["min"], sr.get("max") or sr["min"])
        out.append(Job("lever", board, j["id"], j.get("text", ""), j.get("hostedUrl", ""), " | ".join(locs),
                       "".join(parts), j.get("createdAt"), mode_hint=j.get("workplaceType") or "",
                       employment_hint=cat.get("commitment") or "", salary=salary))
    return None, out


async def fetch_ashby(client, board):
    data = await get_json(client, f"https://api.ashbyhq.com/posting-api/job-board/{board}",
                          {"includeCompensation": "true"})
    out = []
    for j in data.get("jobs", []):
        if j.get("isListed") is False:
            continue
        locs = [j.get("location") or ""] + [
            (s.get("location") if isinstance(s, dict) else str(s)) for s in j.get("secondaryLocations") or []
        ]
        addr = ((j.get("address") or {}).get("postalAddress")) or {}
        if addr.get("addressCountry") in ("United States", "US", "USA") and addr.get("addressLocality"):
            region = addr.get("addressRegion") or ""
            code = region if region in STATES else dict(NAME_TO_CODE).get(region.lower(), "")
            if code:
                locs.insert(0, f"{addr['addressLocality']}, {code}")
        comp = j.get("compensation") or {}
        out.append(Job("ashby", board, j["id"], j.get("title", ""), j.get("applyUrl") or j.get("jobUrl", ""),
                       " | ".join(x for x in locs if x), j.get("descriptionHtml") or "", j.get("publishedAt"),
                       mode_hint=j.get("workplaceType") or ("Remote" if j.get("isRemote") else ""),
                       employment_hint=j.get("employmentType") or "",
                       salary_text=comp.get("scrapeableCompensationSalarySummary")
                       or comp.get("compensationTierSummary") or ""))
    return None, out


async def fetch_workable(client, board):
    data = await get_json(client, f"https://apply.workable.com/api/v1/widget/accounts/{board}",
                          {"details": "true"})
    out = []
    for j in data.get("jobs", []):
        loc = ", ".join(x for x in [j.get("city"), j.get("state"), j.get("country")] if x)
        out.append(Job("workable", board, str(j.get("shortcode") or j.get("id")), j.get("title", ""),
                       j.get("url") or j.get("shortlink") or j.get("application_url", ""), loc,
                       j.get("description") or "", j.get("published_on") or j.get("created_at"),
                       mode_hint="remote" if j.get("telecommuting") else "",
                       employment_hint=j.get("employment_type") or ""))
    return data.get("name"), out


def _sr_detail(client, board, pid):
    async def run(job: Job):
        d = await get_json(client, f"https://api.smartrecruiters.com/v1/companies/{board}/postings/{pid}")
        secs = (d.get("jobAd") or {}).get("sections") or {}
        parts = []
        for k in ("jobDescription", "qualifications", "additionalInformation"):
            s = secs.get(k) or {}
            if s.get("text"):
                parts.append(f"<h3>{html.escape(s.get('title') or '')}</h3>{s['text']}")
        job.description_html = "".join(parts)
        job.url = d.get("postingUrl") or job.url
    return run


async def fetch_smartrecruiters(client, board):
    out, offset, cname = [], 0, None
    while True:
        data = await get_json(client, f"https://api.smartrecruiters.com/v1/companies/{board}/postings",
                              {"limit": 100, "offset": offset})
        items = data.get("content", [])
        for j in items:
            loc = j.get("location") or {}
            loc_txt = ", ".join(x for x in [loc.get("city"), (loc.get("region") or "").upper(),
                                            (loc.get("country") or "").upper()] if x)
            job = Job("smartrecruiters", board, j["id"], j.get("name", ""),
                      f"https://jobs.smartrecruiters.com/{board}/{j['id']}", loc_txt,
                      posted_at=j.get("releasedDate"), mode_hint="remote" if loc.get("remote") else "",
                      employment_hint=(j.get("typeOfEmployment") or {}).get("label", ""))
            job.detail = _sr_detail(client, board, j["id"])
            cname = cname or (j.get("company") or {}).get("name")
            out.append(job)
        offset += 100
        if not items or offset >= data.get("totalFound", 0):
            break
    return cname, out


async def fetch_recruitee(client, board):
    data = await get_json(client, f"https://{board}.recruitee.com/api/offers/")
    out = []
    for j in data.get("offers", []):
        if j.get("status") not in (None, "published"):
            continue
        loc = j.get("location") or ", ".join(x for x in [j.get("city"), j.get("country")] if x)
        out.append(Job("recruitee", board, str(j["id"]), j.get("title", ""), j.get("careers_url", ""), loc,
                       (j.get("description") or "") + (j.get("requirements") or ""), j.get("published_at"),
                       mode_hint="remote" if j.get("remote") else "",
                       employment_hint=j.get("employment_type_code") or ""))
    comp = data.get("company")
    return (comp.get("name") if isinstance(comp, dict) else None), out


ADAPTERS = {
    "greenhouse": fetch_greenhouse,
    "lever": fetch_lever,
    "ashby": fetch_ashby,
    "workable": fetch_workable,
    "smartrecruiters": fetch_smartrecruiters,
    "recruitee": fetch_recruitee,
}

# --------------------------------------------------------------------------- #
# Supabase (PostgREST)
# --------------------------------------------------------------------------- #
def in_list(values) -> str:
    return "in.(" + ",".join('"' + str(v).replace('"', "") + '"' for v in values) + ")"


class Supa:
    def __init__(self, client: httpx.AsyncClient):
        self.c = client
        self.base = f"{SUPABASE_URL}/rest/v1"
        self.h = {"apikey": SUPABASE_KEY, "Authorization": f"Bearer {SUPABASE_KEY}",
                  "Content-Type": "application/json"}

    async def select(self, table: str, params: dict) -> list[dict]:
        out, offset = [], 0
        while True:
            r = await self.c.get(f"{self.base}/{table}", params=params,
                                 headers={**self.h, "Range-Unit": "items", "Range": f"{offset}-{offset + 999}"})
            if r.status_code >= 300:
                raise RuntimeError(f"select {table} failed {r.status_code}: {r.text[:300]}")
            rows = r.json()
            out += rows
            if len(rows) < 1000:
                return out
            offset += 1000

    async def insert(self, table, rows, on_conflict=None, ret=False):
        params = {"on_conflict": on_conflict} if on_conflict else {}
        prefer = ["return=representation" if ret else "return=minimal"]
        if on_conflict:
            prefer.append("resolution=ignore-duplicates")
        r = await self.c.post(f"{self.base}/{table}", params=params, json=rows,
                              headers={**self.h, "Prefer": ",".join(prefer)})
        if r.status_code >= 300:
            raise RuntimeError(f"insert {table} failed {r.status_code}: {r.text[:300]}")
        return r.json() if ret else None

    async def patch(self, table, params, body):
        r = await self.c.patch(f"{self.base}/{table}", params=params, json=body,
                               headers={**self.h, "Prefer": "return=minimal"})
        if r.status_code >= 300:
            raise RuntimeError(f"patch {table} failed {r.status_code}: {r.text[:300]}")

    async def rpc(self, fn):
        r = await self.c.post(f"{self.base}/rpc/{fn}", json={}, headers=self.h)
        if r.status_code >= 300:
            raise RuntimeError(f"rpc {fn} failed {r.status_code}: {r.text[:300]}")


# --------------------------------------------------------------------------- #
# Sync engine
# --------------------------------------------------------------------------- #
class Engine:
    def __init__(self, http: httpx.AsyncClient, dry: bool, rejected: set):
        self.http, self.db, self.dry = http, Supa(http), dry
        self.companies: dict[str, str] = {}
        self.known: dict[tuple, dict] = {}   # (ats, board) -> {external_id: row}
        self.rejected = rejected             # "ats:external_id" skipped on an earlier run
        self.detail_sem = asyncio.Semaphore(8)

    async def preload(self):
        for r in await self.db.select("companies", {"select": "id,slug", "order": "slug"}):
            self.companies[r["slug"]] = r["id"]
        rows = await self.db.select("jobs", {
            "select": "source,external_id,status,expires_at",
            "source": "in.(" + ",".join(ADAPTERS) + ")", "order": "id",
        })
        for r in rows:
            board = r["external_id"].split(":", 1)[0]
            self.known.setdefault((r["source"], board), {})[r["external_id"]] = r
        log.info("Loaded %d companies, %d existing jobs", len(self.companies), len(rows))

    async def board_name(self, src: Source, hint: Optional[str]) -> str:
        if hint:
            return hint
        if src.ats == "greenhouse":
            try:
                d = await get_json(self.http, f"https://boards-api.greenhouse.io/v1/boards/{src.board}")
                if d.get("name"):
                    return d["name"]
            except Exception:
                pass
        return re.sub(r"[-_.]+", " ", src.board).title()

    async def ensure_company(self, name: str) -> str:
        slug = slugify(name)
        if slug in self.companies:
            return self.companies[slug]
        if self.dry:
            log.info("[dry] would create company %s", name)
            return f"dry-{slug}"
        await self.db.insert("companies", [{"name": name, "slug": slug}], on_conflict="slug")
        rows = await self.db.select("companies", {"select": "id", "slug": f"eq.{slug}"})
        self.companies[slug] = rows[0]["id"]
        log.info("Created company %s", name)
        return self.companies[slug]

    async def _detail(self, j: Job):
        if not j.detail:
            return
        async with self.detail_sem:
            try:
                await j.detail(j)
            except Exception as e:
                log.warning("detail fetch failed for %s/%s: %s", j.board, j.ext, e)

    async def sync_source(self, src: Source) -> Counter:
        stats: Counter = Counter()
        hint, jobs = await ADAPTERS[src.ats](self.http, src.board)
        all_ids = {j.external_id for j in jobs}
        known = self.known.setdefault((src.ats, src.board), {})

        # 1) title + location prefilter (cheap, uses only list data)
        cands = [j for j in jobs if j.title and j.url and INCLUDE_TITLE.search(j.title)
                 and not EXCLUDE_TITLE.search(j.title) and classify_location(j.location)[0] != "non_us"]

        # 2) new jobs
        new = [j for j in cands if j.external_id not in known
               and f"{src.ats}:{j.external_id}" not in self.rejected and is_recent(j)]
        if new:
            name = await self.board_name(src, hint)
            if is_blocked(name, src.board):
                return stats
            company_id = await self.ensure_company(name)
            await asyncio.gather(*(self._detail(j) for j in new))
            rows = []
            for j in new:
                row, why = finalize(j, company_id)
                if row:
                    rows.append(row)
                else:
                    self.rejected.add(f"{src.ats}:{j.external_id}")
                    stats[f"skipped_{why}"] += 1
            if rows:
                if self.dry:
                    for r in rows:
                        log.info("[dry] NEW  %s | %s | %s | %s", name, r["title"], r["work_mode"],
                                 f"{r['city']}, {r['state']}" if r["city"] else "US")
                else:
                    for i in range(0, len(rows), BATCH):
                        await self.db.insert("jobs", rows[i:i + BATCH], on_conflict="source,external_id")
                    for r in rows:
                        known[r["external_id"]] = {"external_id": r["external_id"], "status": "published",
                                                   "expires_at": r["expires_at"]}
                stats["new"] = len(rows)

        # 3) closed: published in DB, no longer on the board (never when the board returned nothing)
        if jobs:
            gone = [e for e, r in known.items() if r["status"] == "published" and e not in all_ids]
            if gone:
                if not self.dry:
                    for i in range(0, len(gone), BATCH):
                        await self.db.patch("jobs", {"source": f"eq.{src.ats}",
                                                     "external_id": in_list(gone[i:i + BATCH])},
                                            {"status": "closed"})
                    for e in gone:
                        known[e]["status"] = "closed"
                stats["closed"] = len(gone)

        # 4) extend expiry of live jobs that are close to expiring (rare: ~once per TTL)
        soon = now() + timedelta(days=14)
        near = [e for e, r in known.items() if r["status"] == "published" and e in all_ids
                and (to_dt(r.get("expires_at")) or now()) < soon]
        if near:
            new_exp = (now() + timedelta(days=JOB_TTL_DAYS)).isoformat()
            if not self.dry:
                for i in range(0, len(near), BATCH):
                    await self.db.patch("jobs", {"source": f"eq.{src.ats}", "status": "eq.published",
                                                 "external_id": in_list(near[i:i + BATCH])},
                                        {"expires_at": new_exp})
                for e in near:
                    known[e]["expires_at"] = new_exp
            stats["extended"] = len(near)
        return stats

    async def run_cycle(self, sources: list[Source]):
        sem = asyncio.Semaphore(CONCURRENCY)
        totals: Counter = Counter()
        errors = 0

        async def one(src: Source):
            nonlocal errors
            async with sem:
                try:
                    st = await self.sync_source(src)
                    totals.update(st)
                    if st:
                        log.info("%-34s %s", src.key, dict(st))
                except httpx.HTTPStatusError as e:
                    if e.response.status_code != 404:   # 404 = board no longer exists
                        errors += 1
                        log.warning("%s failed: %s", src.key, e)
                except Exception as e:
                    errors += 1
                    log.warning("%s failed: %s", src.key, e)

        await asyncio.gather(*(one(s) for s in sources))
        if not self.dry:
            try:
                await self.db.rpc("expire_old_jobs")
            except Exception as e:
                log.warning("expire_old_jobs failed: %s", e)
        log.info("Cycle done: %d boards, %d errors | %s", len(sources), errors, dict(totals) or "no changes")


# --------------------------------------------------------------------------- #
# Boards + CLI
# --------------------------------------------------------------------------- #
def load_json(path):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def load_boards() -> dict:
    """seed_boards.json merged with discovered_boards.json (copy it from GlobalRemoteHQ for volume)."""
    merged: dict = {ats: {} for ats in ADAPTERS}
    seed = load_json(SEED_BOARDS) or {}
    cached = load_json(BOARDS_CACHE) or {}
    cached = cached.get("boards", cached)
    for src in (seed, cached):
        for ats, tokens in src.items():
            if ats in merged and isinstance(tokens, list):
                for t in tokens:
                    merged[ats].setdefault(t.lower(), t)
    return {ats: sorted(v.values(), key=str.lower) for ats, v in merged.items()}


def get_sources(boards: dict, only: Optional[str]) -> list[Source]:
    out = [Source(ats, t) for ats, toks in boards.items() if not only or ats == only
           for t in toks if not is_blocked(t)]
    random.shuffle(out)
    return out


async def monitor(args):
    if not SUPABASE_URL or not SUPABASE_KEY:
        raise SystemExit("Set SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY")
    boards = load_boards()
    sources = get_sources(boards, args.only)
    if not sources:
        raise SystemExit("No boards found. Add tokens to seed_boards.json")
    rejected = set(load_json(REJECT_CACHE) or [])
    limits = httpx.Limits(max_connections=60, max_keepalive_connections=30)
    async with httpx.AsyncClient(timeout=30, follow_redirects=True, limits=limits,
                                 headers={"User-Agent": USER_AGENT}) as http:
        eng = Engine(http, args.dry_run, rejected)
        await eng.preload()
        while True:
            started = time.time()
            log.info("Polling %d boards%s", len(sources), " (dry run)" if args.dry_run else "")
            await eng.run_cycle(sources)
            if not args.dry_run:
                with open(REJECT_CACHE, "w", encoding="utf-8") as f:
                    json.dump(sorted(rejected)[-200000:], f)
            if args.once:
                return
            await asyncio.sleep(max(5, args.interval - (time.time() - started)) + random.uniform(0, 5))


def main():
    p = argparse.ArgumentParser(description="ATS -> Supabase US data jobs monitor")
    p.add_argument("--interval", type=int, default=3 * 3600, help="seconds between cycles (loop mode)")
    p.add_argument("--once", action="store_true", help="single pass then exit")
    p.add_argument("--dry-run", action="store_true", help="log what would change, write nothing")
    p.add_argument("--only", choices=list(ADAPTERS), help="only poll one ATS")
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    try:
        asyncio.run(monitor(args))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()