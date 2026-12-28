import argparse
import asyncio
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import json
import os
from pathlib import Path
import re
import time
from urllib.parse import parse_qsl, quote_plus, urlencode, urljoin, urlparse
import xml.etree.ElementTree as ET
from zoneinfo import ZoneInfo

import httpx
from bs4 import BeautifulSoup
from pydantic import BaseModel

try:
    from google import genai
    from google.genai import types
except ImportError:
    genai = None
    types = None

try:
    UK_TZ = ZoneInfo("Europe/London")
except Exception:
    UK_TZ = timezone.utc

STATE_FILE = Path("digest_state.json")
CUSTOM_FILE = Path("custom_companies.json")
SITE_DIR = Path("site")

PRIMARY_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite")
FALLBACK_MODEL = "gemini-2.5-flash"
BATCH_SIZE = 6
BATCH_PAUSE_SEC = 4.5
BROADCASTER_SCAN_LIMIT = 15

NON_ARTICLE_SLUG_RE = re.compile(
    r"/(?:privacy(?:-policy)?|cookie(?:-policy|s)?|terms(?:-and-conditions|-of-use)?|"
    r"(?:meet-the-|senior-|our-)?team|about(?:-us)?|contact(?:-us)?|"
    r"careers|jobs|accessibility|legal|modern-slavery(?:-statement)?|"
    r"news|press|blog|latest-news|our-news|media-centre|trending|updates)$",
    re.IGNORECASE,
)

NON_ARTICLE_SEGMENT_RE = re.compile(
    r"/(?:category|categories|tag|tags|author|page|wp-content|wp-json|feed|"
    r"productions?|our-work|work|projects?|shows?|programmes?|catalogue|talent|people)(?:/|$)",
    re.IGNORECASE,
)

ASSET_EXT_RE = re.compile(r"\.(?:pdf|jpg|jpeg|png|gif|webp|svg|mp4|mov|zip|xml)$", re.IGNORECASE)

NEWS_HUB_LABELS = {
    "news", "latest news", "our news", "press", "press room",
    "press releases", "media", "media centre", "trending", "updates", "blog",
}
NEWS_HUB_PATH_RE = re.compile(
    r"^/(?:news|latest-news|our-news|press|press-room|press-releases|media|media-centre|trending|updates|blog)/?$",
    re.IGNORECASE,
)

# ---------------------------------------------------------------------------
# TRACK 1: 22 Active Direct Production Company Press Rooms
# ---------------------------------------------------------------------------
DIRECT_SOURCES = [
    {"name": "BBC Studios", "category": "Major Groups", "url": "https://www.bbcstudios.com/news/", "pattern": r"^https://www\.bbcstudios\.com/news/[a-z0-9][a-z0-9-]+$"},
    {"name": "ITV Press Centre", "category": "Major Groups", "url": "https://www.itv.com/presscentre", "pattern": r"^https://www\.itv\.com/presscentre/(?:news|media-releases|press-packs)/[a-z0-9][a-z0-9-]+$"},
    {"name": "Banijay UK (incl. All3Media UK / Kudos / Dragonfly)", "category": "Major Groups", "url": "https://banijayuk.com/news/", "pattern": r"^https://banijayuk\.com/(?!news|press|about|company|category|contact|life-at|privacy)[a-z0-9]+-[a-z0-9-]+$"},
    {"name": "Fremantle UK", "category": "Major Groups", "url": "https://www.fremantle.co.uk/news", "pattern": r"^https://www\.fremantle\.co\.uk/(?:news/|\?p=)[a-zA-Z0-9-]+$"},
    {"name": "Left Bank Pictures", "category": "Scripted Drama & Comedy", "url": "https://www.leftbankpictures.co.uk/news", "pattern": r"^https://www\.leftbankpictures\.co\.uk/news/[a-z0-9][a-z0-9-]+$"},
    {"name": "Two Brothers Pictures", "category": "Scripted Drama & Comedy", "url": "https://www.twobrotherspictures.com/blog", "pattern": r"^https://www\.twobrotherspictures\.com/post/[a-z0-9][a-z0-9-]+$"},
    {"name": "Synchronicity Films", "category": "Scripted Drama & Comedy", "url": "https://www.synchronicityfilms.co.uk/press/", "pattern": r"^https://www\.synchronicityfilms\.co\.uk/(?!press|about|contact|work)[a-z0-9]+-[a-z0-9-]+$"},
    {"name": "Hartswood Films", "category": "Scripted Drama & Comedy", "url": "https://hartswoodfilms.co.uk/news/", "pattern": r"^https://hartswoodfilms\.co\.uk/news/[a-z0-9][a-z0-9-]+$"},
    {"name": "Studio Lambert", "category": "Entertainment, Reality & Unscripted", "url": "https://studiolambert.com/news/", "pattern": r"^https://studiolambert\.com/(?:news/|post/|[a-z0-9]+-[a-z0-9-]+$)(?!news-\d{4})"},
    {"name": "Love Productions", "category": "Entertainment, Reality & Unscripted", "url": "https://www.loveproductions.co.uk/news/", "pattern": r"^https://www\.loveproductions\.co\.uk/news/\d{4}/\d{2}/[a-z0-9-]+$"},
    {"name": "Lime Pictures", "category": "Entertainment, Reality & Unscripted", "url": "https://www.limepictures.com/news/", "pattern": r"^https://www\.limepictures\.com/news/[a-z0-9][a-z0-9-]+$"},
    {"name": "Twofour", "category": "Entertainment, Reality & Unscripted", "url": "https://twofour.co.uk/news/", "pattern": r"^https://twofour\.co\.uk/(?:news/|[a-z0-9]+-[a-z0-9-]+$)(?!our-)"},
    {"name": "Wall to Wall", "category": "Entertainment, Reality & Unscripted", "url": "https://www.walltowall.co.uk/news.aspx", "pattern": r"^https://www\.walltowall\.co\.uk/news[a-z0-9_-]*\.aspx\?.*$"},
    {"name": "IWC Media", "category": "Entertainment, Reality & Unscripted", "url": "https://banijayuk.com/company/iwc-media/", "pattern": r"^https://banijayuk\.com/(?!news|press|about|company|category)[a-z0-9]+-[a-z0-9-]+$"},
    {"name": "Full Fat TV", "category": "Entertainment, Reality & Unscripted", "url": "https://fullfattv.co.uk/news/", "pattern": r"^https://fullfattv\.co\.uk/(?!news|category|about|contact)[a-z0-9]+-[a-z0-9-]+$"},
    {"name": "Raw TV", "category": "Factual, Documentary & Natural History", "url": "https://www.raw.co.uk/news", "pattern": r"^https://www\.raw\.co\.uk/news/[a-z0-9][a-z0-9-]+$"},
    {"name": "Plimsoll Studios", "category": "Factual, Documentary & Natural History", "url": "https://plimsollproductions.com/news/", "pattern": r"^https://plimsollproductions\.com/(?:updates|news)/[a-z0-9][a-z0-9-]+$"},
    {"name": "Silverback Films", "category": "Factual, Documentary & Natural History", "url": "https://silverbackfilms.tv/latest/news/", "pattern": r"^https://silverbackfilms\.tv/(?!latest|about|productions|contact)[a-z0-9]+-[a-z0-9-]+$"},
    {"name": "Nutopia", "category": "Factual, Documentary & Natural History", "url": "https://nutopia.com/news/", "pattern": r"^https://nutopia\.com/news/[a-z0-9][a-z0-9-]+$"},
    {"name": "Two Rivers Media", "category": "Factual, Documentary & Natural History", "url": "https://www.tworiversmedia.co.uk/news", "pattern": r"^https://www\.tworiversmedia\.co\.uk/news/(?!tag|category)\S+$"},
    {"name": "Aardman Animations", "category": "Animation & Kids", "url": "https://www.aardman.com/latest-news/", "pattern": r"^https://(?:www\.)?aardman\.com/latest-news/\d{4}/[a-z]+/[a-z0-9-]+$"},
    {"name": "Blue Zoo", "category": "Animation & Kids", "url": "https://www.blue-zoo.co.uk/blog/", "pattern": r"^https://www\.blue-zoo\.co\.uk/(?:blog|post)/[a-z0-9][a-z0-9-]+$"},
]

# ---------------------------------------------------------------------------
# TRACK 2: Trade RSS Watchlists
# ---------------------------------------------------------------------------
WATCHLIST_GROUPS = [
    {"name": "Watchlist: Groups & Unscripted", "category": "Entertainment, Reality & Unscripted", "companies": ["ITV Studios", "Tinopolis", "Mentorn Media", "Stellify Media", "True North Productions"]},
    {"name": "Watchlist: Scripted Indies (Batch 1)", "category": "Scripted Drama & Comedy", "companies": ["Bad Wolf", "See-Saw Films", "Warp Films", "Moonage Pictures"]},
    {"name": "Watchlist: Scripted Indies (Batch 2)", "category": "Scripted Drama & Comedy", "companies": ["Hat Trick Productions", "Carnival Films", "Baby Cow Productions", "StudioCanal TV UK"]},
    {"name": "Watchlist: Factual & Animation Indies", "category": "Factual, Documentary & Natural History", "companies": ["Plimsoll Productions", "Icon Films", "Nine Lives Media", "Passion Pictures", "CAKE Entertainment"]},
]

# ---------------------------------------------------------------------------
# TRACK 3: UK Broadcaster Press Rooms + Entity Filter
# ---------------------------------------------------------------------------
BROADCASTER_SOURCES = [
    {"name": "BBC Media Centre", "url": "https://www.bbc.co.uk/mediacentre", "pattern": r"^https://www\.bbc\.co\.uk/mediacentre/(?:\d{4}|latestnews/\d{4}|mediapacks)/[a-z0-9][a-z0-9-]+$"},
    {"name": "Channel 4 Press", "url": "https://www.channel4.com/press/news", "pattern": r"^https://www\.channel4\.com/press/news/[a-z0-9][a-z0-9-]+$"},
    {"name": "Sky Group Press", "url": "https://www.skygroup.sky/press", "pattern": r"^https://(?:www\.)?skygroup\.sky/(?:en-gb/)?article/[a-z0-9][a-z0-9-]+$"},
]

BASE_TRACKED_ENTITIES: list[tuple[str, re.Pattern, str]] = [
    (label, re.compile(pat, re.IGNORECASE), cat)
    for label, pat, cat in [
        ("Bad Wolf", r"\bbad wolf\b", "Scripted Drama & Comedy"),
        ("Left Bank Pictures", r"\bleft bank pictures\b|\bleft bank\b", "Scripted Drama & Comedy"),
        ("StudioCanal / Red Production", r"\bred production company\b|\bstudiocanal\b", "Scripted Drama & Comedy"),
        ("See-Saw Films", r"\bsee-saw films\b|\bsee-saw\b", "Scripted Drama & Comedy"),
        ("Warp Films", r"\bwarp films\b", "Scripted Drama & Comedy"),
        ("Hat Trick Productions", r"\bhat trick productions\b|\bhat trick\b", "Scripted Drama & Comedy"),
        ("Carnival Films", r"\bcarnival films\b", "Scripted Drama & Comedy"),
        ("Moonage Pictures", r"\bmoonage pictures\b|\bmoonage\b", "Scripted Drama & Comedy"),
        ("Two Brothers Pictures", r"\btwo brothers pictures\b", "Scripted Drama & Comedy"),
        ("Synchronicity Films", r"\bsynchronicity films\b", "Scripted Drama & Comedy"),
        ("Baby Cow Productions", r"\bbaby cow productions\b|\bbaby cow\b", "Scripted Drama & Comedy"),
        ("Hartswood Films", r"\bhartswood films\b|\bhartswood\b", "Scripted Drama & Comedy"),
        ("Mammoth Screen", r"\bmammoth screen\b", "Scripted Drama & Comedy"),
        ("Kudos", r"\bkudos\b", "Scripted Drama & Comedy"),
        ("Tiger Aspect", r"\btiger aspect\b", "Scripted Drama & Comedy"),
        ("Euston Films", r"\beuston films\b", "Scripted Drama & Comedy"),
        ("Studio Lambert", r"\bstudio lambert\b", "Entertainment, Reality & Unscripted"),
        ("Love Productions", r"\blove productions\b", "Entertainment, Reality & Unscripted"),
        ("Lime Pictures", r"\blime pictures\b", "Entertainment, Reality & Unscripted"),
        ("Twofour", r"\btwofour\b", "Entertainment, Reality & Unscripted"),
        ("Wall to Wall", r"\bwall to wall\b", "Entertainment, Reality & Unscripted"),
        ("IWC Media", r"\biwc media\b", "Entertainment, Reality & Unscripted"),
        ("Stellify Media", r"\bstellify media\b|\bstellify\b", "Entertainment, Reality & Unscripted"),
        ("True North Productions", r"\btrue north productions\b|\btrue north\b", "Entertainment, Reality & Unscripted"),
        ("Full Fat TV", r"\bfull fat tv\b|\bfull fat\b", "Entertainment, Reality & Unscripted"),
        ("Lifted Entertainment", r"\blifted entertainment\b", "Entertainment, Reality & Unscripted"),
        ("Objective Media Group", r"\bobjective media\b", "Entertainment, Reality & Unscripted"),
        ("Shine TV", r"\bshine tv\b|\bshine television\b", "Entertainment, Reality & Unscripted"),
        ("Remarkable Entertainment", r"\bremarkable entertainment\b|\bremarkable television\b|\bremarkable tv\b", "Entertainment, Reality & Unscripted"),
        ("Thames", r"\bthames tv\b|\bthames television\b|\bproduced by thames\b", "Entertainment, Reality & Unscripted"),
        ("Talkback", r"\btalkback\b", "Entertainment, Reality & Unscripted"),
        ("Raw TV", r"\braw tv\b|\bproduced by raw\b", "Factual, Documentary & Natural History"),
        ("Plimsoll Productions", r"\bplimsoll productions\b|\bplimsoll\b", "Factual, Documentary & Natural History"),
        ("Silverback Films", r"\bsilverback films\b", "Factual, Documentary & Natural History"),
        ("Icon Films", r"\bicon films\b", "Factual, Documentary & Natural History"),
        ("Nutopia", r"\bnutopia\b", "Factual, Documentary & Natural History"),
        ("Two Rivers Media", r"\btwo rivers media\b", "Factual, Documentary & Natural History"),
        ("Nine Lives Media", r"\bnine lives media\b", "Factual, Documentary & Natural History"),
        ("Passion Pictures", r"\bpassion pictures\b", "Factual, Documentary & Natural History"),
        ("Lion Television", r"\blion television\b|\blion tv\b", "Factual, Documentary & Natural History"),
        ("Dragonfly", r"\bdragonfly film\b|\bdragonfly tv\b|\bdragonfly television\b", "Factual, Documentary & Natural History"),
        ("Mentorn Media", r"\bmentorn media\b|\bmentorn\b", "Factual, Documentary & Natural History"),
        ("Sunset+Vine", r"\bsunset\+vine\b|\bsunset & vine\b|\bsunset and vine\b", "Factual, Documentary & Natural History"),
        ("Aardman Animations", r"\baardman\b", "Animation & Kids"),
        ("Blue Zoo", r"\bblue zoo\b|\bblue-zoo\b", "Animation & Kids"),
        ("CAKE Entertainment", r"\bcake entertainment\b", "Animation & Kids"),
        ("BBC Studios", r"\bbbc studios\b", "Major Groups"),
        ("ITV Studios", r"\bitv studios\b", "Major Groups"),
        ("All3Media", r"\ball3media\b", "Major Groups"),
        ("Banijay UK", r"\bbanijay\b", "Major Groups"),
        ("Fremantle UK", r"\bfremantle\b", "Major Groups"),
        ("Tinopolis", r"\btinopolis\b", "Major Groups"),
    ]
]

BUILT_IN_NAMES = sorted({label for label, _, _ in BASE_TRACKED_ENTITIES})

HTTP_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-GB,en;q=0.9",
}
TRACKING_PARAMS = {"utm_source", "utm_medium", "utm_campaign", "utm_term", "utm_content", "fbclid", "gclid"}
GENERIC_HEADERS = {"news", "latest news", "our news", "press", "press releases", "blog", "media", "updates"}

# ---------------------------------------------------------------------------
# Original Publication Date & Time Extraction
# ---------------------------------------------------------------------------
MONTH_MAP = {
    "jan": 1, "january": 1, "feb": 2, "february": 2, "mar": 3, "march": 3,
    "apr": 4, "april": 4, "may": 5, "jun": 6, "june": 6, "jul": 7, "july": 7,
    "aug": 8, "august": 8, "sep": 9, "sept": 9, "september": 9,
    "oct": 10, "october": 10, "nov": 11, "november": 11, "dec": 12, "december": 12,
}

INLINE_DATE_PATTERNS = [
    re.compile(r"\b(20[12]\d-\d{2}-\d{2}(?:[T\s]\d{2}:\d{2}(?::\d{2})?(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?)?)\b"),
    re.compile(
        r"\b(\d{1,2}(?:st|nd|rd|th)?\s+"
        r"(?:Jan(?:uary)?|Feb(?:ruary)?|Mar(?:ch)?|Apr(?:il)?|May|Jun(?:e)?|"
        r"Jul(?:y)?|Aug(?:ust)?|Sep(?:t(?:ember)?)?|Oct(?:ober)?|Nov(?:ember)?|Dec(?:ember)?)"
        r",?\s+20[12]\d)\b",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b((?:Jan(?:uary)?|Feb(?:ruary)?|Mar(?:ch)?|Apr(?:il)?|May|Jun(?:e)?|"
        r"Jul(?:y)?|Aug(?:ust)?|Sep(?:t(?:ember)?)?|Oct(?:ober)?|Nov(?:ember)?|Dec(?:ember)?)"
        r"\s+\d{1,2}(?:st|nd|rd|th)?,?\s+20[12]\d)\b",
        re.IGNORECASE,
    ),
    re.compile(r"\b([0-3]?\d[/.-][01]?\d[/.-]20[12]\d)\b"),
]

ARTICLE_LD_TYPES = {"newsarticle", "article", "blogposting", "pressrelease", "report"}
PAGE_LD_TYPES = {"webpage", "itempage"}
SKIP_LD_TYPES = {"imageobject", "videoobject", "organization", "website", "person"}

META_DATE_KEYS = (
    "article:published_time", "og:published_time", "datepublished",
    "publication_date", "publish-date", "parsely-pub-date", "sailthru.date",
    "dc.date.issued", "dcterms.issued", "dcterms.created", "dc.date", "date",
)


def _format_uk_datetime(dt: datetime, has_clock_time: bool) -> tuple[str, str, bool]:
    max_year = datetime.now(timezone.utc).year + 1
    if dt.year < 2018 or dt.year > max_year:
        raise ValueError("Year out of bounds")

    if dt.tzinfo is None:
        dt_uk = dt.replace(tzinfo=UK_TZ)
    else:
        dt_uk = dt.astimezone(UK_TZ)

    show_clock = has_clock_time and (dt_uk.hour != 0 or dt_uk.minute != 0)
    if show_clock:
        tz_label = dt_uk.tzname() or "UK"
        display = f"{dt_uk.day} {dt_uk.strftime('%b %Y, %H:%M')} {tz_label}"
        iso_val = dt_uk.isoformat(timespec="seconds")
    else:
        display = f"{dt_uk.day} {dt_uk.strftime('%b %Y')}"
        iso_val = dt_uk.replace(hour=0, minute=0, second=0, microsecond=0).isoformat(timespec="seconds")
    return display, iso_val, True


def parse_flexible_datetime(raw: str) -> tuple[str, str, bool] | None:
    if not raw:
        return None
    s = re.sub(r"\s+", " ", raw).strip()
    if len(s) < 6 or s.upper() == "N/A":
        return None

    has_clock = bool(re.search(r"(?:T|\s)\d{1,2}:\d{2}", s))

    # 1. ISO 8601
    iso_candidate = s.replace("Z", "+00:00") if s.endswith("Z") else s
    try:
        dt = datetime.fromisoformat(iso_candidate)
        return _format_uk_datetime(dt, has_clock)
    except ValueError:
        pass

    # 2. RFC 2822 (RSS <pubDate>)
    try:
        dt = parsedate_to_datetime(s)
        if dt is not None:
            return _format_uk_datetime(dt, True)
    except Exception:
        pass

    # 3. Human-readable UK / US / numeric dates
    cleaned = re.sub(r"^(?:published|posted|released|updated|date)\s*(?:on|:)?\s*", "", s, flags=re.I)
    cleaned = re.sub(r"^(?:mon|tue|tues|wed|thu|thur|thurs|fri|sat|sun)(?:day)?,?\s+", "", cleaned, flags=re.I)
    cleaned = re.sub(r"\b(\d{1,2})(?:st|nd|rd|th)\b", r"\1", cleaned, flags=re.I)
    cleaned = re.sub(r"\bSept\b", "Sep", cleaned, flags=re.I).strip(" .,|-–—")

    for fmt in (
        "%d %B %Y", "%d %b %Y", "%d %B, %Y", "%d %b, %Y",
        "%B %d, %Y", "%b %d, %Y", "%B %d %Y", "%b %d %Y",
        "%d/%m/%Y", "%d.%m.%Y", "%d-%m-%Y", "%Y/%m/%d",
    ):
        try:
            dt = datetime.strptime(cleaned, fmt)
            return _format_uk_datetime(dt, False)
        except ValueError:
            continue

    return None


def search_inline_date(text: str) -> tuple[str, str, bool] | None:
    if not text:
        return None
    for pat in INLINE_DATE_PATTERNS:
        m = pat.search(text)
        if m:
            parsed = parse_flexible_datetime(m.group(1))
            if parsed:
                return parsed
    return None


def _collect_jsonld_dates(node, tier1: list[str], tier2: list[str]) -> None:
    if isinstance(node, list):
        for item in node:
            _collect_jsonld_dates(item, tier1, tier2)
        return
    if not isinstance(node, dict):
        return

    raw_type = node.get("@type", "")
    types_set = {
        t.lower() for t in (raw_type if isinstance(raw_type, list) else [str(raw_type)]) if isinstance(t, str)
    }

    if not (types_set & SKIP_LD_TYPES):
        date_val = node.get("datePublished") or node.get("dateCreated")
        if isinstance(date_val, str) and date_val.strip():
            if types_set & ARTICLE_LD_TYPES:
                tier1.append(date_val.strip())
            elif (types_set & PAGE_LD_TYPES) or not types_set:
                tier2.append(date_val.strip())

    for val in node.values():
        if isinstance(val, (dict, list)):
            _collect_jsonld_dates(val, tier1, tier2)


def extract_url_date_fallback(url: str) -> tuple[str, str, bool] | None:
    path = urlparse(url).path.lower()
    # Full numeric date in URL path: /2026/12/18/
    m_full = re.search(r"/(20[12]\d)/(0?[1-9]|1[0-2])/(0?[1-9]|[12]\d|3[01])(?:/|-|$)", path)
    if m_full:
        y, mo, d = int(m_full.group(1)), int(m_full.group(2)), int(m_full.group(3))
        try:
            return _format_uk_datetime(datetime(y, mo, d), False)
        except ValueError:
            pass

    # Year + Month name or number in URL path: /2026/december/ or /2026/12/
    m_ym = re.search(
        r"/(20[12]\d)/(0?[1-9]|1[0-2]|jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|"
        r"jul(?:y)?|aug(?:ust)?|sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)(?:/|$)",
        path,
    )
    if m_ym:
        y = int(m_ym.group(1))
        raw_m = m_ym.group(2)
        mo = int(raw_m) if raw_m.isdigit() else MONTH_MAP.get(raw_m, 0)
        if 1 <= mo <= 12 and 2018 <= y <= datetime.now(timezone.utc).year + 1:
            dt = datetime(y, mo, 1, tzinfo=UK_TZ)
            return dt.strftime("%b %Y"), dt.isoformat(timespec="seconds"), False

    return None


def extract_article_published_date(url: str, soup: BeautifulSoup) -> tuple[str, str, bool]:
    # 1. Structured JSON-LD
    tier1_ld: list[str] = []
    tier2_ld: list[str] = []
    for script in soup.find_all("script", attrs={"type": re.compile(r"ld\+json", re.I)}):
        raw_json = script.string or script.get_text()
        if not raw_json:
            continue
        try:
            _collect_jsonld_dates(json.loads(raw_json), tier1_ld, tier2_ld)
        except Exception:
            continue

    for candidate in tier1_ld + tier2_ld:
        parsed = parse_flexible_datetime(candidate)
        if parsed:
            return parsed

    # 2. HTML <meta> tags
    for key in META_DATE_KEYS:
        for attr in ("property", "name", "itemprop"):
            tag = soup.find("meta", attrs={attr: re.compile(rf"^{re.escape(key)}$", re.I)})
            if tag and tag.get("content"):
                parsed = parse_flexible_datetime(tag["content"])
                if parsed:
                    return parsed

    # 3. <time> elements (prefer inside <article> or <main>)
    main_scope = soup.find("article") or soup.find("main") or soup
    for scope in (main_scope, soup):
        for t_tag in scope.find_all("time"):
            for val in (t_tag.get("datetime", ""), t_tag.get_text(" ", strip=True)):
                parsed = parse_flexible_datetime(val) or search_inline_date(val)
                if parsed:
                    return parsed

    # 4. Visible date classes or opening dateline inside main content
    date_class_re = re.compile(r"(?:post|entry|article|press|publish|release|news|meta)[-_]?(?:date|time)|\bdate\b", re.I)
    for el in main_scope.find_all(["span", "div", "p", "small"], attrs={"class": date_class_re})[:10]:
        txt = el.get_text(" ", strip=True)
        if len(txt) <= 90:
            parsed = parse_flexible_datetime(txt) or search_inline_date(txt)
            if parsed:
                return parsed

    opening_text = main_scope.get_text(" ", strip=True)[:700]
    inline_hit = search_inline_date(opening_text)
    if inline_hit:
        return inline_hit

    # 5. URL date fallback
    url_hit = extract_url_date_fallback(url)
    if url_hit:
        return url_hit

    return "", "", False


class BatchDigestItem(BaseModel):
    item_id: int
    is_tv_production_news: bool
    headline: str
    show_title: str
    production_company: str
    broadcaster_or_streamer: str
    deal_stage: str
    key_talent: str
    published_date_hint: str
    summary: str


class BatchDigestResponse(BaseModel):
    items: list[BatchDigestItem]


def load_state() -> dict:
    if STATE_FILE.exists():
        try:
            data = json.loads(STATE_FILE.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                data.setdefault("seen", [])
                data.setdefault("items", [])
                data.setdefault("last_run", "Never")
                return data
        except Exception:
            pass
    return {"seen": [], "items": [], "last_run": "Never"}


def save_state(state: dict) -> None:
    state["seen"] = list(dict.fromkeys(state["seen"]))[-6000:]
    state["items"] = state["items"][:250]
    STATE_FILE.write_text(json.dumps(state, indent=2, ensure_ascii=False), encoding="utf-8")


def load_custom_companies() -> list[dict]:
    if not CUSTOM_FILE.exists():
        CUSTOM_FILE.write_text("[]\n", encoding="utf-8")
        return []
    try:
        data = json.loads(CUSTOM_FILE.read_text(encoding="utf-8"))
        return data if isinstance(data, list) else []
    except Exception:
        return []


def save_custom_companies(companies: list[dict]) -> None:
    CUSTOM_FILE.write_text(json.dumps(companies, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def build_entity_regex(name: str) -> re.Pattern:
    clean = name.strip()
    escaped = re.escape(clean)
    if len(clean.split()) == 1 and len(clean) <= 8:
        variants = {escaped, re.escape(clean.upper()), re.escape(clean.title())}
        return re.compile(r"\b(?:" + "|".join(variants) + r")\b")
    return re.compile(rf"\b{escaped}\b", re.IGNORECASE)


def get_all_tracked_entities(custom_list: list[dict]) -> list[tuple[str, re.Pattern, str]]:
    custom_entities = [
        (c["name"], build_entity_regex(c["name"]), c.get("category", "Scripted Drama & Comedy"))
        for c in custom_list if c.get("name")
    ]
    return custom_entities + BASE_TRACKED_ENTITIES


def get_custom_watchlist_groups(custom_list: list[dict]) -> list[dict]:
    by_cat: dict[str, list[str]] = {}
    for c in custom_list:
        if c.get("name") and not c.get("direct_active"):
            by_cat.setdefault(c.get("category", "Scripted Drama & Comedy"), []).append(c["name"])
    groups: list[dict] = []
    for cat, names in by_cat.items():
        for i in range(0, len(names), 4):
            chunk = names[i : i + 4]
            groups.append({
                "name": f"Custom Watchlist ({', '.join(chunk[:2])}{'...' if len(chunk) > 2 else ''})",
                "category": cat,
                "companies": chunk,
            })
    return groups


def normalize_url(base_url: str, href: str) -> str:
    full = urljoin(base_url, href).split("#")[0]
    parsed = urlparse(full)
    kept_qs = [(k, v) for k, v in parse_qsl(parsed.query) if k.lower() not in TRACKING_PARAMS]
    rebuilt = f"{parsed.scheme}://{parsed.netloc}{parsed.path.rstrip('/')}"
    if kept_qs:
        rebuilt += "?" + urlencode(kept_qs)
    return rebuilt


def same_domain(url_a: str, url_b: str) -> bool:
    host_a = urlparse(url_a).netloc.lower().removeprefix("www.")
    host_b = urlparse(url_b).netloc.lower().removeprefix("www.")
    return bool(host_a) and host_a == host_b


def extract_smart_article_links(hub_url: str, html_text: str) -> list[str]:
    soup = BeautifulSoup(html_text, "html.parser")
    for tag in soup(["script", "style", "nav", "footer", "aside", "form"]):
        tag.decompose()
    links = soup.find_all("a", href=True) or BeautifulSoup(html_text, "html.parser").find_all("a", href=True)

    norm_hub = normalize_url(hub_url, hub_url)
    hub_path = urlparse(norm_hub).path.rstrip("/")
    is_dedicated_hub = bool(hub_path)

    found: list[str] = []
    for a_tag in links:
        href = a_tag["href"].strip()
        if not href or href.startswith(("mailto:", "tel:", "javascript:")):
            continue
        clean = normalize_url(hub_url, href)
        if clean == norm_hub or not same_domain(hub_url, clean):
            continue
        path = urlparse(clean).path
        if not path or path == "/":
            continue
        if ASSET_EXT_RE.search(path) or NON_ARTICLE_SLUG_RE.search(path) or NON_ARTICLE_SEGMENT_RE.search(path):
            continue

        looks_dated = bool(re.search(r"/202\d/(?:\d{1,2}|[a-z]{3,9})/[a-z0-9][a-z0-9-]+", path, re.I))
        looks_news_subpath = bool(re.search(r"/(?:news|press|press-releases|media-releases|post|posts|blog|updates|articles?|latest-news|stories)/[a-z0-9][a-z0-9-]+", path, re.I))
        looks_under_hub = is_dedicated_hub and path.lower().startswith(hub_path.lower() + "/") and len(path) > len(hub_path) + 4
        looks_query_post = bool(re.search(r"(?:news.*\.aspx|\?p=\d+)", clean, re.I))
        looks_root_press_slug = is_dedicated_hub and bool(re.match(r"^/[a-z0-9]+(?:-[a-z0-9]+){2,}$", path, re.I))

        if (looks_dated or looks_news_subpath or looks_under_hub or looks_query_post or looks_root_press_slug) and clean not in found:
            found.append(clean)
    return found


async def probe_company_website(client: httpx.AsyncClient, raw_url: str) -> dict:
    url = (raw_url or "").strip()
    if not url:
        return {"direct_active": False, "hub_url": "", "links": [], "note": "Tracking via BBC/C4/Sky Press + UK Trade RSS"}
    if not url.startswith(("http://", "https://")):
        url = "https://" + url
    try:
        resp = await client.get(url)
        if resp.status_code >= 400:
            return {"direct_active": False, "hub_url": url, "links": [], "note": f"HTTP {resp.status_code} — switched to Broadcaster + RSS tracking"}
    except Exception:
        return {"direct_active": False, "hub_url": url, "links": [], "note": "Site unreachable — switched to Broadcaster + RSS tracking"}

    final_url = str(resp.url)
    parsed = urlparse(final_url)
    direct_links = extract_smart_article_links(final_url, resp.text)

    if parsed.path.strip("/") == "" and len(direct_links) < 2:
        soup = BeautifulSoup(resp.text, "html.parser")
        candidate_hubs: list[str] = []
        for a_tag in soup.find_all("a", href=True):
            full = normalize_url(final_url, a_tag["href"])
            if same_domain(final_url, full):
                label = a_tag.get_text(" ", strip=True).lower()
                if label in NEWS_HUB_LABELS or NEWS_HUB_PATH_RE.match(urlparse(full).path):
                    if full not in candidate_hubs:
                        candidate_hubs.append(full)
        base_origin = f"{parsed.scheme}://{parsed.netloc}"
        for fb_path in ("/news/", "/press/", "/latest-news/"):
            fb = normalize_url(base_origin, fb_path)
            if fb not in candidate_hubs:
                candidate_hubs.append(fb)
        for hub in candidate_hubs[:4]:
            try:
                h_resp = await client.get(hub)
                if h_resp.status_code < 400:
                    h_links = extract_smart_article_links(str(h_resp.url), h_resp.text)
                    if len(h_links) >= 2:
                        return {"direct_active": True, "hub_url": str(h_resp.url), "links": h_links, "note": f"Auto-detected press room ({len(h_links)} articles)"}
            except Exception:
                continue

    if len(direct_links) >= 2:
        return {"direct_active": True, "hub_url": final_url, "links": direct_links, "note": f"Direct press feed active ({len(direct_links)} articles)"}
    return {"direct_active": False, "hub_url": final_url, "links": [], "note": "Brochure site — tracking via Broadcaster Press + Trade RSS"}


async def discover_direct_links(client: httpx.AsyncClient, source: dict) -> list[str]:
    resp = await client.get(source["url"])
    resp.raise_for_status()
    if source.get("smart_mode"):
        return extract_smart_article_links(source["url"], resp.text)
    soup = BeautifulSoup(resp.text, "html.parser")
    found: list[str] = []
    for a_tag in soup.find_all("a", href=True):
        clean = normalize_url(source["url"], a_tag["href"])
        if NON_ARTICLE_SLUG_RE.search(urlparse(clean).path):
            continue
        if re.match(source["pattern"], clean) and clean not in found:
            found.append(clean)
    return found


async def fetch_article_text(client: httpx.AsyncClient, url: str) -> tuple[str, str, str, str, bool]:
    resp = await client.get(url)
    resp.raise_for_status()
    soup = BeautifulSoup(resp.text, "html.parser")

    # Extract original publication timestamp BEFORE stripping <script> and <header> tags
    pub_display, pub_iso, pub_exact = extract_article_published_date(str(resp.url), soup)

    og = soup.find("meta", property="og:title")
    og_title = og["content"].strip() if (og and og.get("content")) else ""
    h1 = soup.find("h1")
    h1_text = h1.get_text(" ", strip=True) if h1 else ""

    if h1_text and h1_text.lower() not in GENERIC_HEADERS and len(h1_text) > 10:
        title = h1_text
    elif og_title:
        title = re.split(r"\s+[|\-–]\s+", og_title)[0].strip() or og_title
    else:
        title = soup.title.get_text(strip=True) if soup.title else url

    for tag in soup(["script", "style", "nav", "footer", "header", "aside", "form"]):
        tag.decompose()
    container = soup.find("article") or soup.find("main") or soup.body
    paragraphs = [
        p.get_text(" ", strip=True)
        for p in (container.find_all("p") if container else [])
        if len(p.get_text(strip=True)) > 35
    ]
    return title, "\n\n".join(paragraphs)[:3500], pub_display, pub_iso, pub_exact


async def fetch_watchlist_rss(
    client: httpx.AsyncClient, group: dict, rss_date_lookup: dict[str, tuple[str, str]]
) -> list[dict]:
    quoted = " OR ".join(f'"{c}"' for c in group["companies"])
    query = f'({quoted}) (TV OR series OR commission OR BBC OR ITV OR "Channel 4" OR Sky OR Netflix) when:7d'
    rss_url = f"https://news.google.com/rss/search?q={quote_plus(query)}&hl=en-GB&gl=GB&ceid=GB:en"
    resp = await client.get(rss_url)
    resp.raise_for_status()
    root = ET.fromstring(resp.text)
    items: list[dict] = []
    for item_el in root.findall("./channel/item"):
        title = (item_el.findtext("title") or "").strip()
        link = (item_el.findtext("link") or "").strip()
        pub_source = (item_el.findtext("source") or "Trade Press").strip()
        raw_pub = (item_el.findtext("pubDate") or "").strip()
        parsed_pub = parse_flexible_datetime(raw_pub)
        pub_display = parsed_pub[0] if parsed_pub else ""
        pub_iso = parsed_pub[1] if parsed_pub else ""
        pub_exact = bool(parsed_pub and parsed_pub[2])

        if link and pub_display:
            rss_date_lookup[link] = (pub_display, pub_iso)

        clean_desc = BeautifulSoup(item_el.findtext("description") or "", "html.parser").get_text(" ", strip=True)
        if title and link:
            items.append({
                "url": link, "title": title,
                "text": f"Published via {pub_source}. {clean_desc}",
                "source": f"{group['name']} ({pub_source})",
                "category": group["category"], "hint": "",
                "pub_display": pub_display, "pub_iso": pub_iso, "pub_exact": pub_exact,
            })
    return items


def match_tracked_entities(title: str, text: str, entities: list[tuple[str, re.Pattern, str]]) -> tuple[list[str], str | None]:
    combined = f"{title}\n{text}"
    matched: list[str] = []
    primary_cat: str | None = None
    for name, regex, category in entities:
        if regex.search(combined):
            matched.append(name)
            if primary_cat is None:
                primary_cat = category
    return matched, primary_cat


def extract_batch_with_ai(ai_client, batch: list[dict]) -> dict[int, BatchDigestItem]:
    if ai_client is None:
        return {
            idx: BatchDigestItem(
                item_id=idx, is_tv_production_news=True, headline=c["title"],
                show_title="Add GEMINI_API_KEY in GitHub Secrets for AI extraction",
                production_company=c.get("hint") or c["source"],
                broadcaster_or_streamer="N/A", deal_stage="Raw Scrape", key_talent="N/A",
                published_date_hint="N/A",
                summary=(c["text"].split("\n\n")[0][:220] + "...") if c["text"] else "Headline captured.",
            )
            for idx, c in enumerate(batch)
        }

    blocks = []
    for idx, c in enumerate(batch):
        hint_txt = f"Matched Producer Hint: {c['hint']}\n" if c.get("hint") else ""
        date_txt = f"Detected Page Date: {c['pub_display']}\n" if c.get("pub_display") else ""
        blocks.append(
            f"=== ITEM {idx} ===\nSource: {c['source']}\n{hint_txt}{date_txt}"
            f"Headline: {c['title']}\nContent:\n{c['text'][:2200]}"
        )

    prompt = (
        "Extract UK TV production briefing facts for each numbered item below. "
        "Return one entry per item_id. Use 'N/A' for unknown fields. "
        "For published_date_hint, return the press release publication date as YYYY-MM-DD "
        "ONLY if explicitly stated in the dateline/text (do not confuse future show air dates "
        "with the press release publication date); otherwise return 'N/A'. "
        "Set is_tv_production_news to false if an item is a static company bio/team/privacy page, "
        "live stand-up tour or theatre ticket ad, unrelated corporate finance, sports schedule, "
        "broadband product, or off-topic news.\n\n" + "\n\n".join(blocks)
    )
    cfg = types.GenerateContentConfig(response_mime_type="application/json", response_schema=BatchDigestResponse)

    model_to_use = PRIMARY_MODEL
    for attempt in range(3):
        try:
            resp = ai_client.models.generate_content(model=model_to_use, contents=prompt, config=cfg)
            parsed = BatchDigestResponse.model_validate_json(resp.text)
            return {it.item_id: it for it in parsed.items}
        except Exception as exc:
            err = str(exc)
            if ("429" in err or "RESOURCE_EXHAUSTED" in err) and attempt < 2:
                print("  [Rate Limit] Pausing 15s for free-tier window to reset...")
                time.sleep(15)
                continue
            if ("404" in err or "NOT_FOUND" in err) and model_to_use != FALLBACK_MODEL:
                model_to_use = FALLBACK_MODEL
                continue
            raise


PAGE_TEMPLATE = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="robots" content="noindex, nofollow">
<title>UK TV Production Press Digest</title>
<style>
  :root { --bg:#f8fafc; --card:#ffffff; --border:#e2e8f0; --text:#0f172a; --muted:#475569; --accent:#0284c7; }
  body { font-family: system-ui, -apple-system, sans-serif; background: var(--bg); color: var(--text); margin: 0; padding: 1.25rem; }
  .wrap { max-width: 980px; margin: 0 auto; }
  .topbar, .drawer { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 1.1rem 1.25rem; margin-bottom: 1rem; box-shadow: 0 1px 2px rgba(0,0,0,0.03); }
  .title-row { display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 0.75rem; }
  h1 { font-size: 1.35rem; margin: 0; }
  .controls { display: flex; gap: 0.6rem; flex-wrap: wrap; align-items: center; margin-top: 0.9rem; }
  button, select, input, textarea { font: inherit; font-size: 0.88rem; border-radius: 6px; }
  button { cursor: pointer; border: 1px solid var(--border); background: #fff; padding: 0.5rem 0.9rem; font-weight: 600; }
  button.primary { background: var(--accent); color: #fff; border-color: var(--accent); }
  button.dark { background: #0f172a; color: #fff; border-color: #0f172a; }
  button:disabled { opacity: 0.55; cursor: not-allowed; }
  select, input, textarea { border: 1px solid var(--border); padding: 0.48rem 0.7rem; box-sizing: border-box; }
  .status-bar { margin-top: 0.85rem; padding: 0.6rem 0.85rem; border-radius: 6px; background: #f1f5f9; font-size: 0.85rem; color: var(--muted); }
  .tabs { display: flex; gap: 0.5rem; margin-bottom: 0.85rem; border-bottom: 1px solid var(--border); padding-bottom: 0.6rem; flex-wrap: wrap; }
  .form-row { display: flex; gap: 0.6rem; flex-wrap: wrap; align-items: center; margin-bottom: 0.65rem; }
  .comp-list { margin-top: 0.9rem; border-top: 1px solid var(--border); padding-top: 0.75rem; }
  .comp-item { display: flex; justify-content: space-between; align-items: center; gap: 0.75rem; padding: 0.55rem 0.7rem; border: 1px solid var(--border); border-radius: 6px; margin-bottom: 0.45rem; background: #f8fafc; font-size: 0.84rem; }
  .mode-direct { background: #dcfce7; color: #166534; font-weight: 600; padding: 0.12rem 0.45rem; border-radius: 4px; font-size: 0.76rem; }
  .mode-watch { background: #fef3c7; color: #92400e; font-weight: 600; padding: 0.12rem 0.45rem; border-radius: 4px; font-size: 0.76rem; }
  .filters { display: flex; gap: 0.5rem; flex-wrap: wrap; margin: 1rem 0 0.6rem; align-items: center; }
  .sub-filters { display: flex; gap: 0.6rem; flex-wrap: wrap; margin: 0 0 1rem; align-items: center; }
  .pill { padding: 0.35rem 0.75rem; border-radius: 999px; font-size: 0.82rem; font-weight: 500; }
  .pill.active { background: #0f172a; color: #fff; border-color: #0f172a; }
  .card { background: var(--card); border: 1px solid var(--border); border-radius: 8px; padding: 1.1rem; margin-bottom: 0.85rem; }
  .meta { font-size: 0.8rem; color: var(--muted); display: flex; gap: 0.55rem; align-items: center; flex-wrap: wrap; }
  .badge { background: #e0f2fe; color: #0369a1; font-weight: 600; padding: 0.15rem 0.5rem; border-radius: 4px; }
  .pub-tag { background: #ecfdf5; color: #065f46; font-weight: 600; padding: 0.15rem 0.55rem; border-radius: 4px; border: 1px solid #a7f3d0; }
  .pub-tag.unlisted { background: #f8fafc; color: #64748b; border-color: #cbd5e1; font-weight: 500; }
  .cat-tag { background: #f1f5f9; color: #334155; padding: 0.15rem 0.5rem; border-radius: 4px; }
  .scan-note { margin-left: auto; font-size: 0.77rem; color: #64748b; }
  .card h3 { margin: 0.45rem 0; font-size: 1.06rem; }
  .card h3 a { color: var(--text); text-decoration: none; }
  .card h3 a:hover { color: var(--accent); text-decoration: underline; }
  .summary { font-size: 0.93rem; color: #334155; line-height: 1.5; margin: 0.45rem 0 0.75rem; }
  .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 0.35rem 1rem; font-size: 0.82rem; background: #f8fafc; border: 1px solid var(--border); padding: 0.65rem; border-radius: 6px; }
</style>
</head>
<body>
<div class="wrap">
  <div class="topbar">
    <div class="title-row">
      <h1>UK TV Production Press Digest</h1>
      <span id="dbStats" style="font-size:0.83rem;color:#475569;"></span>
    </div>
    <div class="controls">
      <button id="scanBtn" class="primary" onclick="triggerCloudAction('scan')">Scan New Releases</button>
      <label style="font-size:0.84rem;color:#475569;">Max per source:
        <select id="maxSel"><option value="2">2 (Quick)</option><option value="5" selected>5 (Daily)</option><option value="10">10 (Deep)</option></select>
      </label>
      <button id="seedBtn" onclick="triggerCloudAction('seed')">Baseline Archive (Seed)</button>
      <button id="manageBtn" class="dark" onclick="toggleDrawer()">+ Add / Manage Companies</button>
      <button onclick="triggerCloudAction('clear')" style="margin-left:auto;color:#64748b;">Clear Feed</button>
    </div>
    <div class="status-bar" id="statusTxt"></div>
  </div>

  <div class="drawer" id="companyDrawer" style="display:none;">
    <div class="form-row" style="background:#f1f5f9;padding:0.65rem 0.8rem;border-radius:6px;margin-bottom:0.9rem;">
      <span id="patBadge" style="font-size:0.82rem;font-weight:600;"></span>
      <input type="password" id="patInput" placeholder="Paste GitHub Fine-Grained Token (github_pat_...) to unlock buttons" style="flex:1;min-width:240px;">
      <button onclick="savePat()">Save Token</button>
      <button onclick="clearPat()" style="font-size:0.78rem;color:#64748b;">Forget</button>
    </div>

    <div class="tabs">
      <button id="tabSingleBtn" class="dark" onclick="switchAddTab('single')">Quick Add (1 Company)</button>
      <button id="tabBulkBtn" onclick="switchAddTab('bulk')">Bulk Paste List</button>
    </div>

    <div id="singleAddPane">
      <div class="form-row">
        <input type="text" id="compName" placeholder="Company name (e.g. Avalon or SISTER)" style="flex:1.2;min-width:200px;">
        <select id="compCat" style="flex:1;min-width:210px;">
          <option value="Scripted Drama & Comedy">Scripted Drama & Comedy</option>
          <option value="Entertainment, Reality & Unscripted">Entertainment, Reality & Unscripted</option>
          <option value="Factual, Documentary & Natural History">Factual, Documentary & Natural History</option>
          <option value="Animation & Kids">Animation & Kids</option>
          <option value="Major Groups">Major Groups</option>
        </select>
        <input type="text" id="compUrl" placeholder="Website or /news URL (optional — e.g. avalonuk.com)" style="flex:1.4;min-width:220px;">
        <button id="addSingleBtn" class="primary" onclick="addSingleCompany()">Add Company</button>
      </div>
      <label style="font-size:0.81rem;color:#475569;"><input type="checkbox" id="autoSeedSingle" checked> Baseline existing archive posts on this site automatically</label>
    </div>

    <div id="bulkAddPane" style="display:none;">
      <textarea id="bulkText" rows="5" style="width:100%;margin-bottom:0.6rem;" placeholder="- Avalon – Entertainment & comedy - https://avalonuk.com&#10;- SISTER&#10;- Clerkenwell Films&#10;- Element Pictures | elementpictures.ie/trending"></textarea>
      <div class="form-row">
        <select id="bulkCat">
          <option value="Scripted Drama & Comedy">Scripted Drama & Comedy</option>
          <option value="Entertainment, Reality & Unscripted">Entertainment, Reality & Unscripted</option>
          <option value="Factual, Documentary & Natural History">Factual, Documentary & Natural History</option>
          <option value="Animation & Kids">Animation & Kids</option>
          <option value="Major Groups">Major Groups</option>
        </select>
        <label style="font-size:0.82rem;color:#475569;"><input type="checkbox" id="autoSeedBulk" checked> Baseline existing archive posts</label>
        <button id="addBulkBtn" class="primary" style="margin-left:auto;" onclick="addBulkCompanies()">Add All Pasted Companies</button>
      </div>
    </div>

    <div class="comp-list">
      <div style="font-weight:600;font-size:0.88rem;margin-bottom:0.5rem;" id="customCountHdr"></div>
      <div id="customCompContainer"></div>
      <details style="margin-top:0.75rem;font-size:0.8rem;color:#475569;">
        <summary>View 38 built-in companies & sub-labels tracked automatically</summary>
        <p id="builtInList" style="line-height:1.6;margin:0.5rem 0 0;"></p>
      </details>
    </div>
  </div>

  <div class="filters">
    <button class="pill active" onclick="setCat('ALL', this)">All Categories</button>
    <button class="pill" onclick="setCat('Major Groups', this)">Major Groups</button>
    <button class="pill" onclick="setCat('Scripted Drama & Comedy', this)">Scripted</button>
    <button class="pill" onclick="setCat('Entertainment, Reality & Unscripted', this)">Unscripted</button>
    <button class="pill" onclick="setCat('Factual, Documentary & Natural History', this)">Factual</button>
    <button class="pill" onclick="setCat('Animation & Kids', this)">Animation & Kids</button>
  </div>

  <div class="sub-filters">
    <select id="dateWindowSel" onchange="renderItems()" style="font-size:0.83rem;">
      <option value="ALL">All Release Dates</option>
      <option value="24">Released Last 24 Hours</option>
      <option value="168">Released Last 7 Days</option>
      <option value="720">Released Last 30 Days</option>
    </select>
    <select id="sortSel" onchange="renderItems()" style="font-size:0.83rem;">
      <option value="published">Sort: Newest Release First</option>
      <option value="scanned">Sort: Recently Scanned First</option>
    </select>
    <input type="search" id="searchBox" placeholder="Filter by show, producer, network..." oninput="renderItems()" style="margin-left:auto;min-width:230px;flex:1;max-width:340px;">
  </div>

  <div id="feed"></div>
</div>

<script id="digest-data" type="application/json">__DIGEST_JSON__</script>
<script>
const DATA = JSON.parse(document.getElementById('digest-data').textContent);
let activeCat = 'ALL';
let customCompanies = DATA.custom_companies || [];

function getRepoSlug() {
  if (DATA.repo_slug) return DATA.repo_slug;
  const host = window.location.hostname;
  const parts = window.location.pathname.split('/').filter(Boolean);
  if (host.endsWith('.github.io') && parts.length) {
    return `${host.split('.')[0]}/${parts[0]}`;
  }
  return '';
}

function esc(s) {
  const d = document.createElement('div');
  d.textContent = s || '';
  return d.innerHTML;
}

function toBase64Utf8(str) {
  const bytes = new TextEncoder().encode(str);
  let bin = '';
  for (const b of bytes) bin += String.fromCharCode(b);
  return btoa(bin);
}

function fromBase64Utf8(b64) {
  const bin = atob(b64.replace(/\s/g, ''));
  const bytes = Uint8Array.from(bin, c => c.charCodeAt(0));
  return new TextDecoder().decode(bytes);
}

function getPat() { return localStorage.getItem('tv_digest_gh_pat') || ''; }
function savePat() {
  const v = document.getElementById('patInput').value.trim();
  if (!v) return;
  localStorage.setItem('tv_digest_gh_pat', v);
  document.getElementById('patInput').value = '';
  refreshHeader();
}
function clearPat() {
  localStorage.removeItem('tv_digest_gh_pat');
  refreshHeader();
}

function toggleDrawer() {
  const el = document.getElementById('companyDrawer');
  el.style.display = el.style.display === 'none' ? 'block' : 'none';
}

function switchAddTab(mode) {
  const single = mode === 'single';
  document.getElementById('singleAddPane').style.display = single ? 'block' : 'none';
  document.getElementById('bulkAddPane').style.display = single ? 'none' : 'block';
  document.getElementById('tabSingleBtn').className = single ? 'dark' : '';
  document.getElementById('tabBulkBtn').className = single ? '' : 'dark';
}

function setStatus(msg) { document.getElementById('statusTxt').textContent = msg; }

function refreshHeader() {
  const totalTracked = 38 + customCompanies.length;
  document.getElementById('dbStats').textContent =
    `${totalTracked} companies tracked · ${DATA.items.length} card(s) · ${DATA.seen_count} URLs baselined`;
  document.getElementById('manageBtn').textContent = `+ Add / Manage Companies (${totalTracked})`;
  document.getElementById('patBadge').textContent = getPat()
    ? 'Browser Controls: Unlocked ✓'
    : 'Browser Controls: Locked (paste token once)';
  setStatus(`Last scan: ${DATA.last_run} · Cards show original press release date & sort newest-release-first.`);
}

function renderCustomCompanies() {
  document.getElementById('customCountHdr').textContent = `Your Added Companies (${customCompanies.length})`;
  const box = document.getElementById('customCompContainer');
  if (!customCompanies.length) {
    box.innerHTML = '<div style="font-size:0.83rem;color:#64748b;">No custom companies added yet.</div>';
    return;
  }
  box.innerHTML = customCompanies.map(c => {
    const badge = c.probed === false
      ? `<span class="mode-watch">Probing site...</span>`
      : (c.direct_active ? `<span class="mode-direct">Direct Press Room</span>` : `<span class="mode-watch">Broadcaster + Trade RSS</span>`);
    const link = c.hub_url ? ` · <a href="${esc(c.hub_url)}" target="_blank" rel="noopener" style="color:#0284c7;">${esc(c.hub_url)}</a>` : '';
    return `<div class="comp-item">
      <div><strong>${esc(c.name)}</strong> <span class="cat-tag">${esc(c.category)}</span> ${badge}
      <div style="color:#64748b;font-size:0.78rem;margin-top:0.2rem;">${esc(c.note || '')}${link}</div></div>
      <button onclick="removeCompany('${esc(c.id)}')" style="padding:0.3rem 0.6rem;font-size:0.78rem;color:#b91c1c;">Remove</button>
    </div>`;
  }).join('');
}

function setCat(cat, btn) {
  activeCat = cat;
  document.querySelectorAll('.pill').forEach(b => b.classList.remove('active'));
  btn.classList.add('active');
  renderItems();
}

function renderItems() {
  const q = document.getElementById('searchBox').value.toLowerCase().trim();
  const winVal = document.getElementById('dateWindowSel').value;
  const sortMode = document.getElementById('sortSel').value;
  const nowMs = Date.now();

  let filtered = (DATA.items || []).filter(it => {
    if (activeCat !== 'ALL' && it.category !== activeCat) return false;
    if (winVal !== 'ALL') {
      const ts = it.published_iso ? Date.parse(it.published_iso) : NaN;
      if (Number.isNaN(ts)) return false;
      const ageHours = (nowMs - ts) / 3600000;
      if (ageHours > parseInt(winVal, 10)) return false;
    }
    if (!q) return true;
    return [it.headline, it.show_title, it.production_company, it.broadcaster_or_streamer, it.summary, it.source, it.published_at]
      .join(' ').toLowerCase().includes(q);
  });

  filtered = [...filtered].sort((a, b) => {
    if (sortMode === 'published') {
      const ta = a.published_iso ? Date.parse(a.published_iso) : -Infinity;
      const tb = b.published_iso ? Date.parse(b.published_iso) : -Infinity;
      if (tb !== ta) return tb - ta;
    }
    const fa = a.found_iso ? Date.parse(a.found_iso) : 0;
    const fb = b.found_iso ? Date.parse(b.found_iso) : 0;
    return fb - fa;
  });

  const feed = document.getElementById('feed');
  if (!filtered.length) {
    feed.innerHTML = '<div class="card" style="color:#475569;">No matching cards for this filter.</div>';
    return;
  }
  feed.innerHTML = filtered.map(it => {
    const pubLabel = it.published_at || 'Date unlisted';
    const isUnlisted = pubLabel === 'Date unlisted' || pubLabel.startsWith('Recent');
    const pubClass = isUnlisted ? 'pub-tag unlisted' : 'pub-tag';
    const pubPrefix = isUnlisted ? '' : 'Released ';
    return `
    <div class="card">
      <div class="meta">
        <span class="badge">${esc(it.deal_stage)}</span>
        <span class="${pubClass}">${pubPrefix}${esc(pubLabel)}</span>
        <span class="cat-tag">${esc(it.category)}</span>
        <span class="scan-note">Via <strong>${esc(it.source)}</strong> · Scanned ${esc(it.found_at)}</span>
      </div>
      <h3><a href="${esc(it.url)}" target="_blank" rel="noopener">${esc(it.headline)}</a></h3>
      <p class="summary">${esc(it.summary)}</p>
      <div class="grid">
        <div><strong>Show:</strong> ${esc(it.show_title)}</div>
        <div><strong>Producer:</strong> ${esc(it.production_company)}</div>
        <div><strong>Broadcaster/Streamer:</strong> ${esc(it.broadcaster_or_streamer)}</div>
        <div><strong>Key Talent:</strong> ${esc(it.key_talent)}</div>
      </div>
    </div>`;
  }).join('');
}

function requirePat() {
  const pat = getPat();
  if (!pat) {
    document.getElementById('companyDrawer').style.display = 'block';
    document.getElementById('patInput').focus();
    setStatus('Paste your fine-grained GitHub token in the box below to run actions from the browser.');
    return null;
  }
  return pat;
}

async function ghFetch(path, opts = {}) {
  const pat = requirePat();
  if (!pat) throw new Error('Missing token');
  const slug = getRepoSlug();
  const res = await fetch(`https://api.github.com/repos/${slug}${path}`, {
    ...opts,
    headers: {
      'Authorization': `Bearer ${pat}`,
      'Accept': 'application/vnd.github+json',
      'Content-Type': 'application/json',
      ...(opts.headers || {}),
    },
  });
  if (!res.ok) {
    const txt = await res.text();
    throw new Error(`GitHub API ${res.status}: ${txt.slice(0, 140)}`);
  }
  return res.status === 204 ? null : res.json();
}

async function triggerCloudAction(mode) {
  if (!requirePat()) return;
  const maxVal = document.getElementById('maxSel').value;
  document.getElementById('scanBtn').disabled = true;
  document.getElementById('seedBtn').disabled = true;
  setStatus(`Starting cloud '${mode}' job on GitHub Actions — typically takes 60 to 90 seconds...`);
  try {
    await ghFetch('/actions/workflows/digest.yml/dispatches', {
      method: 'POST',
      body: JSON.stringify({ ref: 'main', inputs: { mode, max_per_source: maxVal } }),
    });
    await pollUntilRunCompletes();
  } catch (e) {
    setStatus(`Error: ${e.message}`);
    document.getElementById('scanBtn').disabled = false;
    document.getElementById('seedBtn').disabled = false;
  }
}

async function pollUntilRunCompletes() {
  await new Promise(r => setTimeout(r, 7000));
  for (let i = 0; i < 22; i++) {
    try {
      const runs = await ghFetch('/actions/runs?per_page=1');
      const latest = runs && runs.workflow_runs && runs.workflow_runs[0];
      if (latest) {
        if (latest.status === 'completed') {
          setStatus('Cloud update finished! Reloading fresh page...');
          await new Promise(r => setTimeout(r, 4000));
          window.location.href = window.location.pathname + '?v=' + Date.now();
          return;
        }
        setStatus(`GitHub Actions status: ${latest.status} (checking every 8s)...`);
      }
    } catch (e) {}
    await new Promise(r => setTimeout(r, 8000));
  }
  setStatus('Still finishing in the background — refresh this tab in a moment.');
}

function parseBulkLine(line) {
  let cleaned = line.replace(/^\s*(?:[-*•]+|\d+[.)])\s*/, '').trim();
  if (!cleaned) return null;
  let url = '';
  const m = cleaned.match(/(https?:\/\/\S+|(?:www\.)?[a-z0-9][a-z0-9-]*\.(?:co\.uk|com|tv|net|org|ie|uk|media|studio|films?)(?:\/\S*)?)/i);
  if (m) {
    url = m[1].replace(/[.,;)]+$/, '');
    cleaned = (cleaned.slice(0, m.index) + ' ' + cleaned.slice(m.index + m[0].length)).trim();
  }
  let name = cleaned.split(/\s+(?:[–—|]|-\s)|\s+-\s+/)[0].replace(/^[-–—|:;,\s]+|[-–—|:;,\s]+$/g, '');
  name = name.replace(/\s*\([A-Za-z &,/]+\)\s*$/, '').trim();
  return name ? { name, url } : null;
}

async function saveCompaniesToGitHub(modifyFn) {
  if (!requirePat()) return;
  setStatus('Saving company list to GitHub and probing press feeds...');
  try {
    let current = [];
    let sha = undefined;
    try {
      const fileData = await ghFetch('/contents/custom_companies.json?ref=main');
      sha = fileData.sha;
      current = JSON.parse(fromBase64Utf8(fileData.content));
    } catch (e) {}
    const updated = modifyFn(Array.isArray(current) ? current : []);
    await ghFetch('/contents/custom_companies.json', {
      method: 'PUT',
      body: JSON.stringify({
        message: 'Update custom_companies.json from dashboard [skip ci]',
        content: toBase64Utf8(JSON.stringify(updated, null, 2) + '\n'),
        ...(sha ? { sha } : {}),
      }),
    });
    customCompanies = updated;
    renderCustomCompanies();
    await triggerCloudAction('probe');
  } catch (e) {
    setStatus(`Save error: ${e.message}`);
  }
}

async function addSingleCompany() {
  const name = document.getElementById('compName').value.trim();
  const category = document.getElementById('compCat').value;
  const input_url = document.getElementById('compUrl').value.trim();
  const auto_seed = document.getElementById('autoSeedSingle').checked;
  if (!name) return;
  await saveCompaniesToGitHub(list => {
    if (list.some(x => x.name.toLowerCase() === name.toLowerCase())) return list;
    return [{
      id: Math.random().toString(36).slice(2, 10),
      name, category, input_url, hub_url: '', direct_active: false,
      probed: false, auto_seed, note: 'Queued for cloud press-room detection...',
    }, ...list];
  });
  document.getElementById('compName').value = '';
  document.getElementById('compUrl').value = '';
}

async function addBulkCompanies() {
  const raw = document.getElementById('bulkText').value.trim();
  const category = document.getElementById('bulkCat').value;
  const auto_seed = document.getElementById('autoSeedBulk').checked;
  if (!raw) return;
  const parsed = raw.split(/\r?\n/).map(parseBulkLine).filter(Boolean);
  if (!parsed.length) return;
  await saveCompaniesToGitHub(list => {
    const known = new Set(list.map(x => x.name.toLowerCase()));
    const additions = [];
    for (const p of parsed) {
      if (!known.has(p.name.toLowerCase())) {
        known.add(p.name.toLowerCase());
        additions.push({
          id: Math.random().toString(36).slice(2, 10),
          name: p.name, category, input_url: p.url, hub_url: '',
          direct_active: false, probed: false, auto_seed,
          note: 'Queued for cloud press-room detection...',
        });
      }
    }
    return [...additions, ...list];
  });
  document.getElementById('bulkText').value = '';
}

async function removeCompany(id) {
  await saveCompaniesToGitHub(list => list.filter(x => x.id !== id));
}

document.getElementById('builtInList').textContent = (DATA.built_in_names || []).join(' · ');
refreshHeader();
renderCustomCompanies();
renderItems();
</script>
</body>
</html>"""


def write_static_site(state: dict, custom_list: list[dict]) -> None:
    SITE_DIR.mkdir(parents=True, exist_ok=True)
    payload = {
        "repo_slug": os.getenv("GITHUB_REPOSITORY", ""),
        "last_run": state.get("last_run", "Never"),
        "seen_count": len(state.get("seen", [])),
        "built_in_names": BUILT_IN_NAMES,
        "custom_companies": custom_list,
        "items": state.get("items", []),
    }
    safe_json = json.dumps(payload, ensure_ascii=False).replace("</", "<\\/")
    html_out = PAGE_TEMPLATE.replace("__DIGEST_JSON__", safe_json)
    (SITE_DIR / "index.html").write_text(html_out, encoding="utf-8")


async def backfill_legacy_item_dates(
    client: httpx.AsyncClient,
    items: list[dict],
    rss_date_lookup: dict[str, tuple[str, str]],
    sem: asyncio.Semaphore,
) -> None:
    missing = [it for it in items if "published_at" not in it]
    if not missing:
        return

    print(f"Backfilling original release dates for {len(missing)} existing card(s)...")

    async def backfill_one(card: dict) -> None:
        url = card.get("url", "")
        if url in rss_date_lookup:
            card["published_at"], card["published_iso"] = rss_date_lookup[url]
            return
        if "news.google.com" in url:
            card["published_at"] = "Recent (RSS)"
            card["published_iso"] = ""
            return
        async with sem:
            try:
                resp = await client.get(url)
                resp.raise_for_status()
                soup = BeautifulSoup(resp.text, "html.parser")
                pub_disp, pub_iso, _ = extract_article_published_date(str(resp.url), soup)
                card["published_at"] = pub_disp or "Date unlisted"
                card["published_iso"] = pub_iso
            except Exception:
                card["published_at"] = "Date unlisted"
                card["published_iso"] = ""

    await asyncio.gather(*(backfill_one(c) for c in missing))


async def run_cloud_job(mode: str, max_per_source: int) -> None:
    state = load_state()
    custom_list = load_custom_companies()
    seen_set = set(state["seen"])
    now_dt = datetime.now(UK_TZ)
    now_label = f"{now_dt.day} {now_dt.strftime('%b %Y, %H:%M')} {now_dt.tzname() or 'UK'}"
    now_iso = now_dt.isoformat(timespec="seconds")

    if mode == "clear":
        state["items"] = []
        state["last_run"] = f"{now_label} (feed cleared)"
        save_state(state)
        save_custom_companies(custom_list)
        write_static_site(state, custom_list)
        print("Cleared displayed digest items.")
        return

    rss_date_lookup: dict[str, tuple[str, str]] = {}

    async with httpx.AsyncClient(follow_redirects=True, timeout=15.0, headers=HTTP_HEADERS) as http:
        custom_changed = False
        for entry in custom_list:
            if entry.get("probed") is False:
                print(f"Probing newly added company: {entry['name']}...")
                probe = await probe_company_website(http, entry.get("input_url", ""))
                entry["direct_active"] = probe["direct_active"]
                entry["hub_url"] = probe["hub_url"]
                entry["note"] = probe["note"]
                entry["probed"] = True
                if entry.get("auto_seed", True) and probe["links"]:
                    seen_set.update(probe["links"])
                custom_changed = True

        if custom_changed or not CUSTOM_FILE.exists():
            save_custom_companies(custom_list)

        if mode == "probe":
            state["seen"] = list(seen_set)
            state["last_run"] = f"{now_label} (company list updated)"
            save_state(state)
            write_static_site(state, custom_list)
            print("Finished probing newly added companies.")
            return

        seed_only = mode == "seed"
        is_first_ever_run = (len(seen_set) == 0) and not seed_only
        effective_max = 1 if is_first_ever_run else max_per_source

        custom_direct = [
            {"name": c["name"], "category": c.get("category", "Scripted Drama & Comedy"), "url": c["hub_url"], "smart_mode": True}
            for c in custom_list if c.get("direct_active") and c.get("hub_url")
        ]
        all_direct = DIRECT_SOURCES + custom_direct
        all_watchlists = WATCHLIST_GROUPS + get_custom_watchlist_groups(custom_list)
        all_entities = get_all_tracked_entities(custom_list)

        sem = asyncio.Semaphore(6)
        candidates: list[dict] = []
        newly_seen: list[str] = []

        async def scan_direct(source: dict) -> None:
            async with sem:
                try:
                    links = await discover_direct_links(http, source)
                except Exception as exc:
                    print(f"  [Skip] {source['name']}: {exc}")
                    return
                unseen = [u for u in links if u not in seen_set]
                if seed_only:
                    newly_seen.extend(unseen)
                    return
                if is_first_ever_run:
                    newly_seen.extend(unseen[effective_max:])
                for url in unseen[:effective_max]:
                    try:
                        title, text, pub_disp, pub_iso, pub_exact = await fetch_article_text(http, url)
                        candidates.append({
                            "url": url, "title": title, "text": text,
                            "source": source["name"], "category": source["category"], "hint": "",
                            "pub_display": pub_disp, "pub_iso": pub_iso, "pub_exact": pub_exact,
                        })
                    except Exception as exc:
                        print(f"  ! [{source['name']}] Read failed: {exc}")

        async def scan_watchlist(group: dict) -> None:
            async with sem:
                try:
                    rss_items = await fetch_watchlist_rss(http, group, rss_date_lookup)
                except Exception as exc:
                    print(f"  [Skip RSS] {group['name']}: {exc}")
                    return
                unseen = [r for r in rss_items if r["url"] not in seen_set]
                if seed_only:
                    newly_seen.extend(r["url"] for r in unseen)
                    return
                if is_first_ever_run:
                    newly_seen.extend(r["url"] for r in unseen[effective_max:])
                candidates.extend(unseen[:effective_max])

        async def scan_broadcaster(bcast: dict) -> None:
            async with sem:
                try:
                    links = await discover_direct_links(http, bcast)
                except Exception as exc:
                    print(f"  [Skip Broadcaster] {bcast['name']}: {exc}")
                    return
                unseen = [u for u in links if u not in seen_set]
                if seed_only:
                    newly_seen.extend(unseen)
                    return
                if is_first_ever_run:
                    newly_seen.extend(unseen[BROADCASTER_SCAN_LIMIT:])
                matched_count = 0
                for url in unseen[:BROADCASTER_SCAN_LIMIT]:
                    if matched_count >= effective_max:
                        if is_first_ever_run:
                            newly_seen.append(url)
                        continue
                    try:
                        title, text, pub_disp, pub_iso, pub_exact = await fetch_article_text(http, url)
                        matches, category = match_tracked_entities(title, text, all_entities)
                        if not matches:
                            newly_seen.append(url)
                            continue
                        matched_count += 1
                        hint = ", ".join(matches[:3])
                        candidates.append({
                            "url": url, "title": title, "text": text,
                            "source": f"{bcast['name']} (matched: {hint})",
                            "category": category or "Major Groups", "hint": hint,
                            "pub_display": pub_disp, "pub_iso": pub_iso, "pub_exact": pub_exact,
                        })
                    except Exception:
                        continue

        await asyncio.gather(
            *(scan_direct(s) for s in all_direct),
            *(scan_watchlist(g) for g in all_watchlists),
            *(scan_broadcaster(b) for b in BROADCASTER_SOURCES),
        )

        # Backfill original dates onto any cards saved by the earlier script version
        await backfill_legacy_item_dates(http, state["items"], rss_date_lookup, sem)

    seen_set.update(newly_seen)

    if seed_only:
        state["seen"] = list(seen_set)
        state["last_run"] = f"{now_label} (archive baselined)"
        save_state(state)
        save_custom_companies(custom_list)
        write_static_site(state, custom_list)
        print(f"Seeded {len(newly_seen)} URLs.")
        return

    unique_candidates = list({c["url"]: c for c in candidates}.values())
    api_key = os.getenv("GEMINI_API_KEY", "").strip()
    ai_client = genai.Client(api_key=api_key) if (api_key and genai) else None

    new_cards: list[dict] = []
    total_batches = (len(unique_candidates) + BATCH_SIZE - 1) // BATCH_SIZE

    for b_idx in range(total_batches):
        batch = unique_candidates[b_idx * BATCH_SIZE : (b_idx + 1) * BATCH_SIZE]
        print(f"Summarizing batch {b_idx + 1}/{total_batches}...")
        try:
            result_map = extract_batch_with_ai(ai_client, batch)
            for idx, cand in enumerate(batch):
                seen_set.add(cand["url"])
                item = result_map.get(idx)
                if item and item.is_tv_production_news:
                    cat = (
                        "Animation & Kids"
                        if "cake" in (item.production_company + cand["title"]).lower()
                        else cand["category"]
                    )
                    pub_display = cand.get("pub_display", "")
                    pub_iso = cand.get("pub_iso", "")
                    if not cand.get("pub_exact") and item.published_date_hint:
                        ai_parsed = parse_flexible_datetime(item.published_date_hint)
                        if ai_parsed:
                            pub_display, pub_iso, _ = ai_parsed

                    new_cards.append({
                        "url": cand["url"],
                        "category": cat,
                        "source": cand["source"],
                        "headline": item.headline,
                        "show_title": item.show_title,
                        "production_company": item.production_company,
                        "broadcaster_or_streamer": item.broadcaster_or_streamer,
                        "deal_stage": item.deal_stage,
                        "key_talent": item.key_talent,
                        "summary": item.summary,
                        "published_at": pub_display or "Date unlisted",
                        "published_iso": pub_iso,
                        "found_at": now_label,
                        "found_iso": now_iso,
                    })
        except Exception as exc:
            print(f"  ! Batch {b_idx + 1} error: {exc}")

        if ai_client and b_idx + 1 < total_batches:
            time.sleep(BATCH_PAUSE_SEC)

    if ai_client:
        ai_client.close()

    existing_by_url = {it["url"]: it for it in state["items"]}
    for card in reversed(new_cards):
        existing_by_url.pop(card["url"], None)

    combined = new_cards + list(existing_by_url.values())
    combined.sort(
        key=lambda x: (x.get("published_iso") or "", x.get("found_iso") or ""),
        reverse=True,
    )
    state["items"] = combined
    state["seen"] = list(seen_set)
    state["last_run"] = f"{now_label} (+{len(new_cards)} new)"

    save_state(state)
    save_custom_companies(custom_list)
    write_static_site(state, custom_list)
    print(f"Done! Added {len(new_cards)} new TV production card(s).")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", default="scan", choices=["scan", "seed", "probe", "clear"])
    parser.add_argument("--max", default="5")
    args = parser.parse_args()
    try:
        max_n = max(1, int(args.max))
    except ValueError:
        max_n = 5
    asyncio.run(run_cloud_job(mode=args.mode, max_per_source=max_n))
