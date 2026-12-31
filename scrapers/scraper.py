"""
Triangle Happenings — Event Scraper
=====================================
Scrapes multiple Triangle-area (Raleigh · Durham · Chapel Hill) event sites
and writes triangle_happenings.json to the repo root for the iOS app to consume.

Runs daily via GitHub Actions.

Required environment variables (GitHub Secrets):
  GEEKFLARE_API_KEY  — headless-Chrome scraping API (geekflare.com)
  NPS_API_KEY        — NPS developer API key (free at nps.gov/subjects/developer)
"""

import asyncio
import hashlib
import json
import os
import random
import re
import ssl
from datetime import datetime, timedelta
from typing import Dict, List, Optional

import aiohttp
import certifi
from bs4 import BeautifulSoup
from html import unescape as html_unescape

# ─────────────────────────────────────────────
# Config
# ─────────────────────────────────────────────
GEEKFLARE_API_URL = "https://api.geekflare.com/webscraping"
GEEKFLARE_API_KEY = os.environ.get("GEEKFLARE_API_KEY", "")
NPS_API_KEY       = os.environ.get("NPS_API_KEY", "")

OUTPUT_FILE       = os.path.join(os.path.dirname(__file__), "..", "triangle_happenings.json")
# Some sites reject requests that claim to be a browser but accept an honest client name.
HONEST_HEADERS    = {"User-Agent": "TriangleHappenings/1.0 (event listings)"}
VISIT_RALEIGH_MAX_PAGES = 60    # event pages read per run
VISIT_RALEIGH_DELAY     = 2     # seconds between pages (their robots.txt Crawl-delay)
VISIT_DURHAM_MAX_PAGES  = 150
VISIT_DURHAM_DELAY      = 1
MANUAL_EVENTS_FILE = os.path.join(os.path.dirname(__file__), "..", "manual_events.json")


def log_info(msg):   print(f"[INFO]  {msg}")
def log_warn(msg):   print(f"[WARN]  {msg}")
def log_error(msg):  print(f"[ERROR] {msg}")


# ─────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────
def clean_text(text: str) -> str:
    text = re.sub(r'<[^>]+>', '', text)
    text = html_unescape(text)
    text = re.sub(r'\s+', ' ', text)
    return text.strip()


def create_event_id(title: str, date: str, source: str) -> str:
    return hashlib.md5(f"{title}_{date}_{source}".encode()).hexdigest()[:12]


_MONTH_ABBR = {
    'jan': 'January', 'feb': 'February', 'mar': 'March', 'apr': 'April',
    'may': 'May', 'jun': 'June', 'jul': 'July', 'aug': 'August',
    'sep': 'September', 'oct': 'October', 'nov': 'November', 'dec': 'December',
}


def parse_date_time(month: str, day: str, year: int = None, time_str: str = "7pm") -> Optional[datetime]:
    try:
        month = _MONTH_ABBR.get(month[:3].lower(), month)
        if year is None:
            year = datetime.now().year
        event_date = datetime.strptime(f"{month} {day} {year}", "%B %d %Y")
        if event_date < datetime.now() - timedelta(days=30):
            event_date = datetime.strptime(f"{month} {day} {year + 1}", "%B %d %Y")
        hour, minute = 19, 0
        time_lower = time_str.lower().strip()
        if '-' in time_lower:
            time_lower = time_lower.split('-')[0].strip()
        time_match = re.search(r'(\d+)(?::(\d+))?\s*(am|pm)?', time_lower)
        if time_match:
            hour = int(time_match.group(1))
            if time_match.group(2):
                minute = int(time_match.group(2))
            am_pm = time_match.group(3)
            if am_pm == 'pm' and hour < 12:
                hour += 12
            elif am_pm == 'am' and hour == 12:
                hour = 0
            elif not am_pm and hour < 12:
                hour += 12
        event_date = event_date.replace(hour=hour, minute=minute)
        if event_date > datetime.now() + timedelta(days=365):
            return None
        return event_date
    except Exception as e:
        log_error(f"Error parsing date '{month} {day} {time_str}': {e}")
        return None


REPEATS_KEPT = 2   # upcoming dates shown for an event that repeats at the same place
SPORTS = {"Durham Bulls", "Carolina Hurricanes"}   # same matchup, but every game is its own event


def trim_repeats(events: List[Dict]) -> tuple:
    """Split date-sorted events into (shown, trimmed), showing only the next few dates of tours,
    classes and other listings that repeat. Later dates move up as earlier ones pass."""
    shown, trimmed, seen = [], [], {}
    for event in events:
        key = tuple(re.sub(r"\W+", " ", event[k].lower()).strip() for k in ("title", "location"))
        seen[key] = seen.get(key, 0) + 1
        keep = event["source"] in SPORTS or seen[key] <= REPEATS_KEPT
        (shown if keep else trimmed).append(event)
    return shown, trimmed


def deduplicate_events(events: List[Dict]) -> List[Dict]:
    if not events:
        return []
    unique_events = []
    for event in events:
        is_duplicate = False
        for existing in unique_events:
            if event['date'][:10] != existing['date'][:10]:
                continue
            et = event['title'].lower().strip()
            ext = existing['title'].lower().strip()
            if et == ext or et in ext or ext in et:
                is_duplicate = True
                if len(event['title']) > len(existing['title']):
                    existing['title'] = event['title']
                    existing['description'] = event.get('description', '')
                break
        if not is_duplicate:
            unique_events.append(event)
    return unique_events


def unc_ssl() -> ssl.SSLContext:
    """Normal, full certificate checks, using Mozilla's current list of trusted authorities.

    Some of the servers behind calendar.unc.edu leave out a link of their certificate chain, so
    that public link is supplied here. It is only accepted because it was itself issued by an
    authority on the trusted list (emSign Root CA - G1). Only for UNC: other sites keep the
    default connection, since a different one can trip their bot checks."""
    context = ssl.create_default_context()
    context.load_verify_locations(certifi.where())
    context.load_verify_locations(os.path.join(os.path.dirname(os.path.abspath(__file__)), "emsign_intermediate.pem"))
    return context


FETCH_ERRORS: Dict[str, str] = {}   # url -> why its last fetch failed


async def fetch_url(url: str, session: aiohttp.ClientSession, extra_headers: dict = None) -> Optional[str]:
    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
        'Accept-Language': 'en-US,en;q=0.5',
    }
    if extra_headers:
        headers.update(extra_headers)
    options = {"ssl": unc_ssl()} if url.startswith("https://calendar.unc.edu/") else {}
    for attempt in range(2):
        try:
            response = await session.get(url, headers=headers, timeout=aiohttp.ClientTimeout(total=20), **options)
            if response.status == 200:
                text = await response.text()
                await response.release()
                return text
            FETCH_ERRORS[url] = f"status {response.status}"
            log_warn(f"Got status {response.status} for {url}")
            await response.release()
        except Exception as e:
            FETCH_ERRORS[url] = f"{type(e).__name__} {e}".strip()
            if attempt == 1:
                log_error(f"Error fetching {url}: {e}")
            else:
                log_info(f"Retry for {url}")
    return None


# ─────────────────────────────────────────────
# Geekflare Web Scraping API helper
# ─────────────────────────────────────────────
async def fetch_with_geekflare(url: str, session: aiohttp.ClientSession) -> Optional[str]:
    if not GEEKFLARE_API_KEY:
        log_warn("GEEKFLARE_API_KEY not set — skipping JS-rendered scrape")
        return None
    payload = {"url": url, "format": "html"}
    headers = {"x-api-key": GEEKFLARE_API_KEY, "Content-Type": "application/json"}
    try:
        async with session.post(
            GEEKFLARE_API_URL, json=payload, headers=headers,
            timeout=aiohttp.ClientTimeout(total=45)
        ) as response:
            if response.status == 401:
                log_error("Geekflare: invalid API key (401)")
                return None
            if response.status == 402:
                log_error("Geekflare: out of credits (402)")
                return None
            if response.status not in (200, 201):
                log_error(f"Geekflare returned {response.status} for {url}")
                return None
            raw = await response.text()
            html = ""
            try:
                data = json.loads(raw)
                if isinstance(data, dict):
                    html = (
                        data.get("data", {}).get("content", "")
                        or data.get("data", {}).get("html", "")
                        or data.get("result", {}).get("content", "")
                        or data.get("result", {}).get("html", "")
                        or data.get("content", "")
                        or data.get("html", "")
                        or ""
                    )
                    if not html:
                        log_error(f"Geekflare JSON but no html field. Keys: {list(data.keys())}")
                        return None
                else:
                    log_error(f"Geekflare JSON but not a dict: {raw[:200]}")
                    return None
            except Exception:
                if raw.strip().startswith("<") or "<html" in raw.lower():
                    html = raw
                else:
                    log_error(f"Geekflare response not JSON or HTML: {raw[:300]}")
                    return None
            log_info(f"Geekflare fetched {len(html)} chars from {url}")
            return html
    except Exception as e:
        log_error(f"Geekflare fetch error for {url}: {e}")
        return None


# ─────────────────────────────────────────────
# iCal Parser Helper
# ─────────────────────────────────────────────
def parse_ical_feed(raw_ical: str, source_name: str, default_location: str,
                    default_lat: float, default_lon: float, source_url: str) -> List[Dict]:
    events = []
    seen = set()
    cutoff = datetime.now() - timedelta(hours=2)
    unfolded = re.sub(r'\r?\n[ \t]', '', raw_ical)
    vevent_re = re.compile(r'BEGIN:VEVENT(.*?)END:VEVENT', re.DOTALL)
    field_re  = re.compile(r'^([A-Z][A-Z0-9-]*(?:;[^:]+)?):(.*)', re.MULTILINE)
    for vevent_match in vevent_re.finditer(unfolded):
        block = vevent_match.group(1)
        fields = {}
        for fm in field_re.finditer(block):
            key_full = fm.group(1)
            val = fm.group(2).strip()
            key = key_full.split(';')[0].upper()
            if key not in fields:
                fields[key] = val
        summary  = fields.get('SUMMARY', '').replace('\\n', ' ').replace('\\,', ',').replace('\\;', ';').strip()
        dtstart  = fields.get('DTSTART', '').strip()
        location = fields.get('LOCATION', default_location).replace('\\n', ', ').replace('\\,', ',').strip() or default_location
        description = fields.get('DESCRIPTION', '').replace('\\n', ' ').replace('\\,', ',').replace('\\;', ';').strip()
        url_field   = fields.get('URL', source_url).strip()
        if not summary or not dtstart:
            continue
        dtstart_clean = dtstart.upper().rstrip('Z')
        try:
            if 'T' in dtstart_clean:
                dt_part, t_part = dtstart_clean.split('T', 1)
                t_part = t_part[:6].ljust(6, '0')
                event_date = datetime.strptime(dt_part + t_part, '%Y%m%d%H%M%S')
            else:
                event_date = datetime.strptime(dtstart_clean[:8], '%Y%m%d')
                event_date = event_date.replace(hour=19, minute=0)
        except Exception:
            continue
        if event_date < cutoff:
            continue
        title = clean_text(summary)
        if not title:
            continue
        key = f"{title.lower()}_{event_date.date()}"
        if key in seen:
            continue
        seen.add(key)
        events.append({
            "id": create_event_id(title, event_date.isoformat(), source_name),
            "title": title,
            "date": event_date.isoformat(),
            "location": clean_text(location)[:100],
            "description": clean_text(description)[:200] if description else '',
            "source": source_name,
            "url": url_field or source_url,
            "latitude": default_lat,
            "longitude": default_lon,
        })
    return events


def _parse_tribe_events(soup, source_name: str, source_url: str,
                        default_location: str, lat: float, lon: float,
                        base_url: str = "") -> List[Dict]:
    """Generic parser for The Events Calendar (tribe) powered sites."""
    events = []
    seen = set()
    cutoff = datetime.now() - timedelta(hours=2)
    date_re = re.compile(
        r'(January|February|March|April|May|June|July|August|September|October|November|December)'
        r'\s+(\d{1,2})(?:,?\s+(\d{4}))?', re.IGNORECASE
    )
    time_re = re.compile(r'(\d{1,2}(?::\d{2})?\s*(?:am|pm))', re.IGNORECASE)
    skip_titles = {'events', 'upcoming events', 'all events', 'list', 'month', 'week', 'day', 'today', 'more events'}

    blocks = (
        soup.find_all('article', class_=lambda c: c and 'tribe' in (' '.join(c) if isinstance(c, list) else c))
        or soup.find_all('li', class_=lambda c: c and 'tribe' in (' '.join(c) if isinstance(c, list) else c))
        or soup.find_all('div', class_=lambda c: c and 'tribe' in (' '.join(c) if isinstance(c, list) else c))
        or soup.find_all(['article'], class_=lambda c: c and 'event' in (' '.join(c) if isinstance(c, list) else c))
        or soup.find_all(['h3', 'h4'])
    )
    for element in blocks:
        try:
            heading = element.find(['h2', 'h3', 'h4']) if element.name not in ('h3', 'h4') else element
            if not heading:
                continue
            link = heading.find('a')
            if not link:
                continue
            title_text = clean_text(link.get_text())
            if not title_text or len(title_text) < 4 or title_text.lower() in skip_titles:
                continue
            event_url = link.get('href', source_url)
            if event_url and event_url.startswith('/'):
                event_url = base_url + event_url
            block_text = element.get_text() if element.name not in ('h3', 'h4') else (heading.parent.get_text() if heading.parent else heading.get_text())
            dm = date_re.search(block_text)
            if not dm:
                continue
            month = dm.group(1).title()
            day = dm.group(2)
            year = int(dm.group(3)) if dm.group(3) else datetime.now().year
            tm = time_re.search(block_text)
            event_date = parse_date_time(month, day, year=year, time_str=tm.group(1) if tm else "7:00 pm")
            if not event_date or event_date < cutoff:
                continue
            key = f"{title_text.lower()}_{event_date.date()}"
            if key in seen:
                continue
            seen.add(key)
            loc_el = element.find(class_=lambda c: c and ('venue' in c.lower() or 'location' in c.lower()))
            location = loc_el.get_text(strip=True) if loc_el else default_location
            events.append({
                "id": create_event_id(title_text, event_date.isoformat(), source_name),
                "title": title_text,
                "date": event_date.isoformat(),
                "location": location or default_location,
                "description": "",
                "source": source_name,
                "url": event_url,
                "latitude": lat,
                "longitude": lon,
            })
        except Exception as e:
            log_error(f"  ✗ {source_name} item parse error: {e}")
    return events


def _parse_seated_events(html: str, source_name: str, default_location: str,
                         lat: float, lon: float, base_url: str) -> List[Dict]:
    """Parse music venues using Seated-style ticketing platform (href=/event/...)."""
    soup = BeautifulSoup(html, 'html.parser')
    events = []
    seen = set()
    cutoff = datetime.now() - timedelta(hours=2)
    short_date_re = re.compile(
        r'(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun),?\s+'
        r'(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\s+(\d{1,2})(?:,?\s+(\d{4}))?',
        re.IGNORECASE
    )
    time_re = re.compile(r'(\d{1,2}(?::\d{2})?\s*(?:am|pm))', re.IGNORECASE)
    month_map = {
        'jan': 'January', 'feb': 'February', 'mar': 'March', 'apr': 'April',
        'may': 'May', 'jun': 'June', 'jul': 'July', 'aug': 'August',
        'sep': 'September', 'oct': 'October', 'nov': 'November', 'dec': 'December',
    }
    skip_titles = {'tickets', 'buy tickets', 'more info', 'sold out', 'events', 'shows', 'all shows'}
    for a in soup.find_all('a', href=re.compile(r'/event/')):
        href = a.get('href', '')
        if not href:
            continue
        event_url = href if href.startswith('http') else base_url.rstrip('/') + href
        # Prefer title attribute (RHP Events plugin stores event name there)
        title_attr = clean_text(a.get('title', ''))
        heading = a.find(['h1', 'h2', 'h3', 'h4', 'h5'])
        title_text = (
            title_attr
            or clean_text(heading.get_text() if heading else '')
            or clean_text(a.get_text())
        )
        if not title_text or len(title_text) < 4 or title_text.lower() in skip_titles:
            continue
        block_text = ''
        node = a
        for _ in range(5):
            node = node.parent
            if not node:
                break
            block_text = node.get_text()
            if short_date_re.search(block_text):
                break
        dm = short_date_re.search(block_text)
        if not dm:
            continue
        month = month_map.get(dm.group(1)[:3].lower(), dm.group(1).title())
        day = dm.group(2)
        year = int(dm.group(3)) if dm.group(3) else datetime.now().year
        tm = time_re.search(block_text)
        event_date = parse_date_time(month, day, year=year, time_str=tm.group(1) if tm else "8:00 pm")
        if not event_date or event_date < cutoff:
            continue
        key = f"{title_text.lower()}_{event_date.date()}"
        if key in seen:
            continue
        seen.add(key)
        events.append({
            "id": create_event_id(title_text, event_date.isoformat(), source_name),
            "title": title_text,
            "date": event_date.isoformat(),
            "location": default_location,
            "description": "",
            "source": source_name,
            "url": event_url,
            "latitude": lat,
            "longitude": lon,
        })
    return events


def _parse_show_run_events(html: str, source_name: str, default_location: str,
                           lat: float, lon: float, base_url: str,
                           show_url_pattern: str = r'/show') -> List[Dict]:
    """Parse theatre sites that list season shows with date ranges like 'Jun 5 - 28, 2026'."""
    soup = BeautifulSoup(html, 'html.parser')
    events = []
    seen = set()
    cutoff = datetime.now() - timedelta(hours=2)
    # Matches "Sep 9-27, 2026", "June 5 - 28, 2026", "Sep 9 - Oct 5, 2026"
    _M = r'(?:January|February|March|April|May|June|July|August|September|October|November|December|Jan|Feb|Mar|Apr|Jun|Jul|Aug|Sep|Oct|Nov|Dec)'
    range_re = re.compile(
        rf'({_M})\s+(\d{{1,2}})\s*[-–]\s*(?:({_M})\s+)?(\d{{1,2}}),?\s*(\d{{4}})',
        re.IGNORECASE
    )
    for heading in soup.find_all(['h2', 'h3', 'h4']):
        link = heading.find('a', href=re.compile(show_url_pattern))
        if not link:
            continue
        title_text = clean_text(link.get_text())
        if not title_text or len(title_text) < 4:
            continue
        event_url = link.get('href', '')
        if event_url.startswith('/'):
            event_url = base_url.rstrip('/') + event_url
        # Search surrounding context for date range
        block = heading.parent or heading
        block_text = block.get_text()
        dm = range_re.search(block_text)
        if not dm:
            continue
        month = dm.group(1).title()
        day = dm.group(2)
        year = int(dm.group(5))
        event_date = parse_date_time(month, day, year=year, time_str="7:30 pm")
        if not event_date or event_date < cutoff:
            # If opening night has passed, use the whole run as a single event at run start
            continue
        key = f"{title_text.lower()}_{event_date.date()}"
        if key in seen:
            continue
        seen.add(key)
        # Build readable date range string for description
        # Skip if parse_date_time rolled the year (opening night was in the past)
        if event_date.year != year:
            continue
        end_month = dm.group(3).title() if dm.group(3) else month
        end_day = dm.group(4)
        desc = f"Running {month} {day} – {end_month} {end_day}, {year}"
        events.append({
            "id": create_event_id(title_text, event_date.isoformat(), source_name),
            "title": title_text,
            "date": event_date.isoformat(),
            "location": default_location,
            "description": desc,
            "source": source_name,
            "url": event_url,
            "latitude": lat,
            "longitude": lon,
        })
    return events


# ─────────────────────────────────────────────
# Scrapers — Triangle area
# ─────────────────────────────────────────────

async def _scrape_event_pages(session: aiohttp.ClientSession, source_name: str, listed: List[str],
                              max_pages: int, delay: float, default_location: str,
                              default_lat: float, default_lon: float) -> List[Dict]:
    """Read the schema.org Event data on each listed page, politely and incrementally: upcoming
    events saved by earlier runs are kept while still listed, and at most max_pages others are
    fetched (in the order given), waiting `delay` seconds between pages."""
    cutoff = datetime.now() - timedelta(hours=2)
    try:
        with open(OUTPUT_FILE) as f:
            saved = json.load(f)
            previous = saved.get("events", []) + saved.get("trimmed_events", [])
    except Exception:
        previous = []
    urls = set(listed)
    events = [e for e in previous if e.get("source") == source_name and e.get("url") in urls
              and datetime.fromisoformat(e["date"]) >= cutoff]
    known = {e["url"] for e in events}
    kept = len(events)
    for n, url in enumerate([u for u in listed if u not in known][:max_pages]):
        if n:
            await asyncio.sleep(delay)
        page = await fetch_url(url, session, HONEST_HEADERS)
        for script in BeautifulSoup(page or "", "html.parser").find_all("script", type="application/ld+json"):
            try:
                data = json.loads(script.string or "")
                item = next(x for x in data.get("@graph", [data]) if x.get("@type") == "Event")
                start = item["startDate"]
                if "T" in start and start[11:16] != "00:00":   # midnight means all day
                    event_date = datetime.strptime(start[:16], "%Y-%m-%dT%H:%M")   # already local time
                else:   # day only; 7 PM matches how other date-only events are stored
                    event_date = datetime.strptime(start[:10], "%Y-%m-%d").replace(hour=19)
                title = clean_text(item["name"])
            except Exception:
                continue
            if not title or event_date < cutoff or "Cancelled" in (item.get("eventStatus") or ""):
                continue
            # Venue details vary by listing: any of these can be missing, a list or plain text.
            place = item.get("location")
            place = place[0] if isinstance(place, list) and place else place
            place = place if isinstance(place, dict) else {"name": place if isinstance(place, str) else ""}
            address = place.get("address")
            address = address if isinstance(address, dict) else {"streetAddress": address if isinstance(address, str) else ""}
            geo = place.get("geo") if isinstance(place.get("geo"), dict) else {}
            where = ", ".join(x for x in (place.get("name"), address.get("streetAddress"),
                                          address.get("addressLocality")) if x)
            try:
                lat, lon = float(geo.get("latitude") or default_lat), float(geo.get("longitude") or default_lon)
            except (TypeError, ValueError):
                lat, lon = default_lat, default_lon
            events.append({
                "id": create_event_id(title, event_date.isoformat(), source_name),
                "title": title,
                "date": event_date.isoformat(),
                "location": clean_text(where)[:100] or default_location,
                "description": clean_text(item.get("description") or "")[:200],
                "source": source_name,
                "url": url,
                "latitude": lat,
                "longitude": lon,
            })
            break
    log_info(f"  ✓ Found {len(events)} events ({kept} kept, {len(events) - kept} new)")
    return events


async def scrape_visit_raleigh(session: aiohttp.ClientSession) -> List[Dict]:
    """visitraleigh.com — official Raleigh CVB events calendar.

    The events page builds its list in the browser from a feed that refuses outside requests, so
    this reads the published sitemap and event pages instead, newest listings first."""
    log_info("Scraping Visit Raleigh...")
    try:
        sitemap = await fetch_url("https://www.visitraleigh.com/sitemap.xml", session, HONEST_HEADERS)
        listed = {}   # url -> event number (higher = added more recently)
        for url, number in re.findall(r"<loc>\s*(https://www\.visitraleigh\.com/event/[^<\s]+?/(\d+)/)\s*</loc>", sitemap or ""):
            listed[html_unescape(url)] = int(number)
        if not listed:
            log_warn("Visit Raleigh: no events in the sitemap")
            return []
        return await _scrape_event_pages(
            session, "Visit Raleigh", sorted(listed, key=listed.get, reverse=True),
            VISIT_RALEIGH_MAX_PAGES, VISIT_RALEIGH_DELAY, "Raleigh, NC", 35.7796, -78.6382)
    except Exception as e:
        log_error(f"  ✗ Visit Raleigh error: {e}")
    return []


def _parse_indy_time(text: str) -> tuple:
    """(hour, minute) from '7 p.m.', '12-8 p.m.', '10 a.m.-2 p.m.' or 'noon'; 7 PM if none given."""
    text = text.lower().replace(".", "").replace("–", "-").replace("—", "-")
    if text.strip().startswith("noon"):
        return 12, 0
    m = re.search(r"(\d{1,2})(?::(\d{2}))?\s*(am|pm)?(?:\s*(?:-|to)\s*(\d{1,2})(?::\d{2})?\s*(am|pm))?", text)
    if not m or not (m.group(3) or m.group(5)) or not 1 <= int(m.group(1)) <= 12:
        return 19, 0
    hour, half = int(m.group(1)) % 12, m.group(3)
    if not half:   # '12-8 pm' starts in the same half of the day, '10-2 pm' in the morning
        same = hour < int(m.group(4)) % 12
        half = m.group(5) if same else ("am" if m.group(5) == "pm" else "pm")
    return hour + (12 if half == "pm" else 0), int(m.group(2) or 0)


async def scrape_indy_week(session: aiohttp.ClientSession) -> List[Dict]:
    """indyweek.com — the INDY's short list of weekly picks (usually about five)."""
    log_info("Scraping Indy Week calendar...")
    events = []
    source_name = "Indy Week"
    url = "https://indyweek.com/calendar/"
    cities = {"raleigh": (35.7796, -78.6382), "durham": (35.9940, -78.8986), "chapel hill": (35.9132, -79.0558),
              "carrboro": (35.9101, -79.0753), "cary": (35.7915, -78.7811), "saxapahaw": (35.9474, -79.3220),
              "hillsborough": (36.0754, -79.0997)}
    try:
        html = await fetch_url(url, session, HONEST_HEADERS)
        soup = BeautifulSoup(html or "", "html.parser")
        now = datetime.now()
        # Each pick is a box: a "SUNDAY, 12/27" heading before it, then title, "7 p.m. | Venue, City", link
        for title_tag in soup.select("h4.uagb-ifb-title"):
            box = title_tag.find_parent(class_="wp-block-uagb-info-box")
            heading = title_tag.find_previous("h2")
            when_where = box.select_one(".uagb-ifb-desc strong") if box else None
            day = re.search(r"\b(\d{1,2})/(\d{1,2})\b", heading.get_text()) if heading else None
            title = clean_text(title_tag.get_text(" "))
            if not title or not day or not when_where:
                continue
            time_text, _, where = clean_text(when_where.get_text(" ")).partition("|")
            hour, minute = _parse_indy_time(time_text)
            try:   # no year is given, so use the one that puts the date closest to today
                event_date = min((datetime(y, int(day.group(1)), int(day.group(2)), hour, minute)
                                  for y in (now.year - 1, now.year, now.year + 1)), key=lambda d: abs(d - now))
            except ValueError:
                continue
            if event_date < now - timedelta(hours=2):
                continue
            where = where.strip()
            lat, lon = next((xy for city, xy in cities.items() if where.lower().endswith(city)), cities["durham"])
            link = box.select_one("a.uagb-infobox-cta-link[href^=http]")
            events.append({
                "id": create_event_id(title, event_date.isoformat(), source_name),
                "title": title,
                "date": event_date.isoformat(),
                "location": where[:100] or "Triangle, NC",
                "description": "",
                "source": source_name,
                "url": link["href"] if link else url,
                "latitude": lat,
                "longitude": lon,
            })
        log_info(f"  ✓ Found {len(events)} Indy Week events")
    except Exception as e:
        log_error(f"  ✗ Indy Week error: {e}")
    return events


async def scrape_visit_durham(session: aiohttp.ClientSession) -> List[Dict]:
    """discoverdurham.com — Durham tourism events, from the site's event sitemap and pages."""
    log_info("Scraping Discover Durham...")
    try:
        sitemap = await fetch_url(
            "https://www.discoverdurham.com/sitemaps-1-event-default-1-sitemap.xml", session, HONEST_HEADERS)
        listed = [html_unescape(u) for u in re.findall(
            r"<loc>\s*(https://www\.discoverdurham\.com/events/[^<\s]+)\s*</loc>", sitemap or "")]
        if not listed:
            log_warn("Visit Durham: no events in the sitemap")
            return []
        random.shuffle(listed)   # no useful order; this way every page gets its turn
        return await _scrape_event_pages(
            session, "Visit Durham", listed, VISIT_DURHAM_MAX_PAGES, VISIT_DURHAM_DELAY,
            "Durham, NC", 35.9940, -78.8986)
    except Exception as e:
        log_error(f"  ✗ Visit Durham error: {e}")
    return []


DPAC_VENUE = ("DPAC", "DPAC, 123 Vivian St, Durham, NC", 35.9942, -78.9030)
RED_HAT_VENUE = ("Red Hat Amphitheater", "Red Hat Amphitheater, 500 S McDowell St, Raleigh, NC", 35.7737, -78.6383)


def _parse_event_cards(html: str, seen: set, venue: tuple) -> List[Dict]:
    """Event cards shared by DPAC and Red Hat (same website builder): one entry per show,
    dated its first (or next) performance day."""
    source_name, location, lat, lon = venue
    events = []
    now = datetime.now()
    today = now.replace(hour=0, minute=0, second=0, microsecond=0)
    for card in BeautifulSoup(html, "html.parser").select(".eventItem"):
        link = card.select_one(".title a[href]")
        date_el = card.select_one(".date")
        if not link or not date_el:
            continue
        days = []
        for part in date_el.select(".m-date__rangeFirst, .m-date__rangeLast, .m-date__singleDate") or [date_el]:
            m = re.search(r"([A-Z][a-z]{2})[a-z]*\s+(\d{1,2})(?:\s*,\s*(\d{4}))?", part.get_text(" ", strip=True))
            if m:
                days.append(m.groups())
        try:
            last_year = int(days[-1][2])
            end = datetime.strptime(f"{days[-1][0]} {days[-1][1]} {last_year}", "%b %d %Y")
            start = datetime.strptime(f"{days[0][0]} {days[0][1]} {days[0][2] or last_year}", "%b %d %Y")
        except Exception:
            continue
        if start > end:   # "Dec 30 — Jan 2, 2027"
            start = start.replace(year=start.year - 1)
        if end < today:
            continue
        # Red Hat lists show times; DPAC doesn't, and 7:30 PM is its usual curtain.
        event_date = max(start, today).replace(hour=19, minute=30)
        time_el = card.select_one(".time")
        try:
            show = datetime.strptime(time_el.get_text().strip().upper(), "%I:%M %p")
            event_date = event_date.replace(hour=show.hour, minute=show.minute)
        except (AttributeError, ValueError):
            pass
        title = clean_text(link.get_text())
        url = link["href"]
        if not title or url in seen:
            continue
        seen.add(url)
        tagline = card.select_one(".tagline")
        events.append({
            "id": create_event_id(title, event_date.isoformat(), source_name),
            "title": title,
            "date": event_date.isoformat(),
            "location": location,
            "description": clean_text(tagline.get_text())[:200] if tagline else "",
            "source": source_name,
            "url": url,
            "latitude": lat,
            "longitude": lon,
        })
    return events


async def scrape_dpac(session: aiohttp.ClientSession) -> List[Dict]:
    """dpacnc.com — Durham Performing Arts Center."""
    log_info("Scraping DPAC (Durham PAC)...")
    events = []
    source_name = "DPAC"
    base_url = "https://www.dpacnc.com"
    try:
        listing = await fetch_url(f"{base_url}/events/", session, HONEST_HEADERS)
        if listing:
            urls: set = set()
            events = _parse_event_cards(listing, urls, DPAC_VENUE)
            for offset in range(12, 121, 12):   # the page's "load more" batches
                batch = []
                for attempt in range(3):   # the site sometimes returns an empty batch by mistake
                    if attempt:
                        await asyncio.sleep(2)
                    more = await fetch_url(f"{base_url}/events/events_ajax/{offset}?category=0&venue=0&team=0"
                                           f"&exclude=&per_page=12&came_from_page=event-list-page",
                                           session, HONEST_HEADERS)
                    try:
                        batch = _parse_event_cards(json.loads(more), urls, DPAC_VENUE) if more else []
                    except ValueError:
                        batch = []
                    if batch:
                        break
                if not batch:
                    break
                events.extend(batch)
            if events:
                log_info(f"  ✓ Found {len(events)} events via event list")
                return events
        ical_raw = await fetch_url(f"{base_url}/events/?ical=1", session)
        if ical_raw and 'BEGIN:VCALENDAR' in ical_raw:
            events = parse_ical_feed(
                ical_raw, source_name,
                "DPAC, 123 Vivian St, Durham, NC",
                35.9942, -78.9030, f"{base_url}/events/"
            )
            if events:
                log_info(f"  ✓ Found {len(events)} events via iCal")
                return events
        html = await fetch_url(f"{base_url}/events/", session) or await fetch_with_geekflare(f"{base_url}/events/", session)
        if not html:
            return events
        soup = BeautifulSoup(html, 'html.parser')
        seen = set()
        cutoff = datetime.now() - timedelta(hours=2)
        date_re = re.compile(
            r'(January|February|March|April|May|June|July|August|September|October|November|December)'
            r'\s+(\d{1,2})(?:,?\s+(\d{4}))?', re.IGNORECASE
        )
        time_re = re.compile(r'(\d{1,2}(?::\d{2})?\s*(?:am|pm))', re.IGNORECASE)
        # JSON-LD
        for script in soup.find_all('script', type='application/ld+json'):
            try:
                data = json.loads(script.string or '')
                items = data if isinstance(data, list) else [data]
                for item in items:
                    if 'Event' not in item.get('@type', ''):
                        continue
                    title_text = clean_text(item.get('name', ''))
                    start_date = item.get('startDate', '')
                    if not title_text or not start_date:
                        continue
                    try:
                        dt_clean = re.sub(r'[+-]\d{2}:\d{2}$', '', start_date)
                        event_date = datetime.strptime(dt_clean[:16], '%Y-%m-%dT%H:%M')
                    except Exception:
                        continue
                    if event_date < cutoff:
                        continue
                    key = f"{title_text.lower()}_{event_date.date()}"
                    if key in seen:
                        continue
                    seen.add(key)
                    events.append({
                        "id": create_event_id(title_text, event_date.isoformat(), source_name),
                        "title": title_text,
                        "date": event_date.isoformat(),
                        "location": "DPAC, 123 Vivian St, Durham, NC",
                        "description": clean_text(item.get('description', ''))[:200],
                        "source": source_name,
                        "url": item.get('url', f"{base_url}/events/"),
                        "latitude": 35.9942,
                        "longitude": -78.9030,
                    })
            except Exception:
                continue
        if not events:
            events = _parse_tribe_events(soup, source_name, f"{base_url}/events/",
                                         "DPAC, 123 Vivian St, Durham, NC", 35.9942, -78.9030, base_url)
        if not events:
            # DPAC renders plain <a href="/events/detail/..."> links with sibling <p> date text
            short_full_re = re.compile(
                r'(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun),?\s+'
                r'(January|February|March|April|May|June|July|August|September|October|November|December)'
                r'\s+(\d{1,2}),?\s+(\d{4})',
                re.IGNORECASE
            )
            for a_tag in soup.find_all('a', href=re.compile(r'/events/detail/')):
                title_text = clean_text(a_tag.get_text())
                # fall back to img alt "More Info for <Title>"
                if not title_text or len(title_text) < 4:
                    img = a_tag.find('img')
                    if img:
                        alt = img.get('alt', '')
                        title_text = clean_text(re.sub(r'^More Info for\s+', '', alt, flags=re.IGNORECASE))
                if not title_text or len(title_text) < 4:
                    continue
                event_url = a_tag.get('href', f"{base_url}/events/")
                if event_url.startswith('/'):
                    event_url = base_url + event_url
                # Collect text from surrounding context: parent + siblings
                parent = a_tag.parent or a_tag
                context_text = parent.get_text()
                dm = short_full_re.search(context_text) or date_re.search(context_text)
                if not dm:
                    # try grandparent
                    gp = parent.parent
                    if gp:
                        context_text = gp.get_text()
                        dm = short_full_re.search(context_text) or date_re.search(context_text)
                if not dm:
                    continue
                month = dm.group(1).title()
                day = dm.group(2)
                year = int(dm.group(3)) if dm.lastindex >= 3 and dm.group(3) else datetime.now().year
                tm = time_re.search(context_text)
                event_date = parse_date_time(month, day, year=year, time_str=tm.group(1) if tm else "7:30 pm")
                if not event_date or event_date < cutoff:
                    continue
                key = f"{title_text.lower()}_{event_date.date()}"
                if key in seen:
                    continue
                seen.add(key)
                events.append({
                    "id": create_event_id(title_text, event_date.isoformat(), source_name),
                    "title": title_text,
                    "date": event_date.isoformat(),
                    "location": "DPAC, 123 Vivian St, Durham, NC",
                    "description": "",
                    "source": source_name,
                    "url": event_url,
                    "latitude": 35.9942,
                    "longitude": -78.9030,
                })
        log_info(f"  ✓ Found {len(events)} events")
    except Exception as e:
        log_error(f"  ✗ DPAC error: {e}")
    return events


async def scrape_nc_museum_of_art(session: aiohttp.ClientSession) -> List[Dict]:
    """ncartmuseum.org — North Carolina Museum of Art, Raleigh."""
    log_info("Scraping NC Museum of Art...")
    events = []
    source_name = "NC Museum of Art"
    base_url = "https://ncartmuseum.org"
    try:
        for path in ["/events/", "/programs-events/", "/calendar/"]:
            ical_raw = await fetch_url(f"{base_url}{path}?ical=1", session)
            if ical_raw and 'BEGIN:VCALENDAR' in ical_raw:
                events = parse_ical_feed(
                    ical_raw, source_name,
                    "NC Museum of Art, 2110 Blue Ridge Rd, Raleigh, NC",
                    35.8027, -78.6893, f"{base_url}{path}"
                )
                if events:
                    log_info(f"  ✓ Found {len(events)} events via iCal")
                    return events
        html = await fetch_url(f"{base_url}/events/", session) or await fetch_with_geekflare(f"{base_url}/events/", session)
        if not html:
            return events
        soup = BeautifulSoup(html, 'html.parser')
        events = _parse_tribe_events(
            soup, source_name, f"{base_url}/events/",
            "NC Museum of Art, 2110 Blue Ridge Rd, Raleigh, NC",
            35.8027, -78.6893, base_url
        )
        log_info(f"  ✓ Found {len(events)} events")
    except Exception as e:
        log_error(f"  ✗ NC Museum of Art error: {e}")
    return events


async def scrape_cats_cradle(session: aiohttp.ClientSession) -> List[Dict]:
    """catscradle.com — Cat's Cradle live music venue in Carrboro."""
    log_info("Scraping Cat's Cradle (Carrboro)...")
    events = []
    source_name = "Cat's Cradle"
    base_url = "https://catscradle.com"
    location = "Cat's Cradle, 300 E Main St, Carrboro, NC"
    try:
        html = await fetch_url(f"{base_url}/events/", session)
        if not html:
            return events
        events = _parse_seated_events(html, source_name, location, 35.9094, -79.0758, base_url)
        if not events:
            soup = BeautifulSoup(html, 'html.parser')
            events = _parse_tribe_events(soup, source_name, f"{base_url}/events/", location, 35.9094, -79.0758, base_url)
        log_info(f"  ✓ Found {len(events)} Cat's Cradle events")
    except Exception as e:
        log_error(f"  ✗ Cat's Cradle error: {e}")
    return events


async def scrape_lincoln_theatre(session: aiohttp.ClientSession) -> List[Dict]:
    """lincolntheatre.com — Lincoln Theatre live music, Raleigh."""
    log_info("Scraping Lincoln Theatre (Raleigh)...")
    events = []
    source_name = "Lincoln Theatre"
    base_url = "https://www.lincolntheatre.com"
    location = "Lincoln Theatre, 126 E Cabarrus St, Raleigh, NC"
    try:
        html = await fetch_url(f"{base_url}/events/", session)
        if not html:
            return events
        events = _parse_seated_events(html, source_name, location, 35.7740, -78.6376, base_url)
        if not events:
            soup = BeautifulSoup(html, 'html.parser')
            events = _parse_tribe_events(soup, source_name, f"{base_url}/events/", location, 35.7740, -78.6376, base_url)
        log_info(f"  ✓ Found {len(events)} Lincoln Theatre events")
    except Exception as e:
        log_error(f"  ✗ Lincoln Theatre error: {e}")
    return events


async def scrape_duke_events(session: aiohttp.ClientSession) -> List[Dict]:
    """calendar.duke.edu — Duke University public events calendar."""
    log_info("Scraping Duke University events...")
    events = []
    source_name = "Duke Events"
    base_url = "https://calendar.duke.edu"
    try:
        # Duke calendar exposes iCal
        ical_url = f"{base_url}/events.ics?future=1"
        raw = await fetch_url(ical_url, session)
        if raw and 'BEGIN:VCALENDAR' in raw:
            events = parse_ical_feed(raw, source_name, "Duke University, Durham, NC", 35.9940, -78.8986, base_url)
            if events:
                log_info(f"  ✓ Found {len(events)} events via iCal")
                return events
        html = await fetch_url(f"{base_url}/events", session)
        if not html:
            return events
        soup = BeautifulSoup(html, 'html.parser')
        events = _parse_tribe_events(soup, source_name, f"{base_url}/events", "Duke University, Durham, NC", 35.9940, -78.8986, base_url)
        log_info(f"  ✓ Found {len(events)} events")
    except Exception as e:
        log_error(f"  ✗ Duke Events error: {e}")
    return events


CAMPUS_SKIP = {"Academic Calendar", "Career Development", "Student Recruitment and Admissions",
               "Information Session", "Workshops and Training", "Meetings and Conferences"}


async def _scrape_campus_calendar(session: aiohttp.ClientSession, source_name: str, base_url: str,
                                  campus: str, default_lat: float, default_lon: float) -> List[Dict]:
    """University calendars on Localist, from the public API: the next 120 days of in-person
    events open to the public (most listings are deadlines, staff training or student-only)."""
    log_info(f"Scraping {source_name}...")
    events = []
    cutoff = datetime.now() - timedelta(hours=2)
    try:
        for page in range(1, 9):
            if page > 1:
                await asyncio.sleep(1)   # their robots.txt Crawl-delay
            url = f"{base_url}/api/2/events?days=120&pp=100&distinct=true&page={page}"
            for wait in (0, 10, 30):   # ride out brief outages, but take a refusal as final
                await asyncio.sleep(wait)
                raw = await fetch_url(url, session, HONEST_HEADERS)
                if raw or FETCH_ERRORS.get(url) in ("status 401", "status 403"):
                    break
            if not raw:
                # "::warning::" shows the reason on the GitHub run's summary page
                print(f"::warning::{source_name} page {page} failed: {FETCH_ERRORS.get(url, 'empty reply')}", flush=True)
                break
            data = json.loads(raw)
            for item in (x["event"] for x in data.get("events", [])):
                filters = item.get("filters") or {}
                audience = {x["name"] for x in filters.get("event_target_audience") or []}
                tags = {x["name"] for key in ("event_topic", "event_types") for x in filters.get(key) or []}
                if item.get("experience") == "virtual" or item.get("private") or item.get("status") != "live":
                    continue
                if tags & CAMPUS_SKIP or (audience and not audience & {"General Public", "Open to all"}):
                    continue
                title = clean_text(item.get("title") or "")
                if not title or not item.get("event_instances") or re.match(r"(faculty|staff)\b", title, re.I):
                    continue
                instance = item["event_instances"][0]["event_instance"]
                event_date = datetime.strptime(instance["start"][:16], "%Y-%m-%dT%H:%M")   # local time
                if instance.get("all_day"):
                    event_date = event_date.replace(hour=19, minute=0)
                if event_date < cutoff:
                    continue
                geo = item.get("geo") or {}
                place = clean_text(item.get("location_name") or item.get("location") or "")
                if geo.get("city") and geo["city"].lower() not in place.lower():   # some are off campus
                    place = f"{place}, {geo['city']}, NC" if place else ""
                elif place and not geo.get("city") and "," not in place:
                    place = f"{place}, {campus}"
                events.append({
                    "id": create_event_id(title, event_date.isoformat(), source_name),
                    "title": title,
                    "date": event_date.isoformat(),
                    "location": place[:100] or campus,
                    "description": clean_text(item.get("description_text") or "")[:200],
                    "source": source_name,
                    "url": item.get("localist_url") or base_url,
                    "latitude": float(geo.get("latitude") or default_lat),
                    "longitude": float(geo.get("longitude") or default_lon),
                })
            if page >= (data.get("page") or {}).get("total", 1):
                break
        log_info(f"  ✓ Found {len(events)} events")
    except Exception as e:
        log_error(f"  ✗ {source_name} error: {e}")
    return events


async def scrape_unc_events(session: aiohttp.ClientSession) -> List[Dict]:
    """calendar.unc.edu — UNC Chapel Hill public events."""
    return await _scrape_campus_calendar(session, "UNC Events", "https://calendar.unc.edu",
                                         "UNC Chapel Hill, Chapel Hill, NC", 35.9132, -79.0558)


async def _fetch_tribe_rest(session: aiohttp.ClientSession, base_url: str, source_name: str,
                            default_location: str, lat: float, lon: float, limit: int = 30) -> List[Dict]:
    """Next `limit` events from The Events Calendar's JSON feed. Unlike the site's iCal export,
    which only covers the current month, this doesn't run dry at the end of each month."""
    now = datetime.now()
    raw = await fetch_url(
        f"{base_url}/wp-json/tribe/events/v1/events?per_page=50"
        f"&start_date={now:%Y-%m-%d}&end_date={now + timedelta(days=60):%Y-%m-%d}", session)
    if not raw:
        return []
    try:
        items = json.loads(raw).get("events", [])
    except Exception as e:
        log_warn(f"{source_name}: couldn't read the events feed: {e}")
        return []
    events, seen = [], set()
    for item in items:
        try:
            title = clean_text(BeautifulSoup(item.get("title", ""), "html.parser").get_text())
            event_date = datetime.strptime(item["start_date"], "%Y-%m-%d %H:%M:%S")
        except Exception:
            continue
        if item.get("all_day"):
            event_date = event_date.replace(hour=19, minute=0, second=0)  # same as parse_ical_feed
        key = f"{title.lower()}_{event_date.date()}"
        if not title or event_date < now - timedelta(hours=2) or key in seen:
            continue
        if "birthday party" in title.lower():   # private party bookings, not public events
            continue
        seen.add(key)
        description = BeautifulSoup(item.get("description") or "", "html.parser").get_text(" ")
        events.append({
            "id": create_event_id(title, event_date.isoformat(), source_name),
            "title": title,
            "date": event_date.isoformat(),
            "location": default_location[:100],
            "description": clean_text(description)[:200],
            "source": source_name,
            "url": item.get("url") or f"{base_url}/events/",
            "latitude": lat,
            "longitude": lon,
        })
        if len(events) >= limit:
            break
    return events


async def scrape_marbles_kids_museum(session: aiohttp.ClientSession) -> List[Dict]:
    """marbleskidsmuseum.org — Marbles Kids Museum, Raleigh."""
    log_info("Scraping Marbles Kids Museum...")
    events = []
    source_name = "Marbles Kids Museum"
    base_url = "https://www.marbleskidsmuseum.org"
    try:
        events = await _fetch_tribe_rest(session, base_url, source_name, "Marbles Kids Museum, 201 E Hargett St, Raleigh, NC", 35.7760, -78.6350)
        if events:
            log_info(f"  ✓ Found {len(events)} events via events feed")
            return events
        for path in ["/events/", "/calendar/", "/"]:
            ical_raw = await fetch_url(f"{base_url}{path}?ical=1", session)
            if ical_raw and 'BEGIN:VCALENDAR' in ical_raw:
                events = parse_ical_feed(
                    ical_raw, source_name,
                    "Marbles Kids Museum, 201 E Hargett St, Raleigh, NC",
                    35.7760, -78.6350, f"{base_url}/events/"
                )
                if events:
                    log_info(f"  ✓ Found {len(events)} events via iCal")
                    return events
        html = await fetch_url(f"{base_url}/events/", session)
        if not html:
            return events
        soup = BeautifulSoup(html, 'html.parser')
        events = _parse_tribe_events(
            soup, source_name, f"{base_url}/events/",
            "Marbles Kids Museum, 201 E Hargett St, Raleigh, NC",
            35.7760, -78.6350, base_url
        )
        log_info(f"  ✓ Found {len(events)} events")
    except Exception as e:
        log_error(f"  ✗ Marbles Kids Museum error: {e}")
    return events


async def scrape_morehead_planetarium(session: aiohttp.ClientSession) -> List[Dict]:
    """moreheadplanetarium.org — Morehead Planetarium & Science Center, Chapel Hill."""
    log_info("Scraping Morehead Planetarium...")
    events = []
    source_name = "Morehead Planetarium"
    base_url = "https://moreheadplanetarium.org"
    try:
        events = await _fetch_tribe_rest(session, base_url, source_name, "Morehead Planetarium, 250 E Franklin St, Chapel Hill, NC", 35.9133, -79.0521)
        if events:
            log_info(f"  ✓ Found {len(events)} events via events feed")
            return events
        for path in ["/events/", "/shows/", "/calendar/"]:
            ical_raw = await fetch_url(f"{base_url}{path}?ical=1", session)
            if ical_raw and 'BEGIN:VCALENDAR' in ical_raw:
                events = parse_ical_feed(
                    ical_raw, source_name,
                    "Morehead Planetarium, 250 E Franklin St, Chapel Hill, NC",
                    35.9133, -79.0521, f"{base_url}{path}"
                )
                if events:
                    log_info(f"  ✓ Found {len(events)} events via iCal")
                    return events
        html = await fetch_url(f"{base_url}/events/", session)
        if not html:
            return events
        soup = BeautifulSoup(html, 'html.parser')
        events = _parse_tribe_events(
            soup, source_name, f"{base_url}/events/",
            "Morehead Planetarium, 250 E Franklin St, Chapel Hill, NC",
            35.9133, -79.0521, base_url
        )
        log_info(f"  ✓ Found {len(events)} events")
    except Exception as e:
        log_error(f"  ✗ Morehead Planetarium error: {e}")
    return events


async def scrape_nc_state_events(session: aiohttp.ClientSession) -> List[Dict]:
    """calendar.ncsu.edu — NC State University public events."""
    return await _scrape_campus_calendar(session, "NC State Events", "https://calendar.ncsu.edu",
                                         "NC State University, Raleigh, NC", 35.7847, -78.6821)


async def scrape_eventbrite_triangle(session: aiohttp.ClientSession) -> List[Dict]:
    """Eventbrite listings for Raleigh, Durham, and Chapel Hill."""
    log_info("Scraping Eventbrite Triangle area...")
    events = []
    source_name = "Eventbrite"
    urls = [
        "https://www.eventbrite.com/d/nc--raleigh/events/",
        "https://www.eventbrite.com/d/nc--durham/events/",
        "https://www.eventbrite.com/d/nc--chapel-hill/events/",
    ]
    # Coordinates indexed by URL
    coords = {
        "nc--raleigh":     (35.7796, -78.6382, "Raleigh, NC"),
        "nc--durham":      (35.9940, -78.8986, "Durham, NC"),
        "nc--chapel-hill": (35.9132, -79.0558, "Chapel Hill, NC"),
    }
    try:
        cutoff = datetime.now() - timedelta(hours=2)
        seen = set()
        for url in urls:
            city_key = next((k for k in coords if k in url), None)
            lat, lon, default_loc = coords.get(city_key, (35.7796, -78.6382, "Triangle, NC"))
            html = await fetch_url(url, session)
            if not html or len(html) < 1000 or any(x in html for x in ['Verify you are a human', 'cf-challenge', 'Just a moment']):
                html = await fetch_with_geekflare(url, session)
            if not html or len(html) < 1000:
                continue
            for jsonld_str in re.findall(
                r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>(.*?)</script>',
                html, re.DOTALL | re.IGNORECASE
            ):
                try:
                    data = json.loads(jsonld_str.strip())
                    items = data if isinstance(data, list) else [data]
                    for item in items:
                        if not isinstance(item, dict) or 'Event' not in item.get('@type', ''):
                            continue
                        title_text = clean_text(item.get('name', ''))
                        if not title_text or len(title_text) < 4:
                            continue
                        start_date = item.get('startDate', '')
                        if not start_date:
                            continue
                        try:
                            dt_clean = re.sub(r'[+-]\d{2}:\d{2}$', '', start_date)
                            event_date = datetime.strptime(dt_clean[:16], '%Y-%m-%dT%H:%M')
                        except Exception:
                            continue
                        if event_date < cutoff:
                            continue
                        location = default_loc
                        loc_obj = item.get('location', {})
                        if isinstance(loc_obj, dict):
                            venue_name = clean_text(loc_obj.get('name', ''))
                            addr_obj = loc_obj.get('address', {})
                            if isinstance(addr_obj, dict):
                                parts = [p for p in [venue_name, addr_obj.get('streetAddress', ''), addr_obj.get('addressLocality', ''), addr_obj.get('addressRegion', '')] if p]
                                if parts:
                                    location = ', '.join(parts)[:100]
                            elif venue_name:
                                location = venue_name
                        key = f"{title_text.lower()}_{event_date.date()}"
                        if key in seen:
                            continue
                        seen.add(key)
                        events.append({
                            "id": create_event_id(title_text, event_date.isoformat(), source_name),
                            "title": title_text,
                            "date": event_date.isoformat(),
                            "location": location,
                            "description": clean_text(item.get('description', ''))[:200],
                            "source": source_name,
                            "url": item.get('url', url),
                            "latitude": lat,
                            "longitude": lon,
                        })
                except Exception:
                    continue
        if events:
            log_info(f"  ✓ Found {len(events)} Eventbrite events")
        else:
            log_warn("  ⚠ Eventbrite: no events found (bot protection likely active)")
    except Exception as e:
        log_error(f"  ✗ Eventbrite error: {e}")
    return events


async def scrape_americantowns_triangle(session: aiohttp.ClientSession) -> List[Dict]:
    """AmericanTowns event listings for Wake, Durham, and Orange counties."""
    log_info("Scraping AmericanTowns Triangle counties...")
    events = []
    source_name = "AmericanTowns"
    counties = [
        ("https://www.americantowns.com/wake-county-nc/events/",   "AmericanTowns Wake",   35.7796, -78.6382, "Wake County, NC"),
        ("https://www.americantowns.com/durham-county-nc/events/", "AmericanTowns Durham", 35.9940, -78.8986, "Durham County, NC"),
        ("https://www.americantowns.com/orange-county-nc/events/", "AmericanTowns Orange", 35.9132, -79.0558, "Orange County, NC"),
    ]
    cutoff = datetime.now() - timedelta(hours=2)
    date_re = re.compile(
        r'(January|February|March|April|May|June|July|August|September|October|November|December)'
        r'\s+(\d{1,2})(?:,?\s+(\d{4}))?', re.IGNORECASE
    )
    for url, label, lat, lon, default_loc in counties:
        html = await fetch_url(url, session)
        if not html:
            html = await fetch_with_geekflare(url, session)
        if not html:
            continue
        try:
            soup = BeautifulSoup(html, 'html.parser')
            seen = set()
            event_items = (
                soup.find_all("div", class_=lambda c: c and "event" in c.lower())
                or soup.find_all("li", class_=lambda c: c and "event" in c.lower())
                or soup.find_all("article", class_=lambda c: c and "event" in c.lower())
            )
            if event_items:
                for item in event_items:
                    title_el = item.find("h2") or item.find("h3") or item.find("h4") or item.find(class_=lambda c: c and "title" in c.lower())
                    if not title_el:
                        continue
                    title = title_el.get_text(strip=True)
                    if not title:
                        continue
                    date_el = item.find("time") or item.find(class_=lambda c: c and "date" in c.lower())
                    date_str = (date_el.get("datetime", "") or date_el.get_text(strip=True)) if date_el else ""
                    event_date = None
                    for fmt in ["%Y-%m-%dT%H:%M:%S", "%Y-%m-%d", "%B %d, %Y", "%b %d, %Y"]:
                        try:
                            event_date = datetime.strptime(date_str.strip(), fmt)
                            break
                        except ValueError:
                            continue
                    if not event_date:
                        dm = date_re.search(item.get_text())
                        if dm:
                            event_date = parse_date_time(dm.group(1), dm.group(2), int(dm.group(3)) if dm.group(3) else None)
                    if not event_date or event_date < cutoff:
                        continue
                    key = f"{title.lower()}_{event_date.date()}"
                    if key in seen:
                        continue
                    seen.add(key)
                    link_el = item.find("a", href=True)
                    link = link_el["href"] if link_el else url
                    if link and link.startswith("/"):
                        link = f"https://www.americantowns.com{link}"
                    events.append({
                        "id": create_event_id(title, event_date.isoformat(), label),
                        "title": title,
                        "date": event_date.isoformat(),
                        "location": default_loc,
                        "description": "",
                        "source": label,
                        "url": link,
                        "latitude": lat,
                        "longitude": lon,
                    })
            if not event_items or not events:
                # Plain date regex fallback
                for month, day, year_str in re.findall(
                    r'(January|February|March|April|May|June|July|August|September|October|November|December)\s+(\d{1,2})(?:,?\s+(\d{4}))?',
                    html, re.IGNORECASE
                )[:20]:
                    year = int(year_str) if year_str else None
                    event_date = parse_date_time(month, day, year)
                    if event_date and event_date >= cutoff:
                        events.append({
                            "id": create_event_id(f"Event {month} {day}", event_date.isoformat(), label),
                            "title": f"Local Event — {default_loc}",
                            "date": event_date.isoformat(),
                            "location": default_loc,
                            "description": "",
                            "source": label,
                            "url": url,
                            "latitude": lat,
                            "longitude": lon,
                        })
            log_info(f"  ✓ {label}: {len(events)} events so far")
        except Exception as e:
            log_error(f"  ✗ {label} parse error: {e}")
    return events


async def scrape_raleigh_little_theatre(session: aiohttp.ClientSession) -> List[Dict]:
    """raleighlittletheatre.org — oldest community theatre in NC."""
    log_info("Scraping Raleigh Little Theatre...")
    events = []
    source_name = "Raleigh Little Theatre"
    base_url = "https://raleighlittletheatre.org"
    location = "Raleigh Little Theatre, 301 Pogue St, Raleigh, NC"
    try:
        # RLT uses /shows/ for their season listing (not /events/?ical=1)
        for path in ["/shows/", "/events/"]:
            html = await fetch_url(f"{base_url}{path}", session)
            if not html:
                continue
            # Try iCal param first
            ical_raw = await fetch_url(f"{base_url}{path}?ical=1", session)
            if ical_raw and 'BEGIN:VCALENDAR' in ical_raw:
                events = parse_ical_feed(ical_raw, source_name, location, 35.7860, -78.6580, f"{base_url}{path}")
                if events:
                    log_info(f"  ✓ Found {len(events)} events via iCal")
                    return events
            parsed = _parse_show_run_events(html, source_name, location, 35.7860, -78.6580, base_url, r'/shows?/')
            if parsed:
                events.extend(parsed)
                break
            soup = BeautifulSoup(html, 'html.parser')
            tribe = _parse_tribe_events(soup, source_name, f"{base_url}{path}", location, 35.7860, -78.6580, base_url)
            if tribe:
                events.extend(tribe)
                break
        log_info(f"  ✓ Found {len(events)} Raleigh Little Theatre events")
    except Exception as e:
        log_error(f"  ✗ Raleigh Little Theatre error: {e}")
    return events


async def scrape_playmakers_theatre(session: aiohttp.ClientSession) -> List[Dict]:
    """playmakersrep.org — PlayMakers Repertory Company, Chapel Hill."""
    log_info("Scraping PlayMakers Repertory Company...")
    events = []
    source_name = "PlayMakers Rep"
    base_url = "https://playmakersrep.org"
    location = "PlayMakers Repertory, Paul Green Theatre, Chapel Hill, NC"
    try:
        now = datetime.now()
        # Try current and upcoming seasons
        seasons = [
            f"{now.year}-{now.year + 1}",
            f"{now.year - 1}-{now.year}",
        ]
        for season in seasons:
            html = await fetch_url(f"{base_url}/season/{season}/", session)
            if html and len(html) > 500:
                parsed = _parse_show_run_events(html, source_name, location, 35.9052, -79.0505, base_url, r'/show/')
                if parsed:
                    events.extend(parsed)
                    break
        if not events:
            # Fallback to generic events page
            html = await fetch_url(f"{base_url}/events/", session)
            if html:
                soup = BeautifulSoup(html, 'html.parser')
                events = _parse_tribe_events(soup, source_name, f"{base_url}/events/", location, 35.9052, -79.0505, base_url)
        log_info(f"  ✓ Found {len(events)} PlayMakers events")
    except Exception as e:
        log_error(f"  ✗ PlayMakers Rep error: {e}")
    return events


async def scrape_artspace_raleigh(session: aiohttp.ClientSession) -> List[Dict]:
    """artspacenc.org — Artspace, downtown Raleigh, from its events feed (always the next 10)."""
    log_info("Scraping Artspace Raleigh...")
    events = []
    source_name = "Artspace Raleigh"
    try:
        feed = await fetch_url("https://artspacenc.org/events/feed/", session, HONEST_HEADERS)
        cutoff = datetime.now() - timedelta(hours=2)
        for item in re.findall(r"<item>(.*?)</item>", feed or "", re.S):
            def field(tag):
                m = re.search(rf"<{tag}>(.*?)</{tag}>", item, re.S)
                text = re.sub(r"^\s*<!\[CDATA\[(.*)\]\]>\s*$", r"\1", m.group(1), flags=re.S) if m else ""
                return html_unescape(text).strip()
            title = clean_text(re.sub(r"<[^>]+>", " ", field("title")))
            if not title or re.search(r"\bclosed\b", title, re.I):   # holiday closures are listed too
                continue
            try:
                event_date = datetime.strptime(field("mec:startDate"), "%Y-%m-%d")
            except ValueError:
                continue
            try:
                start = datetime.strptime(field("mec:startHour").upper(), "%I:%M %p")
                event_date = event_date.replace(hour=start.hour, minute=start.minute)
            except ValueError:   # all day
                event_date = event_date.replace(hour=19)
            if event_date < cutoff:
                continue
            events.append({
                "id": create_event_id(title, event_date.isoformat(), source_name),
                "title": title,
                "date": event_date.isoformat(),
                "location": "Artspace, 201 E Davie St, Raleigh, NC",
                "description": "",
                "source": source_name,
                "url": field("link") or "https://artspacenc.org/calendar/",
                "latitude": 35.7773,
                "longitude": -78.6358,
            })
        log_info(f"  ✓ Found {len(events)} Artspace events")
    except Exception as e:
        log_error(f"  ✗ Artspace error: {e}")
    return events


async def scrape_carolina_hurricanes(session: aiohttp.ClientSession) -> List[Dict]:
    """Carolina Hurricanes home game schedule via NHL API (no key required)."""
    log_info("Scraping Carolina Hurricanes schedule...")
    events = []
    source_name = "Carolina Hurricanes"
    try:
        now = datetime.now()
        cutoff = now - timedelta(hours=2)
        seen = set()
        # Fetch current month + next 8 months to cover full season
        for offset in range(9):
            month_dt = now.replace(day=1) + timedelta(days=offset * 31)
            ym = month_dt.strftime('%Y-%m')
            url = f"https://api-web.nhle.com/v1/club-schedule/CAR/month/{ym}"
            raw = await fetch_url(url, session, extra_headers={'Accept': 'application/json'})
            if not raw:
                continue
            try:
                data = json.loads(raw)
            except Exception:
                continue
            for game in data.get('games', []):
                # Only home games
                if game.get('homeTeam', {}).get('abbrev', '') != 'CAR':
                    continue
                start_utc = game.get('startTimeUTC', '')
                game_date_str = game.get('gameDate', '')
                if not start_utc and not game_date_str:
                    continue
                try:
                    if start_utc:
                        # Convert UTC to Eastern (UTC-4 summer, UTC-5 winter)
                        game_dt = datetime.strptime(start_utc[:16], '%Y-%m-%dT%H:%M')
                        eastern_offset = -4 if 3 <= game_dt.month <= 10 else -5
                        game_dt = game_dt + timedelta(hours=eastern_offset)
                    else:
                        game_dt = datetime.strptime(game_date_str, '%Y-%m-%d')
                        game_dt = game_dt.replace(hour=19, minute=0)
                except Exception:
                    continue
                if game_dt < cutoff:
                    continue
                away_place = game.get('awayTeam', {}).get('placeName', {}).get('default', '')
                away_name = game.get('awayTeam', {}).get('commonName', {}).get('default', '')
                opponent = away_place or away_name or 'Opponent'
                game_type = game.get('gameType', 2)
                type_label = "Playoff Game" if game_type == 3 else "vs."
                title = f"Carolina Hurricanes {type_label} {opponent}"
                key = f"{title.lower()}_{game_dt.date()}"
                if key in seen:
                    continue
                seen.add(key)
                venue = game.get('venue', {}).get('default', 'Lenovo Center')
                events.append({
                    "id": create_event_id(title, game_dt.isoformat(), source_name),
                    "title": title,
                    "date": game_dt.isoformat(),
                    "location": f"{venue}, Raleigh, NC",
                    "description": "Carolina Hurricanes NHL hockey game.",
                    "source": source_name,
                    "url": "https://www.nhl.com/hurricanes/schedule",
                    "latitude": 35.8033,
                    "longitude": -78.7228,
                })
        log_info(f"  ✓ Found {len(events)} Hurricanes home games")
    except Exception as e:
        log_error(f"  ✗ Carolina Hurricanes error: {e}")
    return events


def _parse_booth_events(html: str, now: datetime) -> List[Dict]:
    """Koka Booth's event cards. Dates have no year ("Sat, May 08" or "Sat, Nov 21 - sun, Jan 10")."""
    events = []
    today = now.replace(hour=0, minute=0, second=0, microsecond=0)

    def on_or_after(day_text: str, earliest: datetime) -> Optional[datetime]:
        m = re.search(r"([A-Za-z]{3})[a-z]*\.?\s+(\d{1,2})\s*$", day_text.strip())
        for year in range(earliest.year, earliest.year + 2):
            try:
                day = datetime.strptime(f"{m.group(1)} {m.group(2)} {year}", "%b %d %Y")
            except (AttributeError, ValueError):
                continue
            if day >= earliest:
                return day
        return None

    def show_time(text: str) -> tuple:
        m = re.search(r"Show:\s*(\d{1,2})(?::(\d{2}))?\s*(am|pm)", text, re.I)
        if not m or (m.group(1) == "12" and m.group(3).lower() == "am"):   # 12 am means "not set"
            return 19, 0
        return int(m.group(1)) % 12 + (12 if m.group(3).lower() == "pm" else 0), int(m.group(2) or 0)

    for card in BeautifulSoup(html, "html.parser").select(".eventMainWrapper"):
        title_el = card.select_one(".rhp-event__title--grid")
        date_el = card.select_one(".eventDateListTop")
        title = clean_text(title_el.get_text(" ")) if title_el else ""
        if not title or not date_el:
            continue
        date_text = clean_text(date_el.get_text(" "))
        parts = re.split(r"\s+[-–]\s+", date_text)
        end = on_or_after(parts[-1], today)
        if not end:
            continue
        shows, note = [], ""
        if len(parts) == 1:
            weekday = date_text[:3].lower()
            if weekday.isalpha() and "," in date_text and end.strftime("%a").lower() != weekday:
                continue   # a past show still listed, not one a year from now
            hour, minute = show_time(card.get_text(" "))
            shows = [end.replace(hour=hour, minute=minute)]
        else:   # a series: its own dates if they have times, otherwise one entry for the whole run
            start = on_or_after(parts[0], end - timedelta(days=364))
            for row in card.select(".rhp-event-series-individual"):
                day_el, time_el = row.select_one(".rhp-event-series-date"), row.select_one(".rhp-event-series-time")
                day = on_or_after(day_el.get_text(), start) if day_el and start else None
                if day and time_el and today <= day <= end and not re.search(r"12\s*am", time_el.get_text(), re.I):
                    hour, minute = show_time(time_el.get_text())
                    shows.append(day.replace(hour=hour, minute=minute))
            if not shows:
                shows = [max(start or today, today).replace(hour=19)]
                note = f"Runs {date_text.title()}. Check the website for open days and hours."
        link = card.select_one("a.url[href^=http]")
        for show in shows:
            if show < now - timedelta(hours=2):
                continue
            events.append({
                "id": create_event_id(title, show.isoformat(), "Booth Amphitheatre"),
                "title": title,
                "date": show.isoformat(),
                "location": "Koka Booth Amphitheatre, 8003 Regency Pkwy, Cary, NC",
                "description": note,
                "source": "Booth Amphitheatre",
                "url": link["href"] if link else "https://www.boothamphitheatre.com/events/",
                "latitude": 35.7916,
                "longitude": -78.8152,
            })
    return events


async def scrape_booth_amphitheatre(session: aiohttp.ClientSession) -> List[Dict]:
    """boothamphitheatre.com — Koka Booth Amphitheatre, Cary."""
    log_info("Scraping Booth Amphitheatre (Cary)...")
    try:
        html = await fetch_url("https://www.boothamphitheatre.com/events/", session, HONEST_HEADERS)
        events = _parse_booth_events(html or "", datetime.now())
        log_info(f"  ✓ Found {len(events)} Booth Amphitheatre events")
        return events
    except Exception as e:
        log_error(f"  ✗ Booth Amphitheatre error: {e}")
    return []


async def scrape_red_hat_amphitheater(session: aiohttp.ClientSession) -> List[Dict]:
    """redhatamphitheater.com — Red Hat Amphitheater, downtown Raleigh (the next 12 shows)."""
    log_info("Scraping Red Hat Amphitheater (Raleigh)...")
    try:
        html = await fetch_url("https://www.redhatamphitheater.com/events", session, HONEST_HEADERS)
        events = _parse_event_cards(html or "", set(), RED_HAT_VENUE)
        log_info(f"  ✓ Found {len(events)} Red Hat Amphitheater events")
        return events
    except Exception as e:
        log_error(f"  ✗ Red Hat Amphitheater error: {e}")
    return []


async def scrape_motorco(session: aiohttp.ClientSession) -> List[Dict]:
    """motorcomusic.com — Motorco Music Hall, Durham."""
    log_info("Scraping Motorco Music Hall (Durham)...")
    events = []
    source_name = "Motorco Music Hall"
    base_url = "https://motorcomusic.com"
    location = "Motorco Music Hall, 723 Rigsbee Ave, Durham, NC"
    try:
        for path in ["/calendar/", "/events/"]:
            ical_raw = await fetch_url(f"{base_url}{path}?ical=1", session)
            if ical_raw and 'BEGIN:VCALENDAR' in ical_raw:
                events = parse_ical_feed(ical_raw, source_name, location, 35.9977, -78.9047, f"{base_url}{path}")
                if events:
                    log_info(f"  ✓ Found {len(events)} events via iCal")
                    return events
            html = await fetch_url(f"{base_url}{path}", session)
            if not html:
                continue
            events = _parse_seated_events(html, source_name, location, 35.9977, -78.9047, base_url)
            if not events:
                soup = BeautifulSoup(html, 'html.parser')
                events = _parse_tribe_events(soup, source_name, f"{base_url}{path}", location, 35.9977, -78.9047, base_url)
            if events:
                break
        log_info(f"  ✓ Found {len(events)} Motorco events")
    except Exception as e:
        log_error(f"  ✗ Motorco error: {e}")
    return events


async def scrape_durham_bulls(session: aiohttp.ClientSession) -> List[Dict]:
    """Durham Bulls home game schedule via MLB stats API (no key required)."""
    log_info("Scraping Durham Bulls home games...")
    events = []
    source_name = "Durham Bulls"
    try:
        now = datetime.now()
        start_date = now.strftime('%Y-%m-%d')
        end_date = (now + timedelta(days=120)).strftime('%Y-%m-%d')
        # Durham Bulls team ID = 234 in the MLB stats system (Triple-A affiliate)
        url = (
            f"https://statsapi.mlb.com/api/v1/schedule"
            f"?teamId=234&sportId=11&startDate={start_date}&endDate={end_date}"
            f"&hydrate=team,venue&gameTypes=R,F,D,L,W"
        )
        raw = await fetch_url(url, session, extra_headers={'Accept': 'application/json'})
        if not raw:
            return events
        data = json.loads(raw)
        cutoff = now - timedelta(hours=2)
        seen = set()
        for date_entry in data.get('dates', []):
            for game in date_entry.get('games', []):
                home = game.get('teams', {}).get('home', {}).get('team', {})
                if 'Durham' not in home.get('name', ''):
                    continue
                game_date_str = game.get('gameDate', '')
                if not game_date_str:
                    continue
                try:
                    # gameDate is UTC ISO format, display as-is (local time TBD)
                    game_date = datetime.strptime(game_date_str[:16], '%Y-%m-%dT%H:%M')
                except Exception:
                    continue
                if game_date < cutoff:
                    continue
                away = game.get('teams', {}).get('away', {}).get('team', {}).get('name', 'Opponent')
                title = f"Durham Bulls vs. {away}"
                key = f"{title.lower()}_{game_date.date()}"
                if key in seen:
                    continue
                seen.add(key)
                venue_name = game.get('venue', {}).get('name', 'Durham Bulls Athletic Park')
                events.append({
                    "id": create_event_id(title, game_date.isoformat(), source_name),
                    "title": title,
                    "date": game_date.isoformat(),
                    "location": f"{venue_name}, Durham, NC",
                    "description": "Durham Bulls minor league baseball — Triple-A affiliate of the Tampa Bay Rays.",
                    "source": source_name,
                    "url": "https://www.milb.com/durham",
                    "latitude": 35.9883,
                    "longitude": -78.8986,
                })
        log_info(f"  ✓ Found {len(events)} Durham Bulls home games")
    except Exception as e:
        log_error(f"  ✗ Durham Bulls error: {e}")
    return events


# ─────────────────────────────────────────────
# Manual Events
# ─────────────────────────────────────────────
def load_manual_events() -> List[Dict]:
    try:
        with open(MANUAL_EVENTS_FILE, "r") as f:
            data = json.load(f)
        return data if isinstance(data, list) else data.get("events", [])
    except FileNotFoundError:
        return []
    except Exception as e:
        log_error(f"  ✗ Could not load manual_events.json: {e}")
        return []


async def scrape_manual_events(session: aiohttp.ClientSession) -> List[Dict]:
    log_info("Loading manual events...")
    events = []
    try:
        raw_events = load_manual_events()
        cutoff = datetime.now() - timedelta(hours=2)
        date_formats = [
            "%Y-%m-%dT%H:%M:%S", "%B %d, %Y at %I:%M %p",
            "%B %d, %Y at %I %p", "%B %d, %Y", "%Y-%m-%d",
        ]
        for event in raw_events:
            if not event.get("title") or not event.get("date"):
                continue
            event_date = None
            for fmt in date_formats:
                try:
                    event_date = datetime.strptime(event["date"].strip(), fmt)
                    break
                except ValueError:
                    continue
            if not event_date or event_date < cutoff:
                continue
            event["date"] = event_date.isoformat()
            event.setdefault("id", create_event_id(event["title"], event["date"], "Manual"))
            event.setdefault("source", "Manual")
            event.setdefault("url", "")
            event.setdefault("description", "")
            event.setdefault("location", "Triangle, NC")
            event.setdefault("latitude", 35.7796)
            event.setdefault("longitude", -78.6382)
            events.append(event)
        log_info(f"  ✓ Loaded {len(events)} manual events")
    except Exception as e:
        log_error(f"  ✗ Error loading manual events: {e}")
    return events


# ─────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────
async def main():
    print("=" * 60)
    print("Triangle Happenings — Event Scraper Starting")
    print("=" * 60)

    all_events: List[Dict] = []

    scrapers = [
        ("Manual Events",           scrape_manual_events),
        ("Visit Raleigh",           scrape_visit_raleigh),
        ("Indy Week",               scrape_indy_week),
        ("Visit Durham",            scrape_visit_durham),
        ("DPAC",                    scrape_dpac),
        ("NC Museum of Art",        scrape_nc_museum_of_art),
        ("Cat's Cradle",            scrape_cats_cradle),
        ("Lincoln Theatre",         scrape_lincoln_theatre),
        ("Duke Events",             scrape_duke_events),
        ("UNC Events",              scrape_unc_events),
        ("NC State Events",         scrape_nc_state_events),
        ("Marbles Kids Museum",     scrape_marbles_kids_museum),
        ("Morehead Planetarium",    scrape_morehead_planetarium),
        ("Raleigh Little Theatre",  scrape_raleigh_little_theatre),
        ("PlayMakers Rep",          scrape_playmakers_theatre),
        ("Artspace Raleigh",        scrape_artspace_raleigh),
        ("Durham Bulls",            scrape_durham_bulls),
        ("Carolina Hurricanes",     scrape_carolina_hurricanes),
        ("Booth Amphitheatre",      scrape_booth_amphitheatre),
        ("Red Hat Amphitheater",    scrape_red_hat_amphitheater),
    ]

    # Load previous source counts and zero-strike counts for regression detection
    prev_counts: Dict[str, int] = {}
    zero_strikes: Dict[str, int] = {}   # how many consecutive runs a source has returned 0
    try:
        with open(OUTPUT_FILE) as f:
            prev_data = json.load(f)
        prev_counts = prev_data.get("source_counts", {})
        zero_strikes = prev_data.get("zero_strikes", {})
    except Exception:
        pass

    source_counts: Dict[str, int] = {}
    async with aiohttp.ClientSession() as session:
        for source_name, scraper_func in scrapers:
            try:
                events = await scraper_func(session)
                all_events.extend(events)
                source_counts[source_name] = len(events)
                print(f"  → {source_name}: {len(events)} events")
            except Exception as e:
                log_error(f"  ✗ {source_name} failed: {e}")
                source_counts[source_name] = 0

    print("\nDeduplication...")
    original_count = len(all_events)
    all_events = deduplicate_events(all_events)
    removed = original_count - len(all_events)
    print(f"  ✓ Removed {removed} duplicates" if removed else "  ✓ No duplicates found")

    all_events.sort(key=lambda x: x["date"])
    now = datetime.now()
    cutoff = now + timedelta(days=365)
    all_events = [
        e for e in all_events
        if datetime.fromisoformat(e["date"]) >= now - timedelta(hours=2)
        and datetime.fromisoformat(e["date"]) <= cutoff
    ]
    print(f"  • Filtered to {len(all_events)} future events (next 365 days)")
    all_events, trimmed = trim_repeats(all_events)
    print(f"  • Trimmed {len(trimmed)} later dates of repeating events")

    # Sources that are exempt from regression alerts (expected to be 0 sometimes)
    exempt = {"Manual Events", "Eventbrite Triangle", "Indy Week"}

    # Update consecutive-zero-strike counters
    current_strikes: Dict[str, int] = {}
    for name, _ in scrapers:
        count = source_counts.get(name, 0)
        # Keep counting once a source is down (its previous count is 0 from then on).
        if count == 0 and name not in exempt and (prev_counts.get(name, 0) >= 3 or zero_strikes.get(name, 0) > 0):
            current_strikes[name] = zero_strikes.get(name, 0) + 1
        else:
            current_strikes[name] = 0

    output = {
        "events": all_events,
        "last_updated": now.isoformat(),
        "total_events": len(all_events),
        "sources": [name for name, _ in scrapers],
        "source_counts": source_counts,
        "zero_strikes": current_strikes,
        # Not shown in the app; saved so these pages aren't downloaded again every run
        "trimmed_events": [e for e in trimmed if e["source"] in ("Visit Raleigh", "Visit Durham")],
    }

    os.makedirs(os.path.dirname(os.path.abspath(OUTPUT_FILE)), exist_ok=True)
    with open(OUTPUT_FILE, "w") as f:
        json.dump(output, f, indent=2)

    print(f"\n✓ Saved {len(all_events)} events → triangle_happenings.json")

    # ── Health report ─────────────────────────────────────────────
    regressions = []
    print("\n" + "=" * 60)
    print("SCRAPER HEALTH REPORT")
    print("=" * 60)
    print(f"{'Source':<30} {'Now':>6} {'Prev':>6} {'Strike':>6}  Status")
    print("-" * 65)
    for name, _ in scrapers:
        count  = source_counts.get(name, 0)
        prev   = prev_counts.get(name, None)
        strike = current_strikes.get(name, 0)
        if prev is None:
            status = "NEW"
        elif count == 0 and strike > 2 and name not in exempt:
            status = f"🔴 STILL DOWN ({strike} runs)"   # already alerted; don't fail every run
        elif count == 0 and strike == 2 and name not in exempt:
            # Alert once, after 2 consecutive zero runs (avoids single-run network blips)
            status = "🔴 BROKEN"
            regressions.append((name, prev))
        elif count == 0 and strike == 1 and name not in exempt:
            status = "⚠ WARN (1 zero run)"
        elif count < prev * 0.25 and prev >= 10 and name not in exempt:
            status = f"⚠ LOW ({count} vs {prev} last run)"
            regressions.append((name, prev))
        elif count == 0:
            status = "EMPTY"
        else:
            status = "✅ OK"
        prev_str = str(prev) if prev is not None else "—"
        print(f"  {name:<28} {count:>6} {prev_str:>6} {strike:>6}  {status}")

    # Write GitHub Actions step summary if running in CI
    summary_file = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_file:
        with open(summary_file, "a") as sf:
            sf.write("## Triangle Happenings Scraper Health\n\n")
            sf.write(f"**Total events:** {len(all_events)}  \n")
            sf.write(f"**Run at:** {now.strftime('%Y-%m-%d %H:%M UTC')}\n\n")
            sf.write("| Source | Events | Prev | Strikes | Status |\n")
            sf.write("|--------|-------:|-----:|--------:|--------|\n")
            for name, _ in scrapers:
                count  = source_counts.get(name, 0)
                prev   = prev_counts.get(name, None)
                strike = current_strikes.get(name, 0)
                prev_str = str(prev) if prev is not None else "—"
                if name in [r[0] for r in regressions]:
                    status = "🔴 BROKEN" if count == 0 else "🟠 Low"
                elif strike > 2:
                    status = "🔴 Still down"
                elif strike == 1:
                    status = "🟡 Warning"
                elif count == 0:
                    status = "⚪ Empty"
                else:
                    status = "🟢 OK"
                sf.write(f"| {name} | {count} | {prev_str} | {strike} | {status} |\n")
            if regressions:
                sf.write(f"\n### ⚠️ {len(regressions)} broken source(s)\n\n")
                for name, prev in regressions:
                    sf.write(f"- **{name}** had {prev} events last run, now {source_counts.get(name, 0)}\n" if source_counts.get(name, 0)
                             else f"- **{name}** has returned 0 events for 2 runs in a row\n")

    if regressions:
        print("\n" + "=" * 60)
        print(f"ERROR: {len(regressions)} scraper(s) need a look:")
        for name, prev in regressions:
            print(f"  • {name} — now {source_counts.get(name, 0)} events ({prev} last run)")
        print("=" * 60)
        import sys
        sys.exit(1)

    print("=" * 60)


if __name__ == "__main__":
    asyncio.run(main())
