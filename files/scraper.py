from __future__ import annotations

"""
scraper.py  ──  Phase 1 missing-draw fetcher

Sources (verified against real HTML from each site):

  CA  https://www.lottery.net/california/superlotto-plus/numbers/YYYY
      Balls: <li class="ball"> x5 (sorted), <li class="mega-ball">
      Date:  from Prize Payout href  /numbers/MM-DD-YYYY

  MM  https://www.lottery.net/mega-millions/numbers/YYYY
      Balls: <li class="ball"> x5 (sorted), <li class="mega-ball">
      Date:  from Prize Payouts href  /numbers/MM-DD-YYYY
      Handles both div.latestResults and div.previousResults blocks

  FL  https://www.lottonumbers.com/florida-lotto/numbers/YYYY
      Balls: <li class="ball ball"> x6  (all main, no separate bonus)
      Date:  td.date-row  "Wed, Feb 18 2026"

  PB  https://www.coloradolottery.com/en/games/powerball/drawings/YYYY-MM/
  PD  (same page, Double Play section)
      Balls: <p class="draw"><span> x5, <p class="extra"><span> = bonus
      Date:  from href  /drawings/YYYY-MM-DD/
      Month-based pagination; all months listed in <select class="go-to-month">

Background thread: runs once at startup (current year only), then full history
every 6 hours. Any failure is caught, logged, silently ignored.
All inserts idempotent (INSERT OR IGNORE in db.insert_draw).
"""

import logging
import io
import os
import re
import threading
import time
import json
from pathlib import Path
from urllib.parse import urlparse
from datetime import datetime, timedelta
from typing import Optional

import requests
import urllib3
from bs4 import BeautifulSoup
from bs4.element import Tag
from pypdf import PdfReader

import db

logger = logging.getLogger(__name__)

# ── Config ──────────────────────────────────────────────
REQUEST_TIMEOUT  = int(os.environ.get("LOTTO_REQUEST_TIMEOUT_SECS", "20"))
THROTTLE_SECS    = 2
SCRAPE_INTERVAL  = 6 * 3600   # seconds between full history passes
STAGGER_SECS     = 3           # delay between each lotto type scrape (3 seconds)

BROWSER_HEADERS = {
    'User-Agent': (
        'Mozilla/5.0 (Windows NT 10.0; Win64; x64) '
        'AppleWebKit/537.36 (KHTML, like Gecko) '
        'Chrome/121.0.0.0 Safari/537.36'
    ),
    'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
    'Accept-Language': 'en-US,en;q=0.5',
    'Accept-Encoding': 'gzip, deflate',
    'Cache-Control': 'no-cache',
    'Pragma': 'no-cache',
    'Connection': 'close',
}

INSECURE_SSL_FETCH_HOSTS = {
    "www.lottery.net",
    "california.lottonumbers.com",
    "calottery.com",
    "www.calottery.com",
    "www.megamillions.com",
    "www.powerball.com",
    "www.coloradolottery.com",
    "www.lottonumbers.com",
    "flalottery.com",
    "www.flalottery.com",
    "files.floridalottery.com",
}

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)


def _is_render_runtime() -> bool:
    return bool(os.environ.get("RENDER_EXTERNAL_URL") or os.environ.get("RENDER"))


# ── HTTP fetch ───────────────────────────────────────────
def _looks_like_html(text: str) -> bool:
    sample = (text or "")[:512].lower()
    return "<html" in sample or "<!doctype html" in sample


def _allow_insecure_ssl(url: str) -> bool:
    return urlparse(url).hostname in INSECURE_SSL_FETCH_HOSTS


def _fetch(url: str) -> Optional[str]:
    last_encoding = None
    last_error = None
    insecure_allowed = _allow_insecure_ssl(url)
    attempt_plan = [
        (True, REQUEST_TIMEOUT),
        (False, max(REQUEST_TIMEOUT, 20)) if insecure_allowed else (True, REQUEST_TIMEOUT),
        (False, max(REQUEST_TIMEOUT, 20)) if insecure_allowed else (True, REQUEST_TIMEOUT),
        (False, max(REQUEST_TIMEOUT, 20)) if insecure_allowed else (True, REQUEST_TIMEOUT),
    ]
    for attempt, (verify_ssl, timeout_secs) in enumerate(attempt_plan, start=1):
        try:
            with requests.Session() as session:
                session.trust_env = False
                session.headers.update(BROWSER_HEADERS)
                resp = session.get(
                    url,
                    timeout=timeout_secs,
                    verify=verify_ssl,
                )
            if resp.status_code == 404:
                return None
            resp.raise_for_status()
            last_encoding = resp.headers.get("content-encoding")
            text = resp.text
            if _looks_like_html(text):
                return text
            last_error = f"non-html response (encoding={last_encoding}, len={len(text)})"
            logger.warning(
                "Fetch retry %s/%s for %s: %s (verify_ssl=%s timeout=%ss)",
                attempt,
                len(attempt_plan),
                url,
                last_error,
                verify_ssl,
                timeout_secs,
            )
        except Exception as exc:
            last_error = str(exc)
            logger.warning(
                "Fetch attempt %s/%s failed %s: %s (verify_ssl=%s timeout=%ss)",
                attempt,
                len(attempt_plan),
                url,
                exc,
                verify_ssl,
                timeout_secs,
            )
    logger.warning("Fetch failed %s after retries: %s", url, last_error or last_encoding or "unknown error")
    return None


def _fetch_bytes(url: str) -> Optional[bytes]:
    """Fetch a binary upstream asset using the same Render-safe retry policy."""
    last_error = None
    insecure_allowed = _allow_insecure_ssl(url)
    attempt_plan = [
        (True, REQUEST_TIMEOUT),
        (False, max(REQUEST_TIMEOUT, 20)) if insecure_allowed else (True, REQUEST_TIMEOUT),
    ]
    for attempt, (verify_ssl, timeout_secs) in enumerate(attempt_plan, start=1):
        try:
            with requests.Session() as session:
                session.trust_env = False
                session.headers.update(BROWSER_HEADERS)
                resp = session.get(url, timeout=timeout_secs, verify=verify_ssl)
            resp.raise_for_status()
            if resp.content:
                return resp.content
            last_error = "empty response"
        except Exception as exc:
            last_error = str(exc)
            logger.warning(
                "Binary fetch attempt %s/%s failed %s: %s",
                attempt,
                len(attempt_plan),
                url,
                exc,
            )
    logger.warning("Binary fetch failed %s: %s", url, last_error or "unknown error")
    return None


def _post_json(url: str, payload: str = "{}") -> Optional[dict]:
    last_error = None
    insecure_allowed = _allow_insecure_ssl(url)
    attempt_plan = [
        (True, REQUEST_TIMEOUT),
        (False, max(REQUEST_TIMEOUT, 20)) if insecure_allowed else (True, REQUEST_TIMEOUT),
        (False, max(REQUEST_TIMEOUT, 20)) if insecure_allowed else (True, REQUEST_TIMEOUT),
        (False, max(REQUEST_TIMEOUT, 20)) if insecure_allowed else (True, REQUEST_TIMEOUT),
    ]
    headers = dict(BROWSER_HEADERS)
    headers["Content-Type"] = "application/json; charset=utf-8"
    headers["X-Requested-With"] = "XMLHttpRequest"

    for attempt, (verify_ssl, timeout_secs) in enumerate(attempt_plan, start=1):
        try:
            with requests.Session() as session:
                session.trust_env = False
                session.headers.update(headers)
                resp = session.post(
                    url,
                    data=payload,
                    timeout=timeout_secs,
                    verify=verify_ssl,
                )
            resp.raise_for_status()
            return resp.json()
        except Exception as exc:
            last_error = exc
            logger.warning(
                "POST attempt %d/%d failed %s: %s (verify_ssl=%s timeout=%ss)",
                attempt,
                len(attempt_plan),
                url,
                exc,
                verify_ssl,
                timeout_secs,
            )
            time.sleep(min(THROTTLE_SECS, 1))

    logger.warning("POST failed %s after retries: %s", url, last_error)
    return None


def _get_json(
    url: str,
    params: Optional[dict] = None,
    headers: Optional[dict] = None,
):
    """Fetch a JSON endpoint with isolated sessions and bounded retries."""
    last_error = None
    request_headers = dict(BROWSER_HEADERS)
    request_headers.update(headers or {})
    for attempt in range(1, 4):
        try:
            with requests.Session() as session:
                session.trust_env = False
                session.headers.update(request_headers)
                resp = session.get(
                    url,
                    params=params,
                    timeout=max(REQUEST_TIMEOUT, 20),
                )
            resp.raise_for_status()
            return resp.json()
        except Exception as exc:
            last_error = exc
            logger.warning("JSON GET attempt %d/3 failed %s: %s", attempt, url, exc)
    logger.warning("JSON GET failed %s after retries: %s", url, last_error)
    return None


# ── Parsers ──────────────────────────────────────────────

def parse_lottery_net_ca(html: str) -> list[dict]:
    """
    lottery.net CA SuperLotto Plus year page.
    Date from Prize Payout href: /california/superlotto-plus/numbers/MM-DD-YYYY
    Balls: li.ball x5 (sorted ascending), li.mega-ball = bonus.
    """
    soup = BeautifulSoup(html, 'lxml')
    draws = _parse_lottery_net_draws(
        soup,
        href_pattern=r'/california/superlotto-plus/numbers/\d{2}-\d{2}-\d{4}$',
    )
    text_draws = _parse_lottery_net_ca_text(soup)
    merged: dict[str, dict] = {d["draw_date"]: d for d in draws}
    for d in text_draws:
        merged.setdefault(d["draw_date"], d)
    return sorted(merged.values(), key=lambda row: row["draw_date"])


def _parse_lottery_net_ca_text(soup: BeautifulSoup) -> list[dict]:
    """
    Fallback parser for Lottery.net CA pages when the result-card markup shifts
    but the rendered text still lists each draw in order.
    """
    lines = [line.strip() for line in soup.get_text("\n").splitlines() if line.strip()]
    results = []
    seen_dates = set()
    i = 0
    date_patterns = (
        "%A %B %d, %Y",
        "%a %B %d, %Y",
    )

    while i < len(lines):
        raw_date = lines[i]
        draw_date = None
        for pattern in date_patterns:
            try:
                draw_date = datetime.strptime(raw_date, pattern).strftime("%Y-%m-%d")
                break
            except ValueError:
                continue
        if not draw_date:
            i += 1
            continue
        if draw_date in seen_dates:
            i += 1
            continue

        nums = []
        j = i + 1
        while j < len(lines) and len(nums) < 6:
            candidate = lines[j]
            if re.fullmatch(r"\d{1,2}", candidate):
                nums.append(int(candidate))
            elif nums and not re.fullmatch(r"\d{4}", candidate):
                # Once number capture has started, any non-draw-number token
                # other than the 4-digit draw identifier ends this block.
                break
            j += 1

        if len(nums) == 6:
            main = sorted(nums[:5])
            results.append({
                'draw_date': draw_date,
                'n1': main[0], 'n2': main[1], 'n3': main[2],
                'n4': main[3], 'n5': main[4], 'n6': nums[5],
            })
            seen_dates.add(draw_date)
            i = j
            continue

        i += 1

    return results


def parse_lottonumbers_ca(html: str) -> list[dict]:
    """
    california.lottonumbers.com CA SuperLotto Plus year page.

    The page is text-heavy but stable: each draw starts with MM/DD/YYYY
    followed by six numeric result lines (five main numbers + mega).
    """
    soup = BeautifulSoup(html, 'lxml')
    lines = [line.strip() for line in soup.get_text("\n").splitlines() if line.strip()]
    results = []
    seen_dates = set()
    i = 0

    while i < len(lines):
        line = lines[i]
        if re.fullmatch(r"\d{2}/\d{2}/\d{4}", line):
            draw_date = datetime.strptime(line, "%m/%d/%Y").strftime("%Y-%m-%d")
            if draw_date in seen_dates:
                i += 1
                continue

            nums = []
            j = i + 1
            while j < len(lines) and len(nums) < 6:
                candidate = lines[j]
                if re.fullmatch(r"\d{1,2}", candidate):
                    nums.append(int(candidate))
                elif re.fullmatch(r"\d{2}/\d{2}/\d{4}", candidate):
                    break
                j += 1

            if len(nums) == 6:
                main = sorted(nums[:5])
                results.append({
                    'draw_date': draw_date,
                    'n1': main[0], 'n2': main[1], 'n3': main[2],
                    'n4': main[3], 'n5': main[4], 'n6': nums[5],
                })
                seen_dates.add(draw_date)
                i = j
                continue
        i += 1

    return results


def parse_calottery_ca_latest(html: str) -> list[dict]:
    """
    Official California Lottery SuperLotto Plus page.

    This page reliably includes the latest draw as a server-rendered card with
    a date like `SAT/JUN 20, 2026` and six winning-number spans.
    """
    soup = BeautifulSoup(html, 'lxml')
    date_el = soup.select_one('p.draw-cards--draw-date strong')
    if not date_el:
        return []

    raw_date = " ".join(date_el.stripped_strings).strip().upper()
    raw_date = re.sub(r'^[A-Z]{3}/', '', raw_date)
    try:
        draw_date = datetime.strptime(raw_date, "%b %d, %Y").strftime("%Y-%m-%d")
    except ValueError:
        return []

    nums = []
    for span in soup.select('span.draw-cards--winning-numbers-inner-wrapper'):
        text = span.get_text(strip=True)
        if text.isdigit():
            nums.append(int(text))

    if len(nums) != 6:
        return []

    main = sorted(nums[:5])
    return [{
        'draw_date': draw_date,
        'n1': main[0], 'n2': main[1], 'n3': main[2],
        'n4': main[3], 'n5': main[4], 'n6': nums[5],
    }]


def _fetch_ca_latest_draws() -> list[dict]:
    published = _load_ca_published_draws(datetime.now().year)
    html = _fetch('https://www.calottery.com/en/draw-games/superlotto-plus')
    official = parse_calottery_ca_latest(html) if html else []

    if published:
        logger.info("CA published snapshot succeeded with %d draw(s)", len(published))
        merged = {draw["draw_date"]: draw for draw in published}
        latest_published = max(merged)
        newer_official = [
            draw for draw in official
            if draw.get("draw_date", "") > latest_published
        ]
        for draw in newer_official:
            merged[draw["draw_date"]] = draw
        if newer_official:
            logger.info(
                "CA official latest source supplemented snapshot with %d newer draw(s)",
                len(newer_official),
            )
        elif official:
            logger.info("CA official latest source was not newer than published snapshot")
        else:
            logger.info("CA official latest source returned no draws; using published snapshot")
        return sorted(merged.values(), key=lambda row: row["draw_date"])

    if official:
        logger.info("CA official latest source succeeded")
    else:
        logger.info("CA official latest source returned no draws")
    return official


def parse_lottery_net_mm(html: str) -> list[dict]:
    """
    lottery.net Mega Millions year page.
    Handles both div.latestResults and div.previousResults blocks.
    Date from prize href: /mega-millions/numbers/MM-DD-YYYY
    Balls: li.ball x5 (sorted), li.mega-ball = bonus.
    """
    soup = BeautifulSoup(html, 'lxml')
    draws = _parse_lottery_net_draws(
        soup,
        href_pattern=r'/mega-millions/numbers/\d{2}-\d{2}-\d{4}$',
    )
    text_draws = _parse_lottery_net_mm_text(soup)
    merged: dict[str, dict] = {d["draw_date"]: d for d in draws}
    for d in text_draws:
        merged.setdefault(d["draw_date"], d)
    return sorted(merged.values(), key=lambda row: row["draw_date"])


def parse_lottonumbers_mm(html: str) -> list[dict]:
    """
    lottonumbers.com Mega Millions archive pages.

    The page text is stable: each draw begins with a date line like
    "Fri, Jun 19 2026" followed by six numeric result lines
    (five main numbers + Mega Ball).
    """
    soup = BeautifulSoup(html, 'lxml')
    lines = [line.strip() for line in soup.get_text("\n").splitlines() if line.strip()]
    results = []
    seen_dates = set()
    i = 0

    while i < len(lines):
        line = lines[i]
        draw_date = None
        for fmt in ("%a, %b %d %Y", "%A, %B %d %Y", "%a, %B %d %Y"):
            try:
                draw_date = datetime.strptime(line, fmt).strftime("%Y-%m-%d")
                break
            except ValueError:
                continue

        if not draw_date or draw_date in seen_dates:
            i += 1
            continue

        nums = []
        j = i + 1
        while j < len(lines) and len(nums) < 6:
            candidate = lines[j]
            if re.fullmatch(r"\d{1,2}", candidate):
                nums.append(int(candidate))
            elif re.fullmatch(r"(Mon|Tue|Wed|Thu|Fri|Sat|Sun),\s+[A-Z][a-z]{2}\s+\d{1,2}\s+\d{4}", candidate):
                break
            j += 1

        if len(nums) == 6:
            main = sorted(nums[:5])
            results.append({
                'draw_date': draw_date,
                'n1': main[0], 'n2': main[1], 'n3': main[2],
                'n4': main[3], 'n5': main[4], 'n6': nums[5],
            })
            seen_dates.add(draw_date)
            i = j
            continue

        i += 1

    return results


def _fetch_mm_official_latest_draws() -> list[dict]:
    data = _post_json("https://www.megamillions.com/cmspages/utilservice.asmx/GetLatestDrawData")
    if not data or "d" not in data:
        logger.info("MM official latest source returned no payload")
        return []
    try:
        payload = json.loads(data["d"]) if isinstance(data["d"], str) else data["d"]
        drawing = payload.get("Drawing") or {}
        play_date = drawing.get("PlayDate")
        numbers = [
            drawing.get("N1"),
            drawing.get("N2"),
            drawing.get("N3"),
            drawing.get("N4"),
            drawing.get("N5"),
            drawing.get("MBall"),
        ]
        if not play_date or any(n is None for n in numbers):
            logger.info("MM official latest source missing drawing fields")
            return []
        draw_date = datetime.fromisoformat(play_date).strftime("%Y-%m-%d")
        main = sorted(int(n) for n in numbers[:5])
        return [{
            "draw_date": draw_date,
            "n1": main[0],
            "n2": main[1],
            "n3": main[2],
            "n4": main[3],
            "n5": main[4],
            "n6": int(numbers[5]),
        }]
    except Exception as exc:
        logger.warning("MM official latest source parse failed: %s", exc)
        return []


def _fetch_mm_latest_draws(year: int) -> list[dict]:
    """
    Request-time Mega Millions stale repair: prefer a lighter latest-results
    source before falling back to the yearly Lottery.net archive.
    """
    sources = [
        ("official", None, None),
        ("recent", "https://www.lottonumbers.com/mega-millions/past-numbers", parse_lottonumbers_mm),
        ("year", f"https://www.lottonumbers.com/mega-millions/numbers/{year}", parse_lottonumbers_mm),
        ("lottery_net", f"https://www.lottery.net/mega-millions/numbers/{year}", parse_lottery_net_mm),
    ]
    for label, url, parser in sources:
        if label == "official":
            draws = _fetch_mm_official_latest_draws()
        else:
            html = _fetch(url)
            draws = parser(html) if html else []
        if not draws:
            logger.info("MM %s latest source returned no draws", label)
            continue
        filtered = [draw for draw in draws if draw["draw_date"].startswith(f"{year}-")]
        if filtered:
            logger.info("MM %s latest source succeeded with %d draw(s)", label, len(filtered))
            return sorted(filtered, key=lambda row: row["draw_date"])
    return []


def _parse_lottery_net_mm_text(soup: BeautifulSoup) -> list[dict]:
    """
    Fallback parser for Lottery.net Mega Millions pages when the result-card
    markup shifts but the rendered text still lists the draw date followed by
    six numbers.
    """
    lines = [line.strip() for line in soup.get_text("\n").splitlines() if line.strip()]
    results = []
    seen_dates = set()
    i = 0
    date_patterns = (
        "%A %B %d, %Y",
        "%a %B %d, %Y",
        "%A, %B %d, %Y",
        "%a, %B %d, %Y",
    )

    while i < len(lines):
        raw_date = lines[i]
        draw_date = None
        for pattern in date_patterns:
            try:
                draw_date = datetime.strptime(raw_date, pattern).strftime("%Y-%m-%d")
                break
            except ValueError:
                continue
        if not draw_date:
            i += 1
            continue
        if draw_date in seen_dates:
            i += 1
            continue

        nums = []
        j = i + 1
        while j < len(lines) and len(nums) < 6:
            candidate = lines[j]
            if re.fullmatch(r"\d{1,2}", candidate):
                nums.append(int(candidate))
            elif nums and not re.fullmatch(r"\d{4}", candidate):
                break
            j += 1

        if len(nums) == 6:
            main = sorted(nums[:5])
            results.append({
                'draw_date': draw_date,
                'n1': main[0], 'n2': main[1], 'n3': main[2],
                'n4': main[3], 'n5': main[4], 'n6': nums[5],
            })
            seen_dates.add(draw_date)
            i = j
            continue

        i += 1

    return results


def _parse_lottery_net_draws(soup: BeautifulSoup, href_pattern: str) -> list[dict]:
    """
    Parse Lottery.net year pages for CA SuperLotto and Mega Millions.

    Their markup has changed over time. Older pages grouped draws inside
    specific div containers; newer pages still include the dated result links
    and ball list items, but not necessarily the same wrapper classes.
    """
    pattern = re.compile(href_pattern)
    results = []
    seen_dates = set()

    for link in soup.find_all('a', href=pattern):
        href = link.get('href', '')
        m = re.search(r'/(\d{2}-\d{2}-\d{4})$', href)
        if not m:
            continue

        draw_date = datetime.strptime(m.group(1), '%m-%d-%Y').strftime('%Y-%m-%d')
        if draw_date in seen_dates:
            continue

        container = _find_lottery_net_result_container(link)
        if not container:
            continue

        parsed = _extract_lottery_net_numbers(container, draw_date)
        if parsed:
            results.append(parsed)
            seen_dates.add(draw_date)

    return results


def _find_lottery_net_result_container(link: Tag) -> Optional[Tag]:
    """
    Walk up from a dated result link until we reach a node that contains the
    corresponding ball list. This works across both the old and newer layouts.
    """
    for parent in link.parents:
        if not isinstance(parent, Tag):
            continue

        main_balls = parent.select('li.ball')
        bonus_ball = parent.select_one('li.mega-ball')
        if len(main_balls) >= 5 and bonus_ball:
            return parent

    return None


def _extract_lottery_net_numbers(container: Tag, draw_date: str) -> Optional[dict]:
    nums = sorted(
        int(ball.get_text(strip=True))
        for ball in container.select('li.ball')
        if ball.get_text(strip=True).isdigit()
    )
    mega = container.select_one('li.mega-ball')
    bonus = None
    if mega:
        mega_text = mega.get_text(strip=True)
        if mega_text.isdigit():
            bonus = int(mega_text)

    if len(nums) != 5 or bonus is None:
        return None

    return {
        'draw_date': draw_date,
        'n1': nums[0], 'n2': nums[1], 'n3': nums[2],
        'n4': nums[3], 'n5': nums[4], 'n6': bonus,
    }


def parse_lottonumbers_fl(html: str) -> list[dict]:
    """
    lottonumbers.com Florida Lotto year page.
    Date: td.date-row  "Wed, Feb 18 2026"
    Balls: li.ball x6 — all main numbers (FL has no separate bonus ball).
    """
    soup = BeautifulSoup(html, 'lxml')
    results = []
    for row in soup.select('table tbody tr'):
        date_td = row.select_one('td.date-row')
        balls_ul = row.select_one('ul.balls')
        if not date_td or not balls_ul:
            continue
        raw = date_td.text.strip()
        dt = None
        for fmt in ('%a, %b %d %Y', '%A, %B %d %Y', '%a, %B %d %Y'):
            try:
                dt = datetime.strptime(raw, fmt).strftime('%Y-%m-%d')
                break
            except ValueError:
                pass
        if not dt:
            continue
        nums = [int(li.text.strip()) for li in balls_ul.find_all('li')
                if li.text.strip().isdigit()]
        if len(nums) == 6:
            results.append({'draw_date': dt,
                            'n1': nums[0], 'n2': nums[1], 'n3': nums[2],
                            'n4': nums[3], 'n5': nums[4], 'n6': nums[5]})
    return results


def parse_florida_official_pdf(content: bytes, year: int) -> list[dict]:
    """
    Parse base-game Florida Lotto rows from the official Winning Numbers
    History PDF. The report also contains LOTTO DP rows, which are excluded.
    """
    try:
        reader = PdfReader(io.BytesIO(content))
    except Exception as exc:
        logger.warning("FL official PDF could not be opened: %s", exc)
        return []

    row_pattern = re.compile(
        r"(?P<date>\d{2}/\d{2}/\d{2})\s+"
        r"(?P<n1>\d{1,2})\s*-\s*(?P<n2>\d{1,2})\s*-\s*"
        r"(?P<n3>\d{1,2})\s*-\s*(?P<n4>\d{1,2})\s*-\s*"
        r"(?P<n5>\d{1,2})\s*-\s*(?P<n6>\d{1,2})\s+LOTTO(?!\s+DP)"
    )
    draws: dict[str, dict] = {}
    for page in reader.pages:
        text = page.extract_text(extraction_mode="layout") or ""
        for match in row_pattern.finditer(text):
            draw_date = datetime.strptime(match.group("date"), "%m/%d/%y")
            if draw_date.year != year:
                continue
            date_key = draw_date.strftime("%Y-%m-%d")
            numbers = [int(match.group(f"n{i}")) for i in range(1, 7)]
            draws[date_key] = {
                "draw_date": date_key,
                **{f"n{i}": number for i, number in enumerate(numbers, start=1)},
            }
        if draws:
            # The report is newest-first; the current year's rows are on the
            # first matching page, which keeps request-time refreshes quick.
            break
    return sorted(draws.values(), key=lambda row: row["draw_date"])


def parse_florida_official_api(payload, year: int) -> list[dict]:
    """Validate base-game Florida Lotto rows returned by the official API."""
    if not isinstance(payload, list):
        return []

    draws: dict[str, dict] = {}
    required_types = {f"wn{i}" for i in range(1, 7)}
    for row in payload:
        if not isinstance(row, dict) or row.get("Id") != 3 or row.get("GameName") != "LOTTO":
            continue
        try:
            draw_date = datetime.strptime(str(row["DrawDate"]), "%m/%d/%Y %I:%M:%S %p")
        except (KeyError, TypeError, ValueError):
            continue

        number_rows = row.get("DrawNumbers")
        if not isinstance(number_rows, list) or len(number_rows) != 6:
            continue
        try:
            by_type = {
                str(number_row["NumberType"]): int(number_row["NumberPick"])
                for number_row in number_rows
                if isinstance(number_row, dict)
            }
        except (KeyError, TypeError, ValueError):
            continue
        if set(by_type) != required_types:
            continue
        numbers = [by_type[f"wn{i}"] for i in range(1, 7)]
        if (
            draw_date.year != year
            or draw_date.weekday() not in {2, 5}
            or numbers != sorted(numbers)
            or len(set(numbers)) != 6
            or any(number < 1 or number > 53 for number in numbers)
        ):
            continue
        date_key = draw_date.strftime("%Y-%m-%d")
        draws[date_key] = {
            "draw_date": date_key,
            **{f"n{i}": number for i, number in enumerate(numbers, start=1)},
        }
    return sorted(draws.values(), key=lambda row: row["draw_date"])


def _fetch_fl_official_api_draws(year: int, start_date: Optional[str] = None) -> list[dict]:
    """Fetch recent Florida Lotto results from the API used by the official site."""
    today = datetime.now()
    start = today - timedelta(days=45)
    if start_date:
        try:
            start = datetime.strptime(start_date, "%Y-%m-%d")
        except ValueError:
            pass
    start = max(start, datetime(year, 1, 1))
    end = min(today, datetime(year, 12, 31))
    if start > end:
        return []

    format_api_date = lambda value: value.strftime("%d-%b-%Y").lstrip("0").upper()
    payload = _get_json(
        "https://apim-website-prod-eastus.azure-api.net/drawgamesapp/searchgames",
        params={
            "id": 3,
            "startDate": format_api_date(start),
            "endDate": format_api_date(end),
        },
        headers={"x-partner": "web"},
    )
    draws = parse_florida_official_api(payload, year)
    if draws:
        logger.info("FL official API succeeded with %d draw(s)", len(draws))
    else:
        logger.info("FL official API returned no validated draws")
    return draws


def _load_fl_published_draws(year: int) -> list[dict]:
    """
    Load Florida results published by the scheduled GitHub updater.

    Render cannot negotiate TLS with the Florida Lottery file server, while
    the Windows updater can. Keeping the downloaded results in the deployed
    artifact gives Render a reliable, network-independent source.
    """
    snapshot_path = (
        Path(__file__).resolve().parents[1] / "data" / "florida_lotto_results.json"
    )
    try:
        payload = json.loads(snapshot_path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        logger.info("FL published snapshot is not present")
        return []
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning("FL published snapshot could not be read: %s", exc)
        return []

    rows = payload.get("draws", []) if isinstance(payload, dict) else []
    draws: dict[str, dict] = {}
    for row in rows:
        try:
            draw_date = datetime.strptime(str(row["draw_date"]), "%Y-%m-%d")
            numbers = [int(row[f"n{i}"]) for i in range(1, 7)]
        except (KeyError, TypeError, ValueError):
            continue
        if (
            draw_date.year != year
            or len(set(numbers)) != 6
            or numbers != sorted(numbers)
            or any(number < 1 or number > 53 for number in numbers)
        ):
            continue
        draws[draw_date.strftime("%Y-%m-%d")] = {
            "draw_date": draw_date.strftime("%Y-%m-%d"),
            **{f"n{i}": number for i, number in enumerate(numbers, start=1)},
        }
    return sorted(draws.values(), key=lambda row: row["draw_date"])


def _load_ca_published_draws(year: int) -> list[dict]:
    """Load California results cross-checked by the scheduled GitHub updater."""
    snapshot_path = (
        Path(__file__).resolve().parents[1] / "data" / "california_lotto_results.json"
    )
    try:
        payload = json.loads(snapshot_path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        logger.info("CA published snapshot is not present")
        return []
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning("CA published snapshot could not be read: %s", exc)
        return []

    rows = payload.get("draws", []) if isinstance(payload, dict) else []
    draws: dict[str, dict] = {}
    for row in rows:
        try:
            draw_date = datetime.strptime(str(row["draw_date"]), "%Y-%m-%d")
            numbers = [int(row[f"n{i}"]) for i in range(1, 7)]
        except (KeyError, TypeError, ValueError):
            continue
        main = numbers[:5]
        if (
            draw_date.year != year
            or main != sorted(main)
            or len(set(main)) != 5
            or any(number < 1 or number > 47 for number in main)
            or numbers[5] < 1
            or numbers[5] > 27
        ):
            continue
        draws[draw_date.strftime("%Y-%m-%d")] = {
            "draw_date": draw_date.strftime("%Y-%m-%d"),
            **{f"n{i}": number for i, number in enumerate(numbers, start=1)},
        }
    return sorted(draws.values(), key=lambda row: row["draw_date"])


def _fetch_fl_official_draws(year: int) -> list[dict]:
    published = _load_fl_published_draws(year)
    if published:
        logger.info("FL published snapshot succeeded with %d draw(s)", len(published))
        latest_published = published[-1]["draw_date"]
        merged = {draw["draw_date"]: draw for draw in published}
        official_recent = _fetch_fl_official_api_draws(year, latest_published)
        for draw in official_recent:
            if draw["draw_date"] > latest_published:
                merged[draw["draw_date"]] = draw
        if len(merged) > len(published):
            logger.info(
                "FL official API supplemented snapshot with %d newer draw(s)",
                len(merged) - len(published),
            )
            return sorted(merged.values(), key=lambda row: row["draw_date"])

    # The files.floridalottery.com CDN rejects TLS handshakes from some Render
    # runtimes. The Florida Lottery publishes the same report from its legacy
    # flalottery.com hosts, so prefer those and retain the CDN as a fallback.
    sources = [
        "https://flalottery.com/exptkt/l6.pdf",
        "https://www.flalottery.com/exptkt/l6.pdf",
        "https://files.floridalottery.com/exptkt/l6.pdf",
    ]
    for url in sources:
        content = _fetch_bytes(url)
        draws = parse_florida_official_pdf(content, year) if content else []
        if draws:
            logger.info(
                "FL official source %s succeeded with %d draw(s)",
                urlparse(url).hostname,
                len(draws),
            )
            if not published:
                return draws
            latest_published = published[-1]["draw_date"]
            merged = {draw["draw_date"]: draw for draw in published}
            for draw in draws:
                if draw["draw_date"] > latest_published:
                    merged[draw["draw_date"]] = draw
            return sorted(merged.values(), key=lambda row: row["draw_date"])
        logger.info("FL official source %s returned no draws", urlparse(url).hostname)
    if published:
        return published
    return _fetch_fl_official_api_draws(year)


def _fetch_fl_draws(year: int) -> list[dict]:
    """
    Florida Lotto can surface fresher results on the rolling "past-numbers"
    page before the yearly archive fully catches up. Merge both sources so the
    current year does not lag behind recent draws.
    """
    merged: dict[str, dict] = {
        draw["draw_date"]: draw for draw in _fetch_fl_official_draws(year)
    }
    sources = [
        ("year", f"https://www.lottonumbers.com/florida-lotto/numbers/{year}"),
        ("recent", "https://www.lottonumbers.com/florida-lotto/past-numbers"),
    ]
    for label, url in sources:
        html = _fetch(url)
        draws = parse_lottonumbers_fl(html) if html else []
        if not draws:
            logger.info("FL %s source returned no draws", label)
            continue
        logger.info("FL %s source returned %d draw(s)", label, len(draws))
        for draw in draws:
            if draw["draw_date"].startswith(f"{year}-"):
                merged.setdefault(draw["draw_date"], draw)
    return sorted(merged.values(), key=lambda row: row["draw_date"])


def _fetch_fl_latest_draws(year: int) -> list[dict]:
    """
    Request-time Florida stale repair: prefer the rolling recent page first
    because it covers the last six months and can satisfy stale-repair needs
    without waiting on the heavier year archive when that host is slow.
    """
    official = _fetch_fl_official_draws(year)
    if official:
        return official

    sources = [
        ("recent", "https://www.lottonumbers.com/florida-lotto/past-numbers"),
        ("year", f"https://www.lottonumbers.com/florida-lotto/numbers/{year}"),
    ]
    for label, url in sources:
        html = _fetch(url)
        draws = parse_lottonumbers_fl(html) if html else []
        if not draws:
            logger.info("FL %s latest source returned no draws", label)
            continue
        filtered = [draw for draw in draws if draw["draw_date"].startswith(f"{year}-")]
        if filtered:
            logger.info("FL %s latest source succeeded with %d draw(s)", label, len(filtered))
            return sorted(filtered, key=lambda row: row["draw_date"])
    return []


def parse_colorado_pb_pd(html: str) -> tuple[list[dict], list[dict]]:
    """
    coloradolottery.com Powerball + Double Play month page.
    Date: from href /en/games/powerball/drawings/YYYY-MM-DD/
    PB:  first div.draw per drawing (title "Powerball Numbers")
         <p class="draw"><span> x5, <p class="extra"><span> = powerball
    PD:  second div.draw (title "Double Play Numbers"), same structure.
    Returns (pb_draws, pd_draws).
    """
    soup = BeautifulSoup(html, 'lxml')
    pb_draws, pd_draws = [], []

    for drawing in soup.select('div.drawing'):
        date_a = drawing.select_one('div.date a')
        if not date_a:
            continue
        m = re.search(r'/drawings/(\d{4}-\d{2}-\d{2})/', date_a.get('href', ''))
        if not m:
            continue
        date_str = m.group(1)   # YYYY-MM-DD directly

        for div in drawing.select('div.draws div.draw'):
            title_el = div.select_one('p.title')
            if not title_el:
                continue
            title = title_el.text.strip()

            nums_p  = div.select_one('div.numbers-and-jackpot p.draw')
            extra_p = div.select_one('div.numbers-and-jackpot p.extra')
            if not nums_p:
                continue

            nums  = [int(s.text.strip()) for s in nums_p.find_all('span')
                     if s.text.strip().isdigit()]
            bonus = None
            if extra_p:
                sp = extra_p.find('span')
                bonus = int(sp.text.strip()) if sp and sp.text.strip().isdigit() else None

            if len(nums) != 5:
                continue
            rec = {'draw_date': date_str, 'n1': nums[0], 'n2': nums[1],
                   'n3': nums[2], 'n4': nums[3], 'n5': nums[4], 'n6': bonus}
            if 'Powerball Numbers' in title:
                pb_draws.append(rec)
            elif 'Double Play' in title:
                pd_draws.append(rec)

    return pb_draws, pd_draws


def parse_powerball_previous_results(html: str, game_code: str) -> list[dict]:
    """
    Parse official Powerball previous-results pages.

    Supported game_code values:
      - "powerball"
      - "pb-double-play"

    We rely on the result card links because they contain both the draw date
    and the winning numbers in a compact, server-rendered format that has
    proven more stable than the Colorado Lottery page.
    """
    soup = BeautifulSoup(html, "lxml")
    draws = []
    seen_dates = set()

    href_re = re.compile(rf"/draw-result\?date=(\d{{4}}-\d{{2}}-\d{{2}})&gc={re.escape(game_code)}\b")

    for link in soup.find_all("a", href=True):
        href = link.get("href", "")
        match = href_re.search(href)
        if not match:
            continue

        draw_date = match.group(1)
        if draw_date in seen_dates:
            continue

        text = " ".join(link.stripped_strings)
        nums = [int(n) for n in re.findall(r"\b\d+\b", text)]
        if len(nums) < 9:
            continue

        # The first three numbers are month/day/year from the human-readable
        # date; the next six are the winning numbers we want.
        balls = nums[3:9]
        if len(balls) != 6:
            continue

        draws.append({
            "draw_date": draw_date,
            "n1": balls[0],
            "n2": balls[1],
            "n3": balls[2],
            "n4": balls[3],
            "n5": balls[4],
            "n6": balls[5],
        })
        seen_dates.add(draw_date)

    text_draws = _parse_powerball_previous_results_text(soup, game_code)
    merged: dict[str, dict] = {d["draw_date"]: d for d in draws}
    for d in text_draws:
        merged.setdefault(d["draw_date"], d)
    return sorted(merged.values(), key=lambda row: row["draw_date"])


def _parse_powerball_previous_results_text(soup: BeautifulSoup, game_code: str) -> list[dict]:
    """
    Fallback parser for official Powerball previous-results pages.

    The visible page text lists each draw in a stable compact form even when the
    anchor href structure shifts or is omitted from server-rendered HTML.
    """
    page_text = " ".join(soup.stripped_strings)
    page_text = re.sub(r"\s+", " ", page_text)
    results = []
    seen_dates = set()

    record_re = re.compile(
        r"(Mon|Tue|Wed|Thu|Fri|Sat|Sun),\s+"
        r"([A-Z][a-z]{2})\s+(\d{1,2}),\s+(\d{4})\s+"
        r"(\d{1,2})\s+(\d{1,2})\s+(\d{1,2})\s+(\d{1,2})\s+(\d{1,2})\s+(\d{1,2})"
    )
    month_map = {
        "Jan": 1, "Feb": 2, "Mar": 3, "Apr": 4, "May": 5, "Jun": 6,
        "Jul": 7, "Aug": 8, "Sep": 9, "Oct": 10, "Nov": 11, "Dec": 12,
    }

    for match in record_re.finditer(page_text):
        month_name = match.group(2)
        month = month_map.get(month_name)
        if not month:
            continue

        day = int(match.group(3))
        year = int(match.group(4))
        draw_date = datetime(year, month, day).strftime("%Y-%m-%d")
        if draw_date in seen_dates:
            continue

        balls = [int(match.group(i)) for i in range(5, 11)]
        if len(balls) != 6:
            continue

        # Official Powerball "previous results" pages are already filtered by
        # game via the gc query parameter, so the same text parser works for
        # both Powerball and Double Play.
        results.append({
            "draw_date": draw_date,
            "n1": balls[0],
            "n2": balls[1],
            "n3": balls[2],
            "n4": balls[3],
            "n5": balls[4],
            "n6": balls[5],
        })
        seen_dates.add(draw_date)

    return results


def get_colorado_month_urls(html: str) -> list[str]:
    """
    Extract all month page URLs from the <select class="go-to-month"> dropdown.
    Returns list of full URLs sorted oldest-first.
    """
    soup = BeautifulSoup(html, 'lxml')
    base = 'https://www.coloradolottery.com'
    urls = []
    for opt in soup.select('select.go-to-month option'):
        val = opt.get('value', '')
        if re.match(r'/en/games/powerball/drawings/\d{4}-\d{2}/', val):
            urls.append(base + val)
    # Sort chronologically (URL contains YYYY-MM so lexicographic = chronological)
    return sorted(set(urls))


# ── Per-type scrapers ────────────────────────────────────

def _scrape_ca(existing: set[str]) -> int:
    primary_base  = 'https://www.lottery.net/california/superlotto-plus/numbers/'
    fallback_base = 'https://california.lottonumbers.com/superlotto-plus/past-numbers/'
    start = 2000
    inserted = 0
    for year in range(start, datetime.now().year + 1):
        draws = _fetch_ca_year_draws(year, primary_base, fallback_base)
        for d in draws:
            if d['draw_date'] not in existing:
                if db.insert_draw('CA', d['draw_date'],
                                  d['n1'], d['n2'], d['n3'], d['n4'], d['n5'], d['n6']):
                    inserted += 1
                    existing.add(d['draw_date'])
        time.sleep(THROTTLE_SECS)
    return inserted


def _scrape_mm(existing: set[str]) -> int:
    base  = 'https://www.lottery.net/mega-millions/numbers/'
    start = 2002
    inserted = 0
    for year in range(start, datetime.now().year + 1):
        html = _fetch(f'{base}{year}')
        if not html:
            time.sleep(THROTTLE_SECS)
            continue
        draws = parse_lottery_net_mm(html)
        for d in draws:
            if d['draw_date'] not in existing:
                if db.insert_draw('MM', d['draw_date'],
                                  d['n1'], d['n2'], d['n3'], d['n4'], d['n5'], d['n6']):
                    inserted += 1
                    existing.add(d['draw_date'])
        time.sleep(THROTTLE_SECS)
    return inserted


def _scrape_fl(existing: set[str]) -> int:
    start = 1988
    inserted = 0
    for year in range(start, datetime.now().year + 1):
        draws = _fetch_fl_draws(year)
        if not draws:
            time.sleep(THROTTLE_SECS)
            continue
        for d in draws:
            if d['draw_date'] not in existing:
                if db.insert_draw('FL', d['draw_date'],
                                  d['n1'], d['n2'], d['n3'], d['n4'], d['n5'], d['n6']):
                    inserted += 1
                    existing.add(d['draw_date'])
        time.sleep(THROTTLE_SECS)
    return inserted


def _scrape_pb_pd(existing_pb: set[str], existing_pd: set[str], recent_only: bool = False) -> tuple[int, int]:
    """
    Prefer the Colorado Lottery month page first because it currently exposes
    the newest PB/PD draws in server-rendered HTML more consistently than the
    official Powerball results page. Fall back to the official pages if the
    Colorado source produces no parsable rows.
    """
    inserted_pb = inserted_pd = 0

    base_url   = 'https://www.coloradolottery.com/en/games/powerball/drawings/'
    now        = datetime.now()
    first_page = f'{base_url}{now.year}-{now.month:02d}/'
    html = _fetch(first_page)
    parsed_any = False
    if html:
        if recent_only:
            month_urls = [first_page]
        else:
            month_urls = get_colorado_month_urls(html)
            if not month_urls:
                # Fallback: just use this month
                month_urls = [first_page]

        for url in month_urls:
            page_html = html if url == first_page else _fetch(url)
            if not page_html:
                time.sleep(THROTTLE_SECS)
                continue
            pb_draws, pd_draws = parse_colorado_pb_pd(page_html)
            if pb_draws or pd_draws:
                parsed_any = True

            for d in pb_draws:
                if d['draw_date'] not in existing_pb:
                    if db.insert_draw('PB', d['draw_date'],
                                      d['n1'], d['n2'], d['n3'], d['n4'], d['n5'], d['n6']):
                        inserted_pb += 1
                        existing_pb.add(d['draw_date'])

            for d in pd_draws:
                if d['draw_date'] not in existing_pd:
                    if db.insert_draw('PD', d['draw_date'],
                                      d['n1'], d['n2'], d['n3'], d['n4'], d['n5'], d['n6']):
                        inserted_pd += 1
                        existing_pd.add(d['draw_date'])

            time.sleep(THROTTLE_SECS)

    if parsed_any:
        return inserted_pb, inserted_pd

    logger.warning("Colorado PB/PD source produced no rows; falling back to official Powerball pages.")

    official_sources = [
        ("PB", "https://www.powerball.com/previous-results", "powerball", existing_pb),
        ("PD", "https://www.powerball.com/previous-results?gc=pb-double-play", "pb-double-play", existing_pd),
    ]

    for lotto_type, url, game_code, existing in official_sources:
        html = _fetch(url)
        if not html:
            logger.warning("%s official previous-results fetch returned no HTML", lotto_type)
            continue

        draws = parse_powerball_previous_results(html, game_code)
        logger.info("%s official previous-results parsed %d draw(s)", lotto_type, len(draws))

        for d in draws:
            if d["draw_date"] in existing:
                continue
            if db.insert_draw(
                lotto_type,
                d["draw_date"],
                d["n1"], d["n2"], d["n3"], d["n4"], d["n5"], d["n6"],
            ):
                if lotto_type == "PB":
                    inserted_pb += 1
                else:
                    inserted_pd += 1
                existing.add(d["draw_date"])

    return inserted_pb, inserted_pd


# ── Full pass ────────────────────────────────────────────

def run_scrape_pass(current_year_only: bool = False) -> dict:
    """
    Scrape all types. Returns {type: count}. Never raises.
    current_year_only=True fetches only the current year page for CA/MM/FL
    and only the current month page for PB/PD (fast startup pass).
    """
    summary = {lt: 0 for lt in ['CA', 'FL', 'MM', 'PB', 'PD']}

    def _run(name, fn, *args):
        try:
            n = fn(*args)
            if isinstance(n, tuple):
                summary['PB'], summary['PD'] = n
            else:
                summary[name] = n
            if n and (not isinstance(n, tuple) or any(n)):
                logger.info("%s: inserted %s new draw(s)", name, n)
        except Exception as exc:
            logger.warning("%s scrape error: %s", name, exc)

    def _stagger(label):
        # Wait between lotto type scrapes to reduce server load
        if not _stop_event.is_set():
            logger.info("Waiting %ss before scraping %s...", STAGGER_SECS, label)
            _stop_event.wait(timeout=STAGGER_SECS)

    if current_year_only:
        # Fast pass: current year/month only
        _run('CA', lambda: _scrape_ca_year_only(db.get_existing_dates('CA')))
        _stagger('MM')
        _run('MM', lambda: _scrape_year_only(
            'MM', 'https://www.lottery.net/mega-millions/numbers/',
            parse_lottery_net_mm, db.get_existing_dates('MM')))
        _stagger('FL')
        _run('FL', lambda: _scrape_fl_year_only(db.get_existing_dates('FL')))
        _stagger('PB/PD')
        _run('PB_PD', _scrape_pb_pd,
             db.get_existing_dates('PB'), db.get_existing_dates('PD'), True)
    else:
        _run('CA', _scrape_ca, db.get_existing_dates('CA'))
        _stagger('MM')
        _run('MM', _scrape_mm, db.get_existing_dates('MM'))
        _stagger('FL')
        _run('FL', _scrape_fl, db.get_existing_dates('FL'))
        _stagger('PB/PD')
        _run('PB_PD', _scrape_pb_pd,
             db.get_existing_dates('PB'), db.get_existing_dates('PD'))

    return summary


def _scrape_year_only(lotto_type: str, base: str, parser, existing: set[str]) -> int:
    """Fetch only the current year page for CA/MM/FL."""
    year = datetime.now().year
    html = _fetch(f'{base}{year}')
    if not html:
        return 0
    draws = parser(html)
    inserted = 0
    for d in draws:
        if d['draw_date'] not in existing:
            if db.insert_draw(lotto_type, d['draw_date'],
                              d['n1'], d['n2'], d['n3'], d['n4'], d['n5'], d['n6']):
                inserted += 1
                existing.add(d['draw_date'])
    return inserted


def _scrape_fl_year_only(existing: set[str]) -> int:
    year = datetime.now().year
    draws = _fetch_fl_draws(year)
    inserted = 0
    for d in draws:
        if d['draw_date'] not in existing:
            if db.insert_draw('FL', d['draw_date'],
                              d['n1'], d['n2'], d['n3'], d['n4'], d['n5'], d['n6']):
                inserted += 1
                existing.add(d['draw_date'])
    return inserted


def _scrape_ca_year_only(existing: set[str]) -> int:
    year = datetime.now().year
    draws = _fetch_ca_year_draws(
        year,
        'https://www.lottery.net/california/superlotto-plus/numbers/',
        'https://california.lottonumbers.com/superlotto-plus/past-numbers/',
    )
    inserted = 0
    for d in draws:
        if d['draw_date'] not in existing:
            if db.insert_draw('CA', d['draw_date'],
                              d['n1'], d['n2'], d['n3'], d['n4'], d['n5'], d['n6']):
                inserted += 1
                existing.add(d['draw_date'])
    return inserted


def _fetch_ca_year_draws(year: int, primary_base: str, fallback_base: str) -> list[dict]:
    sources = [
        ("primary", f'{primary_base}{year}', parse_lottery_net_ca),
        ("fallback", f'{fallback_base}{year}', parse_lottonumbers_ca),
        ("official-latest", 'https://www.calottery.com/en/draw-games/superlotto-plus', parse_calottery_ca_latest),
    ]

    for label, url, parser in sources:
        html = _fetch(url)
        draws = parser(html) if html else []
        if draws:
            if label != "primary":
                logger.info("CA %s source succeeded for %s", label, year)
            return draws
        logger.info("CA %s source returned no draws for %s", label, year)

    return []


# ── Background worker ────────────────────────────────────

_stop_event = threading.Event()
_scraper_thread = None
_pass_complete_callback = None


def _worker():
    logger.info("Scraper worker started")
    first = True
    while not _stop_event.is_set():
        try:
            summary = run_scrape_pass(current_year_only=first)
            logger.info("Scrape pass (%s) complete: %s",
                        "current year" if first else "full history", summary)
            if _pass_complete_callback is not None:
                try:
                    _pass_complete_callback(summary)
                except Exception as exc:
                    logger.warning("Scrape pass callback error: %s", exc)
            first = False
        except Exception as exc:
            logger.warning("Scrape pass error: %s", exc)
        for _ in range(SCRAPE_INTERVAL // 60):
            if _stop_event.wait(timeout=60):
                return


def refresh_lotto_type(lotto_type: str) -> dict[str, int]:
    """
    Run an on-demand incremental refresh for a single lotto type.

    Designed for request-time stale-data repair: fetch only the current
    year/month or recent official results, not a full historical pass.
    """
    lotto_type = lotto_type.upper()

    if lotto_type == "CA":
        inserted = 0
        existing = db.get_existing_dates("CA")
        draws = _fetch_ca_latest_draws()
        if not draws:
            year = datetime.now().year
            draws = _fetch_ca_year_draws(
                year,
                "https://www.lottery.net/california/superlotto-plus/numbers/",
                "https://california.lottonumbers.com/superlotto-plus/past-numbers/",
            )
        for d in draws:
            if d["draw_date"] not in existing:
                if db.insert_draw("CA", d["draw_date"], d["n1"], d["n2"], d["n3"], d["n4"], d["n5"], d["n6"]):
                    inserted += 1
                    existing.add(d["draw_date"])
        return {"CA": inserted}

    if lotto_type == "MM":
        year = datetime.now().year
        draws = _fetch_mm_latest_draws(year)
        inserted = 0
        existing = db.get_existing_dates("MM")
        if not draws:
            inserted = _scrape_year_only(
                "MM",
                "https://www.lottery.net/mega-millions/numbers/",
                parse_lottery_net_mm,
                existing,
            )
            return {"MM": inserted}
        for d in draws:
            if d["draw_date"] not in existing:
                if db.insert_draw("MM", d["draw_date"], d["n1"], d["n2"], d["n3"], d["n4"], d["n5"], d["n6"]):
                    inserted += 1
                    existing.add(d["draw_date"])
        return {"MM": inserted}

    if lotto_type == "FL":
        year = datetime.now().year
        draws = _fetch_fl_latest_draws(year)
        inserted = 0
        existing = db.get_existing_dates("FL")
        if not draws:
            draws = _fetch_fl_draws(year)
        for d in draws:
            if d['draw_date'] not in existing:
                if db.insert_draw('FL', d['draw_date'],
                                  d['n1'], d['n2'], d['n3'], d['n4'], d['n5'], d['n6']):
                    inserted += 1
                    existing.add(d['draw_date'])
        return {"FL": inserted}

    if lotto_type in {"PB", "PD"}:
        pb_inserted, pd_inserted = _scrape_pb_pd(
            db.get_existing_dates("PB"),
            db.get_existing_dates("PD"),
            recent_only=True,
        )
        return {"PB": pb_inserted, "PD": pd_inserted}

    raise ValueError(f"Unsupported lotto type: {lotto_type}")


def start_background_scraper(on_pass_complete=None):
    """Launch daemon scraper thread. Returns immediately."""
    global _scraper_thread, _pass_complete_callback
    if _scraper_thread and _scraper_thread.is_alive():
        logger.info("Background scraper already running")
        return
    _pass_complete_callback = on_pass_complete
    _stop_event.clear()
    _scraper_thread = threading.Thread(target=_worker, name='lotto-scraper', daemon=True)
    _scraper_thread.start()
    logger.info("Background scraper started")


def stop_background_scraper():
    _stop_event.set()
