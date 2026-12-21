from __future__ import annotations

import argparse
import html
import json
import re
import urllib.request
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path


SOURCES = {
    "florida-official": (
        "https://apim-website-prod-eastus.azure-api.net/"
        "drawgamesapp/searchgames?id=3&startDate=1-JAN-{year}&endDate=31-DEC-{year}"
    ),
    "lotto-numbers": "https://www.lottonumbers.com/florida-lotto/numbers/{year}",
}

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/150.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml",
    "Accept-Language": "en-US,en;q=0.9",
}


def _plain_text(fragment: str) -> str:
    fragment = re.sub(r"<(?:script|style)\b.*?</(?:script|style)>", " ", fragment,
                      flags=re.IGNORECASE | re.DOTALL)
    fragment = re.sub(r"<[^>]+>", "\n", fragment)
    return html.unescape(fragment).replace("\xa0", " ")


def _validated_draw(date_text: str, numbers: list[int], year: int) -> dict | None:
    draw_date = None
    for fmt in (
        "%A, %B %d, %Y",
        "%a, %b %d, %Y",
        "%a, %b %d %Y",
        "%Y-%m-%d",
        "%m/%d/%Y %I:%M:%S %p",
    ):
        try:
            draw_date = datetime.strptime(" ".join(date_text.split()), fmt)
            break
        except ValueError:
            pass
    if (
        draw_date is None
        or draw_date.year != year
        or draw_date.weekday() not in {2, 5}
        or len(numbers) != 6
        or numbers != sorted(numbers)
        or len(set(numbers)) != 6
        or any(number < 1 or number > 53 for number in numbers)
    ):
        return None

    return {
        "draw_date": draw_date.strftime("%Y-%m-%d"),
        **{f"n{i}": number for i, number in enumerate(numbers, start=1)},
    }


def parse_lottery_post(page: str, year: int) -> list[dict]:
    section_match = re.search(
        r"<h2\b[^>]*>\s*Lotto\s*</h2>(.*?)(?=<h2\b|$)",
        page,
        flags=re.IGNORECASE | re.DOTALL,
    )
    if not section_match:
        return []

    text = _plain_text(section_match.group(1))
    main_draw = re.split(r"Double\s+Play\s+Drawing", text, maxsplit=1,
                         flags=re.IGNORECASE)[0]
    date_match = re.search(
        r"(?:Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday),\s+"
        r"[A-Za-z]+\s+\d{1,2},\s+\d{4}",
        main_draw,
    )
    if not date_match:
        return []

    after_date = main_draw[date_match.end():]
    numbers = [int(value) for value in re.findall(r"(?<!\d)\d{1,2}(?!\d)", after_date)[:6]]
    draw = _validated_draw(date_match.group(0), numbers, year)
    return [draw] if draw else []


def parse_lottery_valley(page: str, year: int) -> list[dict]:
    section_match = re.search(
        r"<h3\b[^>]*>[^<]*Florida\s+Lotto\s+Past\s+Results.*?</h3>"
        r"(.*?)(?=<h3\b|$)",
        page,
        flags=re.IGNORECASE | re.DOTALL,
    )
    if not section_match:
        return []

    draws: dict[str, dict] = {}
    for row_html in re.findall(
        r"<tr\b[^>]*>(.*?)</tr>",
        section_match.group(1),
        flags=re.IGNORECASE | re.DOTALL,
    ):
        cells = re.findall(
            r"<td\b[^>]*>(.*?)</td>",
            row_html,
            flags=re.IGNORECASE | re.DOTALL,
        )
        if len(cells) < 2:
            continue
        date_text = " ".join(_plain_text(cells[0]).split())
        numbers = [
            int(value)
            for value in re.findall(r"(?<!\d)\d{1,2}(?!\d)", _plain_text(cells[1]))
        ]
        draw = _validated_draw(date_text, numbers, year)
        if draw:
            draws[draw["draw_date"]] = draw
    return sorted(draws.values(), key=lambda row: row["draw_date"])


def parse_lotto_numbers(page: str, year: int) -> list[dict]:
    """Parse the current-year Florida Lotto archive table."""
    draws: dict[str, dict] = {}
    for row_html in re.findall(
        r"<tr\b[^>]*>(.*?)</tr>",
        page,
        flags=re.IGNORECASE | re.DOTALL,
    ):
        date_match = re.search(
            r"<td\b[^>]*class=[\"'][^\"']*date-row[^\"']*[\"'][^>]*>"
            r"(.*?)</td>",
            row_html,
            flags=re.IGNORECASE | re.DOTALL,
        )
        balls_match = re.search(
            r"<ul\b[^>]*class=[\"'][^\"']*balls[^\"']*[\"'][^>]*>"
            r"(.*?)</ul>",
            row_html,
            flags=re.IGNORECASE | re.DOTALL,
        )
        if not date_match or not balls_match:
            continue
        date_text = " ".join(_plain_text(date_match.group(1)).split())
        numbers = [
            int(value)
            for value in re.findall(
                r"<li\b[^>]*>\s*(\d{1,2})\s*</li>",
                balls_match.group(1),
                flags=re.IGNORECASE | re.DOTALL,
            )
        ]
        draw = _validated_draw(date_text, numbers, year)
        if draw:
            draws[draw["draw_date"]] = draw
    return sorted(draws.values(), key=lambda row: row["draw_date"])


def parse_florida_official(page: str, year: int) -> list[dict]:
    """Parse strictly validated base LOTTO rows from Florida's official API."""
    try:
        payload = json.loads(page)
    except (TypeError, json.JSONDecodeError):
        return []
    if not isinstance(payload, list):
        return []

    required_types = {f"wn{i}" for i in range(1, 7)}
    draws: dict[str, dict] = {}
    for row in payload:
        if not isinstance(row, dict) or row.get("Id") != 3 or row.get("GameName") != "LOTTO":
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
        draw = _validated_draw(str(row.get("DrawDate", "")), numbers, year)
        if draw:
            draws[draw["draw_date"]] = draw
    return sorted(draws.values(), key=lambda row: row["draw_date"])


PARSERS = {
    "florida-official": parse_florida_official,
    "lottery-post": parse_lottery_post,
    "lottery-valley": parse_lottery_valley,
    "lotto-numbers": parse_lotto_numbers,
}


def fetch_source(name: str, url: str, year: int) -> list[dict]:
    headers = dict(HEADERS)
    if name == "florida-official":
        headers["x-partner"] = "web"
        headers["Accept"] = "application/json"
    request = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            page = response.read().decode(
                response.headers.get_content_charset() or "utf-8",
                errors="replace",
            )
    except Exception as exc:
        print(f"WARNING: {name} could not be downloaded: {exc}")
        return []

    draws = PARSERS[name](page, year)
    if draws:
        print(f"{name} returned {len(draws)} validated draw(s) through {draws[-1]['draw_date']}")
    else:
        print(f"WARNING: {name} returned no validated Florida Lotto draws")
    return draws


def _row_numbers(row: dict) -> tuple[int, ...]:
    return tuple(int(row[f"n{i}"]) for i in range(1, 7))


def load_existing(path: Path, year: int) -> dict[str, dict]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (FileNotFoundError, OSError, json.JSONDecodeError):
        return {}

    draws: dict[str, dict] = {}
    for row in payload.get("draws", []):
        try:
            normalized = _validated_draw(
                str(row["draw_date"]),
                list(_row_numbers(row)),
                year,
            )
        except (KeyError, TypeError, ValueError):
            normalized = None
        if normalized:
            draws[normalized["draw_date"]] = normalized
    return draws


def merge_confirmed(
    existing: dict[str, dict], source_draws: dict[str, list[dict]]
) -> dict[str, dict]:
    """Merge only results whose exact six numbers agree across two sources."""
    votes: dict[str, Counter[tuple[int, ...]]] = defaultdict(Counter)
    for draws in source_draws.values():
        for row in draws:
            votes[row["draw_date"]][_row_numbers(row)] += 1

    accepted = dict(existing)
    for draw_date, candidates in votes.items():
        numbers, agreement = candidates.most_common(1)[0]
        if agreement < 2:
            print(f"Skipping {draw_date}: result was not confirmed by two sources")
            continue
        accepted[draw_date] = {
            "draw_date": draw_date,
            **{f"n{i}": number for i, number in enumerate(numbers, start=1)},
        }
    return accepted


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=Path)
    parser.add_argument("--year", type=int, default=datetime.now().year)
    args = parser.parse_args()

    existing = load_existing(args.output, args.year)
    source_draws: dict[str, list[dict]] = {}

    source_urls = {
        name: url.format(year=args.year)
        for name, url in SOURCES.items()
    }
    for name, url in source_urls.items():
        draws = fetch_source(name, url, args.year)
        if not draws:
            continue
        source_draws[name] = draws

    accepted = merge_confirmed(existing, source_draws)

    if len(source_draws) < 2:
        print("WARNING: fewer than two sources were available; existing snapshot preserved")

    draws = sorted(accepted.values(), key=lambda row: row["draw_date"])
    if not draws:
        print("WARNING: no trusted Florida Lotto results available; nothing written")
        return
    snapshot_age = (datetime.now(timezone.utc).date() - datetime.strptime(
        draws[-1]["draw_date"], "%Y-%m-%d"
    ).date()).days
    if snapshot_age > 8:
        raise SystemExit(
            f"Florida Lotto snapshot is stale: latest trusted draw is "
            f"{draws[-1]['draw_date']} ({snapshot_age} days old)"
        )
    if accepted == existing:
        print(f"Florida Lotto snapshot is already current through {draws[-1]['draw_date']}")
        return

    payload = {
        "sources": list(source_urls.values()),
        "validation": "published only when two independent sources agree",
        "updated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "draws": draws,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    print(f"Published {len(draws)} trusted Florida Lotto draws through {draws[-1]['draw_date']}")


if __name__ == "__main__":
    main()
