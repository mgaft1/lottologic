from pathlib import Path
import sys


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "files"))

from scraper import (
    _fetch_ca_latest_draws,
    _load_ca_published_draws,
    _load_fl_published_draws,
    parse_florida_official_pdf,
)


def _ca_draw(draw_date, numbers):
    return {
        "draw_date": draw_date,
        **{f"n{i}": number for i, number in enumerate(numbers, start=1)},
    }


def test_ca_newer_official_draw_supplements_published_history(monkeypatch):
    published = [
        _ca_draw("2026-12-02", [2, 9, 18, 31, 42, 7]),
        _ca_draw("2026-12-05", [3, 11, 19, 35, 44, 12]),
    ]
    official = _ca_draw("2026-12-09", [1, 12, 25, 32, 43, 10])
    monkeypatch.setattr("scraper._load_ca_published_draws", lambda _year: published)
    monkeypatch.setattr("scraper._fetch", lambda _url: "official page")
    monkeypatch.setattr("scraper.parse_calottery_ca_latest", lambda _html: [official])

    assert _fetch_ca_latest_draws() == [*published, official]


def test_ca_published_history_is_safe_fallback_when_official_fetch_fails(monkeypatch):
    published = [
        _ca_draw("2026-12-02", [2, 9, 18, 31, 42, 7]),
        _ca_draw("2026-12-05", [3, 11, 19, 35, 44, 12]),
    ]
    monkeypatch.setattr("scraper._load_ca_published_draws", lambda _year: published)
    monkeypatch.setattr("scraper._fetch", lambda _url: None)

    assert _fetch_ca_latest_draws() == published


def test_ca_older_official_draw_does_not_replace_verified_snapshot(monkeypatch):
    published = [_ca_draw("2026-12-05", [3, 11, 19, 35, 44, 12])]
    older = _ca_draw("2026-12-02", [1, 12, 25, 32, 43, 10])
    monkeypatch.setattr("scraper._load_ca_published_draws", lambda _year: published)
    monkeypatch.setattr("scraper._fetch", lambda _url: "official page")
    monkeypatch.setattr("scraper.parse_calottery_ca_latest", lambda _html: [older])

    assert _fetch_ca_latest_draws() == published


def test_parse_florida_official_pdf_ignores_double_play(monkeypatch):
    class FakePage:
        def extract_text(self, extraction_mode=None):
            assert extraction_mode == "layout"
            return (
                "07/22/26  3 - 14- 22- 32- 35 - 40  LOTTO   "
                "07/22/26  1 - 5- 8- 15- 16 - 46  LOTTO DP\n"
                "07/18/26  8 - 13- 26- 28- 32 - 48  LOTTO"
            )

    class FakeReader:
        def __init__(self, _stream):
            self.pages = [FakePage()]

    monkeypatch.setattr("scraper.PdfReader", FakeReader)

    draws = parse_florida_official_pdf(b"pdf", 2026)

    assert draws == [
        {
            "draw_date": "2026-07-18",
            "n1": 8,
            "n2": 13,
            "n3": 26,
            "n4": 28,
            "n5": 32,
            "n6": 48,
        },
        {
            "draw_date": "2026-07-22",
            "n1": 3,
            "n2": 14,
            "n3": 22,
            "n4": 32,
            "n5": 35,
            "n6": 40,
        },
    ]


def test_load_fl_published_draws():
    draws = _load_fl_published_draws(2026)

    assert draws[-1] == {
        "draw_date": "2026-12-05",
        "n1": 5,
        "n2": 17,
        "n3": 18,
        "n4": 24,
        "n5": 30,
        "n6": 35,
    }


def test_load_ca_published_draws():
    draws = _load_ca_published_draws(2026)

    assert draws[-1] == {
        "draw_date": "2026-12-05",
        "n1": 13,
        "n2": 15,
        "n3": 32,
        "n4": 40,
        "n5": 43,
        "n6": 5,
    }
