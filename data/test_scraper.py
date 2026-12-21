from pathlib import Path
import sys


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "files"))

from scraper import (
    _fetch_ca_latest_draws,
    _fetch_fl_official_draws,
    _load_ca_published_draws,
    _load_fl_published_draws,
    parse_florida_official_api,
    parse_florida_official_pdf,
)


def _ca_draw(draw_date, numbers):
    return {
        "draw_date": draw_date,
        **{f"n{i}": number for i, number in enumerate(numbers, start=1)},
    }


def _fl_draw(draw_date, numbers):
    return {
        "draw_date": draw_date,
        **{f"n{i}": number for i, number in enumerate(numbers, start=1)},
    }


def _fl_api_row(draw_date, numbers, game_id=3, game_name="LOTTO"):
    return {
        "Id": game_id,
        "GameName": game_name,
        "DrawDate": draw_date,
        "DrawNumbers": [
            {"NumberType": f"wn{i}", "NumberPick": number}
            for i, number in enumerate(numbers, start=1)
        ],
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


def test_parse_florida_official_api_validates_base_game_rows():
    valid = _fl_api_row("12/16/2026 12:00:00 AM", [24, 33, 36, 37, 42, 51])
    double_play = _fl_api_row(
        "12/16/2026 12:00:00 AM", [1, 2, 3, 4, 5, 6], game_id=150, game_name="LOTTO DP"
    )
    wrong_day = _fl_api_row("12/15/2026 12:00:00 AM", [1, 2, 3, 4, 5, 6])
    out_of_range = _fl_api_row("12/12/2026 12:00:00 AM", [1, 2, 3, 4, 5, 54])

    assert parse_florida_official_api(
        [valid, double_play, wrong_day, out_of_range], 2026
    ) == [_fl_draw("2026-12-16", [24, 33, 36, 37, 42, 51])]


def test_fl_newer_official_draws_supplement_published_history(monkeypatch):
    published = [_fl_draw("2026-12-05", [5, 17, 18, 24, 30, 35])]
    official = [
        published[0],
        _fl_draw("2026-12-09", [3, 4, 8, 21, 22, 47]),
        _fl_draw("2026-12-12", [3, 8, 13, 27, 29, 44]),
        _fl_draw("2026-12-16", [24, 33, 36, 37, 42, 51]),
    ]
    monkeypatch.setattr("scraper._load_fl_published_draws", lambda _year: published)
    monkeypatch.setattr(
        "scraper._fetch_fl_official_api_draws", lambda _year, _start=None: official
    )

    assert _fetch_fl_official_draws(2026) == official


def test_fl_published_history_is_safe_fallback_when_official_fetches_fail(monkeypatch):
    published = [_fl_draw("2026-12-05", [5, 17, 18, 24, 30, 35])]
    monkeypatch.setattr("scraper._load_fl_published_draws", lambda _year: published)
    monkeypatch.setattr(
        "scraper._fetch_fl_official_api_draws", lambda _year, _start=None: []
    )
    monkeypatch.setattr("scraper._fetch_bytes", lambda _url: None)

    assert _fetch_fl_official_draws(2026) == published


def test_fl_older_official_data_does_not_replace_newer_snapshot(monkeypatch):
    published = [_fl_draw("2026-12-16", [24, 33, 36, 37, 42, 51])]
    older = [_fl_draw("2026-12-12", [3, 8, 13, 27, 29, 44])]
    monkeypatch.setattr("scraper._load_fl_published_draws", lambda _year: published)
    monkeypatch.setattr(
        "scraper._fetch_fl_official_api_draws", lambda _year, _start=None: older
    )
    monkeypatch.setattr("scraper._fetch_bytes", lambda _url: None)

    assert _fetch_fl_official_draws(2026) == published


def test_load_fl_published_draws():
    draws = _load_fl_published_draws(2026)

    assert draws[-1] == {
        "draw_date": "2026-12-19",
        "n1": 4,
        "n2": 9,
        "n3": 39,
        "n4": 41,
        "n5": 43,
        "n6": 52,
    }


def test_load_ca_published_draws():
    draws = _load_ca_published_draws(2026)

    assert draws[-1] == {
        "draw_date": "2026-12-19",
        "n1": 12,
        "n2": 14,
        "n3": 26,
        "n4": 38,
        "n5": 44,
        "n6": 4,
    }
