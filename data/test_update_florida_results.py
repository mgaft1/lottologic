from pathlib import Path
import json
import sys


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))

from update_florida_results import (
    merge_confirmed,
    parse_florida_official,
    parse_lottery_post,
    parse_lottery_valley,
    parse_lotto_numbers,
)


def _draw(draw_date, numbers):
    return {
        "draw_date": draw_date,
        **{f"n{i}": number for i, number in enumerate(numbers, start=1)},
    }


def _official_row(draw_date, numbers, game_id=3, game_name="LOTTO"):
    return {
        "Id": game_id,
        "GameName": game_name,
        "DrawDate": f"{draw_date} 12:00:00 AM",
        "DrawNumbers": [
            {"NumberType": f"wn{i}", "NumberPick": number}
            for i, number in enumerate(numbers, start=1)
        ],
    }


def test_parse_florida_official_accepts_base_lotto_and_excludes_double_play():
    payload = [
        _official_row("12/19/2026", [4, 9, 39, 41, 43, 52]),
        _official_row("12/19/2026", [1, 2, 3, 4, 5, 6], 150, "LOTTO DP"),
        _official_row("12/18/2026", [1, 2, 3, 4, 5, 6]),
        _official_row("12/16/2026", [24, 33, 36, 37, 42, 54]),
    ]

    assert parse_florida_official(json.dumps(payload), 2026) == [
        _draw("2026-12-19", [4, 9, 39, 41, 43, 52])
    ]


def test_merge_confirmed_requires_exact_two_source_agreement():
    existing = {"2026-12-05": _draw("2026-12-05", [5, 17, 18, 24, 30, 35])}
    agreed = _draw("2026-12-19", [4, 9, 39, 41, 43, 52])
    disputed = _draw("2026-12-16", [24, 33, 36, 37, 42, 51])
    different = _draw("2026-12-16", [1, 2, 3, 4, 5, 6])

    merged = merge_confirmed(
        existing,
        {
            "florida-official": [agreed, disputed],
            "lotto-numbers": [agreed, different],
        },
    )

    assert merged["2026-12-05"] == existing["2026-12-05"]
    assert merged["2026-12-19"] == agreed
    assert "2026-12-16" not in merged


def test_parse_lottery_post_uses_main_draw_not_double_play():
    page = """
    <h2>Lotto</h2>
    <p>Saturday, July 25, 2026</p>
    <ul><li>7</li><li>26</li><li>34</li><li>39</li><li>46</li><li>52</li></ul>
    <p>Double Play Drawing</p>
    <ul><li>1</li><li>4</li><li>29</li><li>35</li><li>41</li><li>51</li></ul>
    <h2>Mega Millions</h2>
    """

    assert parse_lottery_post(page, 2026)[0]["draw_date"] == "2026-07-25"
    assert parse_lottery_post(page, 2026)[0]["n1"] == 7
    assert parse_lottery_post(page, 2026)[0]["n6"] == 52


def test_parse_lottery_valley_reads_lotto_table_only():
    page = """
    <h3>Florida Lotto Past Results &amp; Winning Numbers History (Last 30 Days)</h3>
    <table>
      <tr><th>Date</th><th>Winning numbers</th></tr>
      <tr><td>Sat, Jul 25, 2026</td><td>7 26 34 39 46 52</td></tr>
      <tr><td>Wed, Jul 22, 2026</td><td>3 14 22 32 35 40</td></tr>
    </table>
    <h3>Florida Lotto Double Play Past Results</h3>
    """

    draws = parse_lottery_valley(page, 2026)

    assert [draw["draw_date"] for draw in draws] == ["2026-07-22", "2026-07-25"]
    assert draws[-1]["n1"] == 7
    assert draws[-1]["n6"] == 52


def test_parse_lotto_numbers_reads_current_year_archive():
    page = """
    <table><tbody><tr>
      <td class="noBefore colour date-row">Wed, Sep 23 2026</td>
      <td class="noBefore balls-row"><ul class="balls">
        <li class="ball ball">6</li><li class="ball ball">13</li>
        <li class="ball ball">22</li><li class="ball ball">40</li>
        <li class="ball ball">43</li><li class="ball ball">47</li>
      </ul></td>
    </tr></tbody></table>
    """

    assert parse_lotto_numbers(page, 2026) == [{
        "draw_date": "2026-09-23",
        "n1": 6, "n2": 13, "n3": 22, "n4": 40, "n5": 43, "n6": 47,
    }]
