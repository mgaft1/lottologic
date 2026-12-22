"""Isolated tests for the four-game local page."""

import io
import json
import sqlite3
import time
from unittest.mock import Mock

import pytest
from flask import Flask
from openpyxl import load_workbook

import db
import taro_forecasts as f


def draw_day(game, day):
    return day.weekday() in {"PB": [0, 2, 5], "MM": [1, 4], "CA": [2, 5], "FL": [2, 5]}[game]


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setattr(db, "DB_PATH", str(tmp_path / "local.db"))
    db.init_db()
    f.init_schema()
    app = Flask(__name__)
    app.secret_key = "test"
    app.testing = True
    f.register(app, lambda fn: fn, draw_day, Mock())
    return app.test_client()


def test_all_local_games(client):
    total = 0
    assert client.post("/taro-forecasts?game=PB", data={"action": "run"}).status_code == 403
    for game, n in {"PB": 95, "MM": 94, "FL": 53, "CA": 74}.items():
        url = "/taro-forecasts?game=" + game
        assert client.get(url).status_code == 200
        day = f.upcoming(game, draw_day, time.time()).date().isoformat()
        with client.session_transaction() as s:
            token = s["forecast_token"]
        form = {"token": token, "day": day, "action": "run"}
        assert client.post(url, data=form, follow_redirects=True).status_code == 200
        saved = f.history(game, day)
        rows = json.loads(saved["current"]["Readings"])
        assert len(rows) == n
        assert len({(r["pool"], r["n"]) for r in rows}) == n
        assert all(len({card[0] for card in r["cards"]}) == 3 for r in rows)
        total += n
        assert not saved["schedule"]["Enabled"]
        assert client.post(url, data=form).status_code == 303
        assert f.history(game, day)["current"]["Readings"] == saved["current"]["Readings"]
        response = client.get(url + "&export=xlsx&day=" + day)
        book = load_workbook(io.BytesIO(response.data))
        assert sum(sheet.max_row - 1 for sheet in book) == n
        with pytest.raises(sqlite3.IntegrityError), db._conn() as c:
            c.execute("DELETE FROM LocalTarotForecast")
    assert total == 316


def test_calculation():
    result = f.score([["Two of Wands", False], ["Six of Swords", False], ["Four of Cups", False]])
    assert (result["total"], result["label"]) == (-2, "Inconclusive")
    assert len(f.VALUES) == 78
    assert all(len(pair) == 2 and all(-5 <= v <= 5 for v in pair) for pair in f.VALUES.values())


def test_auto_and_matching(client, monkeypatch):
    with db._conn() as c:
        c.execute("UPDATE LocalTarotSchedule SET Enabled=1 WHERE Game='FL'")
    draw = f.upcoming("FL", draw_day, time.time() + 86400)
    monkeypatch.setattr(f.time, "time", lambda: draw.timestamp() - 3600)
    f.tick("FL", draw_day, Mock())
    day = draw.date().isoformat()
    assert f.history("FL", day)["current"]
    db.insert_draw("FL", day, 1, 2, 3, 4, 5, 6)
    assert not f.history("FL", day)["completed"]
    from contextlib import contextmanager

    monkeypatch.setattr(f.time, "time", lambda: draw.timestamp() + 100)
    original = db._conn

    @contextmanager
    def clock():
        with original() as c:
            c.create_function("strftime", 2, lambda *args: str(int(time.time())))
            yield c

    monkeypatch.setattr(db, "_conn", clock)
    db.mark_manual_draw("FL", day)
    assert not f.history("FL", day)["completed"]
    db.insert_draw("FL", day, 1, 2, 3, 4, 5, 6)
    f.tick("FL", draw_day, Mock())
    data = f.history("FL", day)
    assert data["completed"] == 1
    assert data["stats"]["Main numbers"]["drawn"] == 6
    assert client.get("/taro-forecasts?game=FL").status_code == 200
