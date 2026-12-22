"""Local, versioned forecasts. All game dates are local; stored instants are UTC."""

import hashlib
import io
import json
import logging
import os
import secrets
import sqlite3
import subprocess
import threading
import time
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from flask import abort, redirect, render_template, request, send_file, session, url_for
from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill

import db
import scraper

ROOT = Path(__file__).parent
VALUES = json.loads((ROOT / "taro_values.json").read_text(encoding="utf8"))
LABELS = ("Inconclusive", "Weak", "Leaning", "Qualified", "Moderate", "Strong")
POSITIONS = ("Background", "Present", "Direction")
WEIGHTS = (2, 5, 3)
# Main pool, number drawn, bonus pool, bonus label, zone and drawing time.
ET = "America/New_York"
GAMES = {
    "PB": ("Powerball", 69, 5, 26, "Powerball", ET, 22, 59),
    "MM": ("Mega Millions", 70, 5, 24, "Mega Ball", ET, 23, 0),
    "CA": ("California Lotto", 47, 5, 27, "Mega number", "America/Los_Angeles", 19, 57),
    "FL": ("Florida Lotto", 53, 6, 0, "", ET, 23, 15),
}
METHOD = (
    "Local 1 Â· "
    + hashlib.sha256(
        json.dumps([VALUES, WEIGHTS, LABELS, GAMES], sort_keys=True).encode()
        + (ROOT / "static/taro_deck.js").read_bytes().replace(b"\r\n", b"\n")
    ).hexdigest()[:10]
)
LOG = logging.getLogger(__name__)


def init_schema():
    with db._conn() as c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS LocalTarotForecast(
          Game TEXT, Day TEXT, Deadline INTEGER NOT NULL, Created INTEGER NOT NULL,
          Method TEXT NOT NULL, Readings TEXT NOT NULL, PRIMARY KEY(Game,Day),
          CHECK(Created<Deadline));
        CREATE TABLE IF NOT EXISTS LocalTarotOutcome(
          Game TEXT, Day TEXT, Retrieved INTEGER NOT NULL, Numbers TEXT NOT NULL,
          PRIMARY KEY(Game,Day), FOREIGN KEY(Game,Day) REFERENCES LocalTarotForecast(Game,Day));
        CREATE TABLE IF NOT EXISTS LocalTarotSchedule(
          Game TEXT PRIMARY KEY, Enabled INTEGER NOT NULL DEFAULT 0, LastCheck INTEGER,
          Error TEXT, NextRefresh INTEGER DEFAULT 0);
        CREATE TRIGGER IF NOT EXISTS LocalTarotDeadline BEFORE INSERT ON LocalTarotForecast
        WHEN NEW.Deadline<=CAST(strftime('%s','now') AS INTEGER)
        OR EXISTS(SELECT 1 FROM LocalTarotForecast WHERE Game=NEW.Game AND Day=NEW.Day)
        BEGIN SELECT RAISE(ABORT,'Closed or recorded draw'); END;
        CREATE TRIGGER IF NOT EXISTS LocalTarotResultGuard BEFORE INSERT ON LocalTarotOutcome
        WHEN NOT EXISTS(SELECT 1 FROM LocalTarotForecast WHERE Game=NEW.Game AND Day=NEW.Day
          AND Deadline<=CAST(strftime('%s','now') AS INTEGER))
        OR EXISTS(SELECT 1 FROM LocalTarotOutcome WHERE Game=NEW.Game AND Day=NEW.Day)
        BEGIN SELECT RAISE(ABORT,'Invalid outcome'); END;
        """)
        for table in ("LocalTarotForecast", "LocalTarotOutcome"):
            for op in ("UPDATE", "DELETE"):
                c.execute(f"""CREATE TRIGGER IF NOT EXISTS {table}_{op} BEFORE {op} ON {table}
                    BEGIN SELECT RAISE(ABORT,'Immutable record'); END""")
        c.executemany("INSERT OR IGNORE INTO LocalTarotSchedule(Game) VALUES(?)", [(g,) for g in GAMES])


def upcoming(game, is_draw_day, ts):
    zone, h, m = GAMES[game][-3:]
    local = datetime.fromtimestamp(ts, ZoneInfo(zone))
    draw = local.replace(hour=h, minute=m, second=0, microsecond=0)
    while draw <= local or not is_draw_day(game, draw.date()):
        draw += timedelta(days=1)
    return draw


def score(cards):
    if len(cards) != 3 or len({name for name, rev in cards}) != 3:
        raise ValueError("Invalid three-card spread")
    if any(name not in VALUES or type(rev) is not bool for name, rev in cards):
        raise ValueError("Invalid card")
    parts = [[name, rev, VALUES[name][int(rev)]] for name, rev in cards]
    total = sum(w * part[2] for w, part in zip(WEIGHTS, parts))
    level = ((abs(total) + 5) // 10) * (-1 if total < 0 else 1)
    label = LABELS[abs(level)] + (" Yes" if level > 0 else " No" if level < 0 else "")
    return {"cards": parts, "total": total, "level": level, "label": label}


def spreads(count):
    # Load exactly the same deck as the manual page, once per game.
    code = """const {deck,drawSpread}=require('./taro_deck.js');
    if(deck.length!==78 || new Set(deck.map(c=>c.name)).size!==78) throw Error('Deck mismatch');
    console.log(JSON.stringify(Array.from({length:Number(process.argv[1])},
      ()=>drawSpread().map(c=>[c.name,c.isReversed]))));"""
    result = subprocess.run(
        ["node", "-e", code, str(count)],
        cwd=ROOT / "static",
        capture_output=True,
        check=True,
        timeout=10,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        env={k: os.environ[k] for k in ("PATH", "SystemRoot") if k in os.environ},
    )
    cards = json.loads(result.stdout)
    if len(cards) != count:
        raise ValueError("Incomplete forecast")
    return iter(cards)


def generate(game, draw):
    title, main, count, bonus, name, *_ = GAMES[game]
    day = draw.date().isoformat()
    deadline = int(draw.timestamp())
    with db._conn() as c:
        c.execute("BEGIN IMMEDIATE")
        if c.execute("SELECT 1 FROM LocalTarotForecast WHERE Game=? AND Day=?", (game, day)).fetchone():
            return
        if (
            time.time() >= deadline
            or c.execute(
                "SELECT 1 FROM DrawHistory WHERE LottoType=? AND DrawDate=?", (game, day)
            ).fetchone()
        ):
            raise ValueError("Draw already recorded or closed")
        source = spreads(main + bonus)
        rows = []
        for pool, size in (("Main", main), ("Bonus", bonus)):
            for n in range(1, size + 1):
                target = (
                    f"among the {count} winning main numbers" if pool == "Main" else f"the winning {name}"
                )
                rows.append(
                    dict(
                        pool=pool,
                        n=n,
                        question=f"Will number {n} be {target} in the {title} drawing on {day}?",
                        **score(next(source)),
                    )
                )
        c.execute(
            """INSERT INTO LocalTarotForecast VALUES(?,?,?,CAST(strftime('%s','now') AS INTEGER),?,?)""",
            (game, day, deadline, METHOD, json.dumps(rows)),
        )
        c.execute("UPDATE LocalTarotSchedule SET Error=NULL WHERE Game=?", (game,))


def match(game):
    _, size, count, bonus, *_ = GAMES[game]
    with db._conn() as c:
        c.execute("BEGIN IMMEDIATE")
        draws = c.execute(
            """SELECT f.Day,d.Nbr1,d.Nbr2,d.Nbr3,d.Nbr4,d.Nbr5,d.Nbr6
            FROM LocalTarotForecast f JOIN DrawHistory d ON d.LottoType=f.Game AND d.DrawDate=f.Day
            WHERE f.Game=? AND f.Deadline<=? AND NOT EXISTS
            (SELECT 1 FROM ManualDrawOverrides WHERE LottoType=f.Game AND DrawDate=f.Day)
            AND NOT EXISTS(SELECT 1 FROM LocalTarotOutcome WHERE Game=f.Game AND Day=f.Day)""",
            (game, int(time.time())),
        ).fetchall()
        for row in draws:
            balls = list(row[1:])
            if len(set(balls[:count])) != count or not all(
                type(n) is int and 1 <= n <= size for n in balls[:count]
            ):
                continue
            if bonus and not (type(balls[-1]) is int and 1 <= balls[-1] <= bonus):
                continue
            c.execute(
                "INSERT INTO LocalTarotOutcome VALUES(?,?,?,?)",
                (game, row[0], int(time.time()), json.dumps(balls)),
            )


def tick(game, is_draw_day, on_insert):
    ts = int(time.time())
    draw = upcoming(game, is_draw_day, ts)
    with db._conn() as c:
        enabled = c.execute("SELECT Enabled FROM LocalTarotSchedule WHERE Game=?", (game,)).fetchone()[0]
        pending = c.execute(
            """SELECT 1 FROM LocalTarotForecast f WHERE Game=? AND Deadline<=?
           AND NOT EXISTS(SELECT 1 FROM LocalTarotOutcome WHERE Game=f.Game AND Day=f.Day)""",
            (game, ts),
        ).fetchone()
    if enabled and ts >= draw.replace(hour=12, minute=0).timestamp():
        generate(game, draw)
    if pending:
        match(game)
        with db._conn() as c:
            refresh = c.execute(
                """UPDATE LocalTarotSchedule SET NextRefresh=? WHERE Game=? AND NextRefresh<=?
                AND EXISTS(SELECT 1 FROM LocalTarotForecast f WHERE Game=? AND Deadline<=?
                AND NOT EXISTS(SELECT 1 FROM LocalTarotOutcome WHERE Game=f.Game AND Day=f.Day))""",
                (ts + 900, game, ts, game, ts),
            ).rowcount
        if refresh:
            summary = scraper.refresh_lotto_type(game)
            match(game)
            if any(summary.values()):
                on_insert(summary)
    if enabled or pending:
        with db._conn() as c:
            c.execute("UPDATE LocalTarotSchedule SET LastCheck=?,Error=NULL WHERE Game=?", (ts, game))


def worker(is_draw_day, on_insert):
    while True:
        for game in GAMES:
            try:
                tick(game, is_draw_day, on_insert)
            except Exception as exc:
                LOG.exception("Local Tarot check failed for %s", game)
                try:
                    with db._conn() as c:
                        c.execute(
                            "UPDATE LocalTarotSchedule SET Error=? WHERE Game=?",
                            (type(exc).__name__ + " during scheduled check. Retrying.", game),
                        )
                except Exception:
                    LOG.exception("Cannot log schedule status")
        time.sleep(300)


def split(rows, winners, game):
    result = []
    for pool, title, drawn in [("Main", "Main numbers", GAMES[game][2]), ("Bonus", GAMES[game][4], 1)]:
        items = [r for r in rows if r["pool"] == pool]
        if not items:
            continue
        wins = winners[:drawn] if pool == "Main" else winners[5:]
        for item in items:
            item["hit"] = item["n"] in wins
        pos = [r for r in items if r["level"] > 0]
        result.append(
            {
                "title": title,
                "pool": pool,
                "items": items,
                "positive": pos,
                "wins": wins,
                "actual": sum(r["hit"] for r in pos),
                "expected": drawn * len(pos) / len(items),
                "drawn": drawn,
            }
        )
    return result


def history(game, selected):
    match(game)
    with db._conn() as c:
        schedule = dict(c.execute("SELECT * FROM LocalTarotSchedule WHERE Game=?", (game,)).fetchone())
        records = c.execute(
            """SELECT f.*,o.Numbers FROM LocalTarotForecast f
           LEFT JOIN LocalTarotOutcome o USING(Game,Day) WHERE f.Game=? ORDER BY Day DESC""",
            (game,),
        ).fetchall()
    current = (
        next((r for r in records if r["Day"] == selected), None)
        if selected
        else (records[0] if records else None)
    )
    if selected and current is None:
        abort(404)
    method = current["Method"] if current else METHOD
    pools = []
    stats = {}
    completed = 0
    for r in records:
        if r["Method"] != method:
            continue
        groups = split(json.loads(r["Readings"]), json.loads(r["Numbers"] or "[]"), game)
        if r is current:
            pools = groups
        if not r["Numbers"]:
            continue
        completed += 1
        for group in groups:
            key = group["title"]
            total = stats.setdefault(key, {"actual": 0, "expected": 0, "drawn": 0, "curve": []})
            for k in ("actual", "expected", "drawn"):
                total[k] += group[k]
            total["curve"].append([group["actual"], group["expected"]])
    for item in stats.values():
        a = b = 0
        pts = [[], []]
        for i, (x, y) in enumerate(reversed(item["curve"]), 1):
            a += x
            b += y
            for line, val in zip(pts, [a, b]):
                line.append(
                    f"{i * 300 / completed:.2f},{80 - val * 76 / max(1, item['actual'], item['expected']):.2f}"
                )
        item["lines"] = ["0,80 " + " ".join(line) for line in pts]
    return {
        "current": current,
        "records": records,
        "pools": pools,
        "schedule": schedule,
        "method": method,
        "completed": completed,
        "stats": stats,
    }


def export(game, record, pools):
    wb = Workbook()
    wb.remove(wb.active)
    for group in pools:
        ws = wb.create_sheet(group["title"])
        ws.append(
            ["Number", "Classification", "Weighted score", "Winner"]
            + [p + s for p in POSITIONS for s in ("", " orientation", " value", " weighted")]
            + ["Question", "Drawing", "Method", "Generated UTC"]
        )
        for item in group["items"]:
            fields = [
                v
                for (name, rev, score), weight in zip(item["cards"], WEIGHTS)
                for v in (name, "Reversed" if rev else "Upright", score, score * weight / 10)
            ]
            ws.append(
                [
                    item["n"],
                    item["label"],
                    item["total"] / 10,
                    ("Yes" if item["hit"] else "No") if group["wins"] else "Pending",
                ]
                + fields
                + [
                    item["question"],
                    record["Day"],
                    record["Method"],
                    time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(record["Created"])),
                ]
            )
            ws.cell(ws.max_row, 3).number_format = "+0.0;-0.0;0.0"
            ws.cell(ws.max_row, 2).fill = PatternFill(
                "solid",
                fgColor="DCFCE7" if item["level"] > 0 else "FEE2E2" if item["level"] < 0 else "FEF3C7",
            )
        for cell in ws[1]:
            cell.font = Font(color="FFFFFF", bold=True)
            cell.fill = PatternFill("solid", fgColor="165DCC")
        for col in ws.columns:
            ws.column_dimensions[col[0].column_letter].width = min(
                65, max(len(str(c.value)) for c in col) + 5
            )
        ws.freeze_panes = "B2"
        ws.auto_filter.ref = ws.dimensions
    buffer = io.BytesIO()
    wb.save(buffer)
    buffer.seek(0)
    return send_file(buffer, as_attachment=True, download_name=f"{game}-Tarot-{record['Day']}.xlsx")


def register(app, login_required, is_draw_day, on_insert):
    @app.route("/taro-forecasts", methods=["GET", "POST"])
    @login_required
    def tarot_forecasts():
        game = request.args.get("game", "PB")
        if game not in GAMES:
            abort(400)
        draw = upcoming(game, is_draw_day, time.time())
        day = draw.date().isoformat()
        token = session.setdefault("forecast_token", secrets.token_hex(24))
        error = None
        if request.method == "POST":
            if not secrets.compare_digest(request.form.get("token", "").encode(), token.encode()):
                abort(403)
            action = request.form.get("action")
            if action == "run":
                if request.form.get("day") != day:
                    error = "This drawing has closed. Check the new date and try again."
                else:
                    try:
                        generate(game, draw)
                    except (
                        ValueError,
                        OSError,
                        subprocess.SubprocessError,
                        sqlite3.IntegrityError,
                    ) as exc:
                        LOG.warning("Forecast unavailable for %s (%s)", game, type(exc).__name__)
                        error = "The drawing is closed or the local deck could not run. Check Node.js and the server log."
                    else:
                        return redirect(url_for("tarot_forecasts", game=game, day=day), 303)
            elif action in ("enable", "disable"):
                with db._conn() as c:
                    c.execute(
                        "UPDATE LocalTarotSchedule SET Enabled=?,Error=NULL WHERE Game=?",
                        (int(action == "enable"), game),
                    )
                return redirect(url_for("tarot_forecasts", game=game), 303)
            else:
                abort(400)
        data = history(game, request.args.get("day"))
        if request.args.get("export") == "xlsx" and data["current"]:
            return export(game, data["current"], data["pools"])
        return render_template(
            "taro_forecasts.html",
            game=game,
            games=GAMES,
            token=token,
            error=error,
            day=day,
            draw=draw,
            labels=LABELS,
            positions=POSITIONS,
            weights=WEIGHTS,
            now=time.time(),
            saved="saved_tickets_page" in app.view_functions,
            **data,
        )


def start(is_draw_day, on_insert):
    init_schema()
    if os.environ.get("LOTTO_BACKGROUND_TAROT", "1") != "0":
        threading.Thread(
            target=worker, args=(is_draw_day, on_insert), daemon=True, name="local-tarot"
        ).start()
