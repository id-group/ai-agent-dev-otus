"""ДЗ lesson-9: агент-контекст «Рыночный аналитик» (agent_market_analyst).

Источник контекста по HTTP-протоколу (требование ДЗ — «файл или API», здесь и то и другое):
- файл portfolio.json — состав портфеля (акции MOEX + валюты ЦБ РФ);
- API MOEX ISS — котировки акций (JSON, без ключа);
- API ЦБ РФ XML_daily.asp — курсы валют (windows-1251, без ключа).

Эндпоинты:
- GET  /agent-card — карточка агента (имя, описание, skills) — discovery в стиле A2A;
- POST /analyze    — JSON {status, market_analysis, sources, trace, ...};
- GET  /healthz    — {status: "OK"}.

Запуск:  python context_agent.py [--port 8100] [--offline]
Проверки: python context_agent.py --self-test   (полностью офлайн)

Ошибка внешней зависимости не роняет сервер: источник помечается "error", в ответе
оказывается только то, что удалось получить; совсем непредвиденное — status "ERROR".
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import threading
import urllib.error
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from xml.etree import ElementTree

from common import http_json, load_dotenv, new_id, now_iso

# --- 1. Конфигурация ----------------------------------------------------------

PORTFOLIO_FILE = Path(__file__).with_name("portfolio.json")
CBR_URL = "https://www.cbr.ru/scripts/XML_daily.asp"
MOEX_URL_TPL = (
    "https://iss.moex.com/iss/engines/stock/markets/shares/boards/TQBR/"
    "securities/{symbol}.json?iss.meta=off&iss.only=securities"
    "&securities.columns=SECID,SHORTNAME,LAST,PREVPRICE"
)
DEFAULT_PORT = 8100
FETCH_TIMEOUT_S = 10.0

AGENT_CARD = {
    "name": "agent_market_analyst",
    "description": (
        "Рыночный аналитик: считывает портфель из portfolio.json, берёт котировки акций "
        "с MOEX ISS и курсы валют ЦБ РФ, считает стоимость в рублях, дневное изменение "
        "и нереализованный PnL. Отдаёт структурированный контекст агенту-диспетчеру."
    ),
    "version": "1.0",
    "url": "http://127.0.0.1:8100",
    "skills": [
        {
            "id": "market_snapshot",
            "name": "Снимок рынка для портфеля",
            "input": "POST /analyze, тело необязательно ({})",
            "output": "JSON: status, market_analysis {stocks, currencies, totals}, "
                      "sources {cbr, moex}, trace",
        }
    ],
    "capabilities": {"transport": "HTTP/JSON", "streaming": False},
}

# Фикстуры для offline-режима (значения как в живых ответах ЦБ/MOEX, декабрь 2026).
FIXTURE_CBR: dict[str, dict] = {
    "USD": {"rate": 82.838, "prev_rate": 82.650},
    "EUR": {"rate": 89.9289, "prev_rate": 89.7217},
    "CNY": {"rate": 12.4365, "prev_rate": 12.4609},
}
FIXTURE_MOEX: dict[str, dict] = {
    "SBER": {"name": "Сбербанк", "last": 283.32, "prev": 280.16},
    "GAZP": {"name": "Газпром", "last": 136.44, "prev": 135.90},
    "LKOH": {"name": "Лукойл", "last": 6995.0, "prev": 7030.0},
}


# --- 2. Источник контекста: файл портфеля -------------------------------------

def load_portfolio(path: Path = PORTFOLIO_FILE) -> dict:
    """Читает portfolio.json и проверяет минимальную структуру."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise RuntimeError(f"Не найден файл портфеля: {path}") from exc
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"Портфель {path.name} не читается как JSON: {exc}") from exc
    for section in ("stocks", "currencies"):
        rows = data.get(section)
        if not isinstance(rows, list) or not rows:
            raise RuntimeError(f"portfolio.json: секция '{section}' пуста или отсутствует")
    for st in data["stocks"]:
        for field in ("symbol", "qty", "buy_price"):
            if field not in st:
                raise RuntimeError(f"portfolio.json: в акции нет поля '{field}'")
    for cur in data["currencies"]:
        for field in ("code", "qty", "buy_rate"):
            if field not in cur:
                raise RuntimeError(f"portfolio.json: в валюте нет поля '{field}'")
    return data


# --- 3. Внешние API: ЦБ РФ и MOEX ISS ------------------------------------------

def parse_cbr_xml(source: bytes | str) -> dict[str, dict]:
    """XMLDaily -> {CODE: {rate, prev_rate}} (rate на 1 единицу, десятичная запятая).

    Принимает сырые bytes (как отдаёт ЦБ: windows-1251 с XML-декларацией) или str.
    ElementTree не умеет парсить str с декларацией encoding — для str декларация
    вырезается, bytes декодируются сами по своей декларации.
    Nominal > 1 (например, CNY за 10 юаней) делится; ValuePrevious в свежих
    выпусках ЦБ нет — тогда prev_rate = None.
    """
    if isinstance(source, str):
        source = re.sub(r"^<\?xml[^>]*\?>", "", source).strip().encode("utf-8")
    rates: dict[str, dict] = {}
    root = ElementTree.fromstring(source)
    for valute in root.findall("Valute"):
        code = (valute.findtext("CharCode") or "").strip().upper()
        try:
            nominal = float((valute.findtext("Nominal") or "1").replace(" ", "")) or 1.0
            rate = float((valute.findtext("Value") or "").replace(",", ".")) / nominal
            prev_text = (valute.findtext("ValuePrevious") or "").replace(",", ".")
            prev = float(prev_text) / nominal if prev_text else None
        except ValueError:
            continue
        if code:
            rates[code] = {"rate": round(rate, 4),
                           "prev_rate": round(prev, 4) if prev is not None else None}
    return rates


def cbr_publish_date(source: bytes | str) -> str | None:
    """Атрибут Date XMLDaily (дд.мм.гггг) — дата опубликованного курса."""
    if isinstance(source, str):
        source = re.sub(r"^<\?xml[^>]*\?>", "", source).strip().encode("utf-8")
    return ElementTree.fromstring(source).get("Date")


def fetch_cbr(codes: list[str]) -> tuple[dict[str, dict], str]:
    """Курсы ЦБ РФ сегодня + предыдущий выпуск через ?date_req=.

    Возвращает ({CODE: {rate, prev_rate|None}}, флаг live|error).
    prev_rate = None допустим (нет данных за предыдущую дату) — дневная дельта
    тогда 0, это отдельная строка trace.
    """
    try:
        status, raw = http_json("GET", CBR_URL, timeout=FETCH_TIMEOUT_S)
        if status != 200 or not isinstance(raw, bytes):
            return {}, "error"
        today = parse_cbr_xml(raw)
        date_attr = cbr_publish_date(raw)
    except (urllib.error.URLError, TimeoutError, OSError,
            ElementTree.ParseError, ValueError):
        return {}, "error"
    picked = {c: {"rate": today[c]["rate"], "prev_rate": today[c]["prev_rate"]}
              for c in codes if c in today}
    if date_attr and any(v["prev_rate"] is None for v in picked.values()):
        try:
            prev_day = (datetime.strptime(date_attr, "%d.%m.%Y")
                        - timedelta(days=1)).strftime("%d.%m.%Y")
            status, raw_prev = http_json(
                "GET", f"{CBR_URL}?date_req={prev_day}", timeout=FETCH_TIMEOUT_S)
            if status == 200 and isinstance(raw_prev, bytes):
                prev_rates = parse_cbr_xml(raw_prev)
                for c, entry in picked.items():
                    if entry["prev_rate"] is None and c in prev_rates:
                        entry["prev_rate"] = prev_rates[c]["rate"]
        except (urllib.error.URLError, TimeoutError, OSError,
                ElementTree.ParseError, ValueError):
            pass  # без предыдущего курса живём: prev_rate остаётся None
    return picked, ("live" if picked else "error")


def parse_moex_security(obj: dict, symbol: str) -> dict | None:
    """ISS-ответ бумаги -> {name, last, prev}; нет данных/битый формат -> None."""
    section = (obj or {}).get("securities") or {}
    columns = section.get("columns") or []
    rows = section.get("data") or []
    if not rows:
        return None
    row = dict(zip(columns, rows[0]))
    last, prev = row.get("LAST"), row.get("PREVPRICE")
    if last is None and prev is None:
        return None
    last_f = float(last if last is not None else prev)
    prev_f = float(prev if prev is not None else last)
    return {
        "name": str(row.get("SHORTNAME") or symbol),
        "last": round(last_f, 2),
        "prev": round(prev_f, 2),
    }


def fetch_moex(symbols: list[str]) -> tuple[dict[str, dict], str]:
    """Котировки MOEX ISS. Возвращает ({SYMBOL: {name,last,prev}}, флаг live|partial|error)."""
    quotes: dict[str, dict] = {}
    failed = 0
    for symbol in symbols:
        parsed = None
        try:
            status, body = http_json("GET", MOEX_URL_TPL.format(symbol=symbol),
                                     timeout=FETCH_TIMEOUT_S)
            if status == 200 and isinstance(body, dict):
                parsed = parse_moex_security(body, symbol)
        except (urllib.error.URLError, TimeoutError, OSError, ValueError):
            parsed = None
        if parsed:
            quotes[symbol] = parsed
        else:
            failed += 1
    if quotes and failed == 0:
        flag = "live"
    elif quotes:
        flag = "partial"
    else:
        flag = "error"
    return quotes, flag


# --- 4. Сборка контекста --------------------------------------------------------

def build_market_analysis(portfolio: dict, quotes: dict[str, dict],
                          rates: dict[str, dict]) -> dict:
    """Портфель + котировки -> структурированный контекст для LLM (всё в рублях)."""
    stocks_out: list[dict] = []
    currencies_out: list[dict] = []
    missing: list[str] = []

    for st in portfolio["stocks"]:
        q = quotes.get(st["symbol"])
        if not q:
            missing.append(st["symbol"])
            continue
        qty = float(st["qty"])
        value = qty * q["last"]
        day = qty * (q["last"] - q["prev"])
        pnl = qty * (q["last"] - float(st["buy_price"]))
        stocks_out.append({
            "symbol": st["symbol"],
            "name": q["name"],
            "qty": qty,
            "last": q["last"],
            "prev": q["prev"],
            "buy_price": float(st["buy_price"]),
            "value_rub": round(value, 2),
            "day_change_rub": round(day, 2),
            "pnl_rub": round(pnl, 2),
        })

    for cur in portfolio["currencies"]:
        r = rates.get(cur["code"])
        if not r:
            missing.append(cur["code"])
            continue
        qty = float(cur["qty"])
        prev_rate = r.get("prev_rate")
        value = qty * r["rate"]
        day = qty * (r["rate"] - prev_rate) if prev_rate is not None else 0.0
        pnl = qty * (r["rate"] - float(cur["buy_rate"]))
        currencies_out.append({
            "code": cur["code"],
            "name": cur.get("name", cur["code"]),
            "qty": qty,
            "rate": r["rate"],
            "prev_rate": prev_rate,
            "buy_rate": float(cur["buy_rate"]),
            "value_rub": round(value, 2),
            "day_change_rub": round(day, 2),
            "pnl_rub": round(pnl, 2),
        })

    value = round(sum(x["value_rub"] for x in stocks_out + currencies_out), 2)
    day = round(sum(x["day_change_rub"] for x in stocks_out + currencies_out), 2)
    pnl = round(sum(x["pnl_rub"] for x in stocks_out + currencies_out), 2)
    base = value - day
    return {
        "as_of": now_iso(),
        "currency": "RUB",
        "stocks": stocks_out,
        "currencies": currencies_out,
        "totals": {
            "value_rub": value,
            "day_change_rub": day,
            "day_change_pct": round(day / base * 100, 2) if base else 0.0,
            "pnl_rub": pnl,
        },
        "missing_symbols": missing,
    }


def analyze(offline: bool = False) -> dict:
    """Полный ответ агента: портфель + внешние данные + расчёты, с журналом trace."""
    trace: list[dict] = []
    try:
        portfolio = load_portfolio()
        trace.append({"step": "portfolio_loaded",
                      "stocks": len(portfolio["stocks"]),
                      "currencies": len(portfolio["currencies"])})
        symbols = [st["symbol"] for st in portfolio["stocks"]]
        codes = [cur["code"] for cur in portfolio["currencies"]]

        if offline:
            rates, cbr_src = {c: FIXTURE_CBR[c] for c in codes if c in FIXTURE_CBR}, "fixture"
            quotes, moex_src = ({s: FIXTURE_MOEX[s] for s in symbols
                                 if s in FIXTURE_MOEX}, "fixture")
        else:
            rates, cbr_src = fetch_cbr(codes)
            quotes, moex_src = fetch_moex(symbols)
        trace.append({"step": "cbr_fetched", "source": cbr_src, "count": len(rates)})
        trace.append({"step": "moex_fetched", "source": moex_src, "count": len(quotes)})

        analysis = build_market_analysis(portfolio, quotes, rates)
        trace.append({"step": "analysis_built",
                      "portfolio_value_rub": analysis["totals"]["value_rub"]})
        return {
            "status": "OK",
            "agent": AGENT_CARD["name"],
            "request_id": new_id(),
            "generated_at": now_iso(),
            "sources": {"cbr": cbr_src, "moex": moex_src},
            "market_analysis": analysis,
            "trace": trace,
        }
    except Exception as exc:  # агент живёт дальше; ошибка — в поле status
        return {
            "status": "ERROR",
            "agent": AGENT_CARD["name"],
            "request_id": new_id(),
            "generated_at": now_iso(),
            "error": f"{type(exc).__name__}: {exc}",
            "trace": trace,
        }


# --- 5. HTTP-сервер агента -------------------------------------------------------

class ContextHandler(BaseHTTPRequestHandler):
    server_version = "MarketAnalystAgent/1.0"
    offline_mode = False

    def _send_json(self, status: int, obj: dict) -> None:
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except OSError:
            pass  # клиент отвалился

    def do_GET(self) -> None:  # noqa: N802 (api http.server)
        if self.path == "/agent-card":
            self._send_json(200, AGENT_CARD)
        elif self.path == "/health":
            self._send_json(200, {"status": "OK", "agent": AGENT_CARD["name"]})
        else:
            self._send_json(404, {"error": f"нет такого пути: {self.path}"})

    def do_POST(self) -> None:  # noqa: N802
        if self.path != "/analyze":
            self._send_json(404, {"error": f"нет такого пути: {self.path}"})
            return
        length = int(self.headers.get("Content-Length") or 0)
        if length:  # тело необязательное; если это JSON с symbols/codes — используем фильтром
            try:
                override = json.loads(self.rfile.read(length).decode("utf-8"))
            except (json.JSONDecodeError, UnicodeDecodeError):
                override = {}
        else:
            override = {}
        result = analyze(offline=self.offline_mode)
        if isinstance(override, dict) and override:
            analysis = result.get("market_analysis")
            if isinstance(analysis, dict):
                if override.get("symbols"):
                    keep = {s.upper() for s in override["symbols"]}
                    analysis["stocks"] = [x for x in analysis["stocks"]
                                          if x["symbol"] in keep]
                if override.get("codes"):
                    keep = {c.upper() for c in override["codes"]}
                    analysis["currencies"] = [x for x in analysis["currencies"]
                                              if x["code"] in keep]
        self._send_json(200, result)

    def log_message(self, fmt: str, *args) -> None:
        print(f"[context_agent] {self.address_string()} {fmt % args}")


def serve(port: int = DEFAULT_PORT, offline: bool = False) -> ThreadingHTTPServer:
    """Поднимает сервер агента; port=0 — временный порт (берётся из server_address)."""
    ContextHandler.offline_mode = offline
    server = ThreadingHTTPServer(("127.0.0.1", port), ContextHandler)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server


# --- 6. CLI + self-test -----------------------------------------------------------

def _self_test() -> int:
    passed = failed = 0

    def check(name: str, ok: bool, detail: str = "") -> None:
        nonlocal passed, failed
        if ok:
            passed += 1
            print(f"PASS  {name}")
        else:
            failed += 1
            print(f"FAIL  {name} {detail}")

    # портфель
    portfolio = load_portfolio()
    check("портфель читается (3 акции + 3 валюты)",
          len(portfolio["stocks"]) == 3 and len(portfolio["currencies"]) == 3)

    # парсер XML ЦБ: windows-1251, запятая, nominal 10 (деление), bytes с декларацией
    xml_sample = (
        '<?xml version="1.0" encoding="Windows-1251"?>'
        "<ValCurs Date=\"04.12.2026\" name=\"Foreign Currency Market\">"
        "<Valute ID=\"R01235\"><CharCode>USD</CharCode><Nominal>1</Nominal>"
        "<Name>Доллар США</Name>"
        "<Value>82,8380</Value><ValuePrevious>82,6500</ValuePrevious></Valute>"
        "<Valute ID=\"R01535\"><CharCode>CNY</CharCode><Nominal>10</Nominal>"
        "<Value>124,3650</Value></Valute>"
        "<Valute ID=\"R00000\"><CharCode>XXX</CharCode><Nominal>1</Nominal>"
        "<Value>не-число</Value></Valute>"
        "</ValCurs>"
    )
    rates = parse_cbr_xml(xml_sample.encode("windows-1251"))
    check("цб xml (bytes cp1251): запятая и nominal-деление",
          rates.get("USD") == {"rate": 82.838, "prev_rate": 82.65}
          and rates.get("CNY") == {"rate": 12.4365, "prev_rate": None}, str(rates))
    check("цб xml: битое значение пропущено", "XXX" not in rates)
    check("цб xml (str с декларацией) — тот же результат",
          parse_cbr_xml(xml_sample) == rates)
    check("цб xml: дата выпуска", cbr_publish_date(xml_sample.encode("windows-1251"))
          == "04.12.2026")

    # парсер MOEX
    moex_sample = {"securities": {
        "columns": ["SECID", "SHORTNAME", "LAST", "PREVPRICE"],
        "data": [["SBER", "Сбербанк", None, 280.16]]}}
    parsed = parse_moex_security(moex_sample, "SBER")
    check("moex: LAST=null -> берём PREVPRICE",
          parsed == {"name": "Сбербанк", "last": 280.16, "prev": 280.16}, str(parsed))
    check("moex: пустая таблица -> None",
          parse_moex_security({"securities": {"columns": [], "data": []}}, "X") is None)

    # расчёты на рукотворных данных
    mini_portfolio = {
        "stocks": [{"symbol": "AAA", "name": "А", "qty": 2, "buy_price": 100.0}],
        "currencies": [{"code": "ZZZ", "name": "Z", "qty": 10, "buy_rate": 90.0}],
    }
    analysis = build_market_analysis(
        mini_portfolio,
        {"AAA": {"name": "А", "last": 110.0, "prev": 105.0}},
        {"ZZZ": {"rate": 88.0, "prev_rate": 89.0}},
    )
    stock, currency = analysis["stocks"][0], analysis["currencies"][0]
    check("расчёт акции: value/day/pnl",
          stock["value_rub"] == 220.0 and stock["day_change_rub"] == 10.0
          and stock["pnl_rub"] == 20.0, str(stock))
    check("расчёт валюты: value/day/pnl",
          currency["value_rub"] == 880.0 and currency["day_change_rub"] == -10.0
          and currency["pnl_rub"] == -20.0, str(currency))
    totals = analysis["totals"]
    check("итоги портфеля", totals["value_rub"] == 1100.0
          and totals["day_change_rub"] == 0.0 and totals["pnl_rub"] == 0.0, str(totals))

    analysis_noprev = build_market_analysis(mini_portfolio, {},
                                            {"ZZZ": {"rate": 88.0, "prev_rate": None}})
    check("валюта: prev_rate=None -> дневная дельта 0",
          analysis_noprev["currencies"][0]["day_change_rub"] == 0.0
          and analysis_noprev["totals"]["day_change_rub"] == 0.0,
          str(analysis_noprev["currencies"]))

    missing_analysis = build_market_analysis(mini_portfolio, {}, {})
    check("нет данных -> missing_symbols, нулевые итоги",
          missing_analysis["missing_symbols"] == ["AAA", "ZZZ"]
          and missing_analysis["totals"]["value_rub"] == 0.0, str(missing_analysis))

    # offline-ответ агента
    result = analyze(offline=True)
    check("analyze(offline): status OK, фикстуры",
          result["status"] == "OK" and result["sources"] == {"cbr": "fixture",
                                                             "moex": "fixture"}
          and result["market_analysis"]["totals"]["value_rub"] > 0, str(result)[:200])
    check("analyze(offline): trace полный",
          [t["step"] for t in result["trace"]]
          == ["portfolio_loaded", "cbr_fetched", "moex_fetched", "analysis_built"])

    # HTTP-сервер на временном порту
    server = serve(port=0, offline=True)
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        status, card = http_json("GET", f"{base}/agent-card")
        check("GET /agent-card", status == 200 and card.get("name") == "agent_market_analyst")
        status, body = http_json("POST", f"{base}/analyze", payload={})
        check("POST /analyze", status == 200 and body.get("status") == "OK"
              and "market_analysis" in body)
        status, body = http_json("POST", f"{base}/analyze",
                                 payload={"codes": ["USD"]})
        analysis_part = body.get("market_analysis", {}) if isinstance(body, dict) else {}
        check("POST /analyze с фильтром codes", status == 200
              and [c["code"] for c in analysis_part.get("currencies", [])] == ["USD"])
        try:
            http_json("GET", f"{base}/nope")
            unknown_ok = False
        except urllib.error.HTTPError as exc:
            unknown_ok = exc.code == 404
        check("GET /nope -> 404", unknown_ok)
    finally:
        server.shutdown()
        server.server_close()

    print(f"\n{passed}/{passed + failed} проверок пройдено")
    return 0 if failed == 0 else 1


def main(argv: list[str]) -> int:
    load_dotenv()
    parser = argparse.ArgumentParser(
        prog="context_agent.py",
        description="Агент-контекст «Рыночный аналитик» (lesson-9): портфель + MOEX + ЦБ РФ.",
    )
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--offline", action="store_true",
                        help="не ходить в MOEX/ЦБ, использовать фикстуры")
    parser.add_argument("--self-test", action="store_true", help="офлайн-проверки")
    args = parser.parse_args(argv)

    if args.self_test:
        return _self_test()

    server = serve(port=args.port, offline=args.offline)
    real_port = server.server_address[1]
    print(f"agent_market_analyst: http://127.0.0.1:{real_port} "
          f"({'offline, фикстуры' if args.offline else 'живые MOEX/ЦБ'})")
    print("эндпоинты: GET /agent-card | POST /analyze | GET /healthz. Ctrl+C - остановка.")
    try:
        threading.Event().wait()
    except KeyboardInterrupt:
        print("\nagent_market_analyst остановлен")
    finally:
        server.shutdown()
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
