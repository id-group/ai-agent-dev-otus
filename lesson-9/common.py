"""Общие помощники ДЗ lesson-9 (контекст + streaming, A2A + SSE).

Используется обоими агентами: dispatcher_agent.py и context_agent.py.
Только стандартная библиотека Python 3.14.

- load_dotenv / parse_dotenv  — настройки из .env рядом с этим файлом (паттерн lesson-6);
- iter_sse                    — разбор SSE-потока (ответ OpenAI-совместимого LLM, stream:true);
- send_sse                    — формирование SSE-события для нашего канала (браузеру);
- http_json                   — короткий JSON/HTTP-клиент с таймаутом;
- now_iso / new_id            — отметки времени и идентификаторы для A2A-конверта.
"""

from __future__ import annotations

import json
import os
import re
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, Iterator

USER_AGENT = "course-a2a-demo/1.0"

DOTENV_FILE = Path(__file__).with_name(".env")

# Ссылка на другую переменную в значении: $VAR или ${VAR}
_ENV_REF = re.compile(r"\$(?:\{([A-Za-z_]\w*)\}|([A-Za-z_]\w*))")


def _expand_env(value: str, earlier: dict[str, str]) -> str:
    """$VAR / ${VAR} -> переменные, объявленные выше в этом .env, затем окружение.

    Необъявленная переменная разворачивается в пустую строку (как python-dotenv):
    пустой LLM_API_KEY заметен сразу — агенты уйдут в offline-режим вместо 401.
    """

    def repl(match: re.Match) -> str:
        name = match.group(1) or match.group(2)
        return earlier.get(name, os.environ.get(name, ""))

    return _ENV_REF.sub(repl, value)


def parse_dotenv(text: str) -> dict[str, str]:
    """Мини-парсер .env: KEY=VALUE, #комментарии, 'кавычки', export, $VAR."""
    values: dict[str, str] = {}
    for line in text.splitlines():
        line = line.strip().lstrip("\ufeff").strip()  # BOM в середине строки тоже не нужен
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export "):].lstrip()
        key, sep, value = line.partition("=")
        if not sep:
            continue
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        if key.strip():
            values[key.strip()] = _expand_env(value, values)
    return values


def load_dotenv(path: Path | None = None) -> None:
    """Переменные из .env попадают в окружение, если там ещё не заданы
    (оболочка важнее файла). Нет файла — тихо возвращаемся."""
    path = path or DOTENV_FILE
    try:
        # utf-8-sig: PowerShell 5.1 пишет .env с BOM — без этого первая строка
        # ("KEY=...") превращается в невалидное имя и молча теряется.
        text = path.read_text(encoding="utf-8-sig")
    except FileNotFoundError:
        return
    for key, value in parse_dotenv(text).items():
        os.environ.setdefault(key, value)


def iter_sse(lines: Iterable[bytes]) -> Iterator[tuple[str, str]]:
    """Разбор SSE-потока по байтовым строкам (как их отдаёт итерация urllib-ответа).

    Отдаёт пары (event, data):
    - "event: X" задаёт имя для последующих "data:" блоков до пустой строки;
    - несколько "data:" в одном событии склеиваются переводом строки;
    - строки ": ping" (комментарии/heartbeat) игнорируются;
    - "data: [DONE]" -> пара ("done", "[DONE]");
    - имя по умолчанию — "message".
    Битые UTF-8 заменяются, исключений не бросаем.
    """
    event = "message"
    data_parts: list[str] = []

    def flush() -> tuple[str, str] | None:
        nonlocal event, data_parts
        if not data_parts:
            event = "message"
            return None
        data = "\n".join(data_parts)
        name = "done" if data == "[DONE]" else event
        event, data_parts = "message", []
        return (name, data)

    for raw in lines:
        line = raw.decode("utf-8", "replace").rstrip("\r\n")
        if line == "":
            pair = flush()
            if pair:
                yield pair
            continue
        if line.startswith(":"):
            continue  # heartbeat / комментарий
        if line.startswith("event:"):
            event = line[len("event:"):].strip() or "message"
        elif line.startswith("data:"):
            data_parts.append(line[len("data:"):].lstrip())
    tail = flush()
    if tail:
        yield tail


def send_sse(wfile, event: str, data: dict) -> bool:
    """Записать одно SSE-событие в открытый wfile серверного ответа.

    Возвращает False, если клиент отключился (битая трубка) — молча, без исключения:
    пайплайн должен продолжать работу с остальными клиентами.
    """
    block = f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"
    try:
        wfile.write(block.encode("utf-8"))
        wfile.flush()
        return True
    except OSError:
        return False


def http_json(
    method: str,
    url: str,
    payload: dict | None = None,
    headers: dict | None = None,
    timeout: float = 10.0,
) -> tuple[int, dict | bytes]:
    """Короткий HTTP-запрос с JSON-телом.

    Возвращает (status, тело): если Content-Type json — разобранный dict,
    иначе сырые bytes (вызывающий сам решает кодировку, напр. windows-1251 у ЦБ).
    Сетевые ошибки и HTTP >= 400 бросают urllib.error — перехватывает вызывающий.
    """
    body = None
    hdrs = {"User-Agent": USER_AGENT, "Accept": "*/*"}
    if payload is not None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        hdrs["Content-Type"] = "application/json"
    hdrs.update(headers or {})
    request = urllib.request.Request(url, data=body, headers=hdrs, method=method)
    with urllib.request.urlopen(request, timeout=timeout) as response:
        raw = response.read()
        if "json" in response.headers.get("Content-Type", "").lower():
            try:
                return response.status, json.loads(raw.decode("utf-8-sig"))
            except json.JSONDecodeError:
                return response.status, raw
        return response.status, raw


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def new_id() -> str:
    return str(uuid.uuid4())


if __name__ == "__main__":
    print("common.py - библиотека lesson-9 (dotenv/SSE/http), сервера: "
          "dispatcher_agent.py и context_agent.py")
