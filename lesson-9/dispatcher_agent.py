"""ДЗ lesson-9: агент-диспетчер (agent_dispatcher) — контекст по A2A + streaming по SSE.

Схема — как в демо вебинара 9 (examples/lesson-9), но Python 3.14 и только stdlib:

  Браузер/CLI --demo
      |  GET /api/events (SSE)          ^  события: setup, agent_started,
      |  POST /api/chat {clientId, prompt} -> 202 Accepted
      v                                  |   a2a_handoff_started/completed,
  agent_dispatcher (:8000)               |   context_requested, context_received,
      |  POST agent_market_analyst/analyze  (HTTP, A2A)   |   llm_token*, agent_finished,
      v                                                  |   error
  agent_market_analyst (:8100, context_agent.py)         v
      |  портфель (файл) + MOEX ISS + ЦБ РФ (API)     OpenCode Go /chat/completions
                                                         (stream:true -> SSE-дельты)

Запуск сервера:  python dispatcher_agent.py [--port 8000] [--context-url URL] [--fake]
Демо без браузера: python dispatcher_agent.py --demo "вопрос" [--fake]
Проверки:        python dispatcher_agent.py --self-test   (офлайн, без сети и ключа)
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import context_agent
from common import http_json, iter_sse, load_dotenv, new_id, now_iso, send_sse

# --- 1. Конфигурация ------------------------------------------------------------

DEFAULT_PORT = 8000
DEFAULT_CONTEXT_URL = os.environ.get("CONTEXT_AGENT_URL", "http://127.0.0.1:8100")
LLM_TIMEOUT_S = 90.0
CONTEXT_TIMEOUT_S = 15.0
WEB_DIR = Path(__file__).with_name("web")

DISPATCHER_NAME = "agent_dispatcher"
ANALYST_NAME = "agent_market_analyst"
ROUTES = ("market_analyst", "dispatcher_direct")

SSE_HEARTBEAT_S = 15.0

# --- 2. Маршрутизация (fallback без LLM) -----------------------------------------

FINANCIAL_KEYWORDS = ("портфел", "акци", "облигац", "валют", "курс", "рубл", "дивиденд",
                      "инвест", "moex", "cbr", "sber", "gazp", "lkoh", "юан", "доллар",
                      "евро")


def keyword_route(prompt: str) -> tuple[str, str]:
    """Маршрут по ключевым словам — fallback LLM-диспетчера и решения FakeLlm."""
    lower = prompt.lower()
    hit = next((k for k in FINANCIAL_KEYWORDS if k in lower), None)
    if hit:
        return "market_analyst", f"маркер '{hit}' — нужны рыночные данные"
    return "dispatcher_direct", "вопрос без финансовых маркеров — отвечаю сам"


def extract_delta(data: str) -> str | None:
    """Из SSE-пакета chat.completion.chunk -> текстовая дельта (или None).

    Терпит пустые choices (например, usage-события) и битый JSON: поток модели
    не должен ронять агента — проблемный пакет просто пропускается.
    """
    try:
        obj = json.loads(data)
    except json.JSONDecodeError:
        return None
    choices = obj.get("choices") or []
    if not choices:
        return None
    delta = choices[0].get("delta") or {}
    piece = delta.get("content")
    return piece if isinstance(piece, str) and piece else None


# --- 3. LLM-клиенты ---------------------------------------------------------------

class LlmClient:
    """Реальная модель: OpenAI-совместимый /chat/completions (OpenCode Go).

    decide_route — обычный запрос; stream_reply — stream:true, SSE-дельты.
    Любая ошибка API превращается в RuntimeError("LLM_ERROR: ...") — цикл
    диспетчера перехватывает её и шлёт событие error, сервер живёт дальше.
    """

    def __init__(self) -> None:
        load_dotenv()
        self.api_key = os.environ.get("LLM_API_KEY", "").strip()
        if not self.api_key:
            raise RuntimeError("LLM_API_KEY не задан (.env или окружение)")
        self.base_url = os.environ.get(
            "LLM_BASE_URL", "https://api.openai.com/v1").rstrip("/")
        self.model = os.environ.get("LLM_MODEL", "gpt-4o-mini")
        self.session_id = f"a2a-lesson9-{new_id()}"

    def _post(self, payload: dict, stream: bool = False):
        payload = dict(payload, model=self.model)
        request = urllib.request.Request(
            f"{self.base_url}/chat/completions",
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {self.api_key}",
                "User-Agent": "course-a2a-demo/1.0",
                "x-opencode-session": self.session_id,
                **({"Accept": "text/event-stream"} if stream else {}),
            },
        )
        try:
            return urllib.request.urlopen(request, timeout=LLM_TIMEOUT_S)
        except urllib.error.HTTPError as exc:
            snippet = exc.read()[:200].decode("utf-8", "replace")
            raise RuntimeError(f"LLM_ERROR: HTTP {exc.code} {snippet}") from exc
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise RuntimeError(f"LLM_ERROR: сеть недоступна ({exc})") from exc

    def complete(self, messages: list[dict]) -> str:
        with self._post({"messages": messages, "temperature": 0}) as response:
            body = response.read().decode("utf-8", "replace")
        try:
            obj = json.loads(body)
            return (obj["choices"][0]["message"].get("content") or "")
        except (json.JSONDecodeError, KeyError, IndexError) as exc:
            raise RuntimeError(f"LLM_ERROR: неожиданный ответ {body[:200]}") from exc

    def decide_route(self, prompt: str) -> tuple[str, str]:
        system = (
            "Ты — Agent A (Dispatcher) в A2A-сценарии. Реши маршрут запроса: "
            "market_analyst (нужны рыночные данные: портфель, акции, курсы валют) "
            "или dispatcher_direct (обычные вопросы, данные не нужны). "
            'Ответь СТРОГО JSON без пояснений: {"route": "...", "reason": "..."}'
        )
        try:
            text = self.complete([{"role": "system", "content": system},
                                  {"role": "user", "content": prompt}])
            cleaned = re_strip_fences(text)
            obj = json.loads(cleaned)
            if obj.get("route") in ROUTES:
                return obj["route"], str(obj.get("reason", ""))[:200]
        except (RuntimeError, json.JSONDecodeError):
            pass
        route, reason = keyword_route(prompt)
        return route, f"fallback (модель не распознала JSON): {reason}"

    def stream_reply(self, messages: list[dict], on_token) -> str:
        parts: list[str] = []
        with self._post({"messages": messages, "temperature": 0,
                         "stream": True}, stream=True) as response:
            for event, data in iter_sse(response):
                if event == "done":
                    break
                piece = extract_delta(data)
                if piece:
                    parts.append(piece)
                    on_token(piece)
        if not parts:
            raise RuntimeError("LLM_ERROR: пустой SSE-поток (нет content-дельт)")
        return "".join(parts)


class FakeLlm:
    """Offline-двойник: маршрут по ключевым словам, «токены» — нарезка заготовки.

    Нужен, чтобы сценарий ДЗ был воспроизводим без ключа и без сети (критерий
    «сценарий воспроизводим»), а self-test был детерминированным.
    """

    def __init__(self, delay_s: float = 0.02) -> None:
        self.delay_s = delay_s

    def decide_route(self, prompt: str) -> tuple[str, str]:
        return keyword_route(prompt)

    def stream_reply(self, messages: list[dict], on_token) -> str:
        has_context = any("Контекст от " in m.get("content", "")
                          for m in messages if m.get("role") == "system")
        if has_context:
            answer = ("Контекст получен от агента-аналитика: стоимость портфеля и дневные "
                      "изменения пересчитаны в рублях по данным MOEX и ЦБ РФ. По этим числам "
                      "видно, что валютная часть держит стоимость, а акционная даёт основной "
                      "дневной вклад; решение о докупке юаней принимайте по горизонту и цели. "
                      "(offline-заготовка FakeLlm)")
        else:
            answer = ("SSE — Server-Sent Events: сервер держит HTTP-соединение открытым и "
                      "присылает события вида event:/data:, браузер читает их EventSource. "
                      "В этом демо так летят токены ответа и события A2A-handoff. "
                      "(offline-заготовка FakeLlm)")
        full: list[str] = []
        for chunk in answer.split(" "):
            token = chunk + " "
            full.append(token)
            if self.delay_s:
                time.sleep(self.delay_s)
            on_token(token)
        return "".join(full).rstrip()


def re_strip_fences(text: str) -> str:
    """Снять ```json ... ``` обёртку, если модель её выдала."""
    text = text.strip()
    if text.startswith("```"):
        return re.sub(r"^```[a-zA-Z]*\s*|\s*```$", "", text).strip()
    return text


def make_llm(force_fake: bool = False):
    load_dotenv()
    if force_fake or not os.environ.get("LLM_API_KEY", "").strip():
        return FakeLlm()
    return LlmClient()


# --- 4. A2A-конверт и SSE-хаб ------------------------------------------------------

def build_envelope(trace_id: str, from_agent: str, to_agent: str, type_: str,
                   prompt: str, route: str, reason: str) -> dict:
    """Конверт передачи хода между агентами (поля — как в A2A-демо урока)."""
    return {
        "messageId": new_id(),
        "traceId": trace_id,
        "fromAgent": from_agent,
        "toAgent": to_agent,
        "type": type_,  # handoff_request | handoff_result
        "payload": {"prompt": prompt, "route": route, "reason": reason},
        "timestamp": now_iso(),
    }


class ClientHub:
    """Активные SSE-клиенты; запись молча отсеивает отвалившихся."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._clients: dict[str, object] = {}

    def add(self, client_id: str, wfile) -> None:
        with self._lock:
            self._clients[client_id] = wfile

    def remove(self, client_id: str) -> None:
        with self._lock:
            self._clients.pop(client_id, None)

    def exists(self, client_id: str) -> bool:
        with self._lock:
            return client_id in self._clients

    def send(self, client_id: str, event: str, data: dict) -> bool:
        with self._lock:
            wfile = self._clients.get(client_id)
        if wfile is None:
            return False
        if send_sse(wfile, event, data):
            return True
        self.remove(client_id)  # битая трубка — клиент ушёл, пайплайн не падает
        return False

    def count(self) -> int:
        with self._lock:
            return len(self._clients)


# --- 5. Пайплайн: контекст через A2A + ответ через streaming ------------------------

def compact_context(market_analysis: dict) -> str:
    """Краткое текстовое представление контекста для system-сообщения LLM."""
    lines = [f"Портфель в рублях: {market_analysis['totals']['value_rub']}; "
             f"дневное изменение {market_analysis['totals']['day_change_rub']} "
             f"({market_analysis['totals']['day_change_pct']}%); "
             f"нереализованный PnL {market_analysis['totals']['pnl_rub']}."]
    for x in market_analysis["stocks"]:
        lines.append(f"акция {x['symbol']} ({x['name']}): {x['qty']} шт x {x['last']} = "
                     f"{x['value_rub']} ₽, за день {x['day_change_rub']}, PnL {x['pnl_rub']}")
    for x in market_analysis["currencies"]:
        lines.append(f"валюта {x['code']}: {x['qty']} ед x {x['rate']} = {x['value_rub']} ₽, "
                     f"за день {x['day_change_rub']}")
    if market_analysis["missing_symbols"]:
        lines.append("нет данных по: " + ", ".join(market_analysis["missing_symbols"]))
    return "\n".join(lines)


def run_pipeline(hub: ClientHub, llm, context_url: str, prompt: str,
                 client_id: str) -> list[str]:
    """Один прогон: маршрут -> A2A-handoff -> контекст -> стрим токенов.

    Возвращает имена посланных событий (для логов и self-test). Ошибки LLM/сети
    не поднимаются наружу: они уходят в SSE как событие error.
    """
    events: list[str] = []
    trace_id = new_id()

    def emit(event: str, data: dict) -> None:
        events.append(event)
        hub.send(client_id, event, data)

    try:
        emit("agent_started", {"traceId": trace_id, "agent": DISPATCHER_NAME,
                               "message": "запрос принят, решаю маршрут"})
        route, reason = llm.decide_route(prompt)
        to_agent = ANALYST_NAME if route == "market_analyst" else DISPATCHER_NAME
        emit("a2a_handoff_started", build_envelope(
            trace_id, DISPATCHER_NAME, to_agent, "handoff_request", prompt, route, reason))
        emit("a2a_handoff_completed", build_envelope(
            trace_id, DISPATCHER_NAME, to_agent, "handoff_result", prompt, route, reason))

        system_parts = [
            "Ты — аналитик учебного A2A-демо (курс OTUS). Отвечай по-русски, кратко, "
            "опирайся на переданный контекст, если он есть; источника котировок не выдумывай."
        ]
        if route == "market_analyst":
            emit("context_requested", {"traceId": trace_id, "from": DISPATCHER_NAME,
                                       "to": ANALYST_NAME,
                                       "url": f"{context_url}/analyze"})
            context_block = None
            try:
                status, body = http_json("POST", f"{context_url}/analyze",
                                         payload={}, timeout=CONTEXT_TIMEOUT_S)
                if (status == 200 and isinstance(body, dict)
                        and body.get("status") == "OK"):
                    context_block = body
                    analysis = body.get("market_analysis") or {}
                    emit("context_received", {
                        "traceId": trace_id, "from": ANALYST_NAME, "status": "OK",
                        "sources": body.get("sources"),
                        "totals": analysis.get("totals"),
                        "missing_symbols": analysis.get("missing_symbols"),
                    })
                else:
                    detail = body.get("error") if isinstance(body, dict) else str(body)[:120]
                    emit("context_received", {"traceId": trace_id, "status": "ERROR",
                                              "detail": f"агент вернул HTTP {status}: {detail}"})
            except (urllib.error.URLError, TimeoutError, OSError, ValueError) as exc:
                emit("context_received", {"traceId": trace_id, "status": "ERROR",
                                          "detail": f"контекст-агент недоступен: {exc}"})
            if context_block:
                system_parts.append(
                    "Контекст от " + ANALYST_NAME
                    + " (рыночные данные в рублях):\n"
                    + compact_context(context_block["market_analysis"]))
        else:
            emit("context_skipped", {"traceId": trace_id,
                                     "reason": "маршрут dispatcher_direct"})

        messages = [{"role": "system", "content": "\n\n".join(system_parts)},
                    {"role": "user", "content": prompt}]
        summary = llm.stream_reply(messages, lambda tok: emit("llm_token", {"token": tok}))
        emit("agent_finished", {"traceId": trace_id, "route": route, "summary": summary})
    except Exception as exc:  # RuntimeError("LLM_ERROR: ...") и всё остальное
        emit("error", {"traceId": trace_id, "message": str(exc)})
    return events


# --- 6. HTTP-сервер диспетчера -------------------------------------------------------

def make_handler(hub: ClientHub, llm_factory, context_url: str):
    class DispatcherHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        server_version = "DispatcherAgent/1.0"

        def _respond(self, status: int, body: bytes, content_type: str) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            try:
                self.wfile.write(body)
            except OSError:
                pass

        def _json(self, status: int, obj: dict) -> None:
            self._respond(status, json.dumps(obj, ensure_ascii=False).encode("utf-8"),
                          "application/json; charset=utf-8")

        def do_GET(self) -> None:  # noqa: N802
            if self.path in ("/", "/index.html"):
                page = WEB_DIR / "index.html"
                if page.exists():
                    self._respond(200, page.read_bytes(), "text/html; charset=utf-8")
                else:
                    self._json(404, {"error": "web/index.html не найден"})
            elif self.path == "/api/events":
                self._sse_channel()
            elif self.path == "/api/health":
                self._json(200, {"status": "OK", "agent": DISPATCHER_NAME,
                                 "clients": hub.count(),
                                 "llm": type(llm_factory()).__name__,
                                 "context_url": context_url})
            else:
                self._json(404, {"error": f"нет такого пути: {self.path}"})

        def _sse_channel(self) -> None:
            """GET /api/events: держим соединение, шлём heartbeat; setup даёт clientId."""
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("X-Accel-Buffering", "no")
            self.send_header("Connection", "close")
            self.close_connection = True
            self.end_headers()
            client_id = new_id()
            hub.add(client_id, self.wfile)
            print(f"[dispatcher] SSE-клиент подключился: {client_id} "
                  f"(активных {hub.count()})")
            try:
                if not send_sse(self.wfile, "setup", {"clientId": client_id}):
                    return
                while True:
                    time.sleep(SSE_HEARTBEAT_S)
                    try:
                        self.wfile.write(b": ping\n\n")
                        self.wfile.flush()
                    except OSError:
                        break
            finally:
                hub.remove(client_id)
                print(f"[dispatcher] SSE-клиент отключён: {client_id} "
                      f"(активных {hub.count()})")

        def do_POST(self) -> None:  # noqa: N802
            if self.path != "/api/chat":
                self._json(404, {"error": f"нет такого пути: {self.path}"})
                return
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length) if length else b""
            try:
                req = json.loads(raw.decode("utf-8")) if raw else {}
            except (json.JSONDecodeError, UnicodeDecodeError):
                self._json(400, {"error": "тело запроса не JSON"})
                return
            if not isinstance(req, dict):
                self._json(400, {"error": "ожидался JSON-объект"})
                return
            prompt = (req.get("prompt") or "").strip()
            client_id = req.get("clientId") or ""
            if not prompt:
                self._json(400, {"error": "не задан prompt"})
                return
            if not client_id or not hub.exists(client_id):
                # мёртвая трубка всплывёт при первой реальной отправке; здесь — только
                # проверка, что SSE-сессия с таким clientId вообще открыта.
                self._json(400, {"error": "нет активной SSE-сессии: сначала GET /api/events"})
                return
            self._json(202, {"status": "processing", "clientId": client_id})
            llm = llm_factory()
            threading.Thread(target=run_pipeline,
                             args=(hub, llm, context_url, prompt, client_id),
                             daemon=True).start()

        def log_message(self, fmt: str, *args) -> None:
            print(f"[dispatcher] {self.address_string()} {fmt % args}")

    return DispatcherHandler


def serve(port: int = DEFAULT_PORT, context_url: str = DEFAULT_CONTEXT_URL,
          llm_factory=None) -> ThreadingHTTPServer:
    llm_factory = llm_factory or (lambda: make_llm())
    hub = ClientHub()
    server = ThreadingHTTPServer(("127.0.0.1", port),
                                 make_handler(hub, llm_factory, context_url))
    server.daemon_threads = True
    server.hub = hub  # type: ignore[attr-defined]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


# --- 7. --demo: сценарий без браузера -------------------------------------------------

def _compact(data: dict, limit: int = 160) -> str:
    text = json.dumps(data, ensure_ascii=False)
    return text if len(text) <= limit else text[:limit] + "..."


def run_demo(prompt: str, force_fake: bool, offline_context: bool = False,
             timeout_s: float = 180.0) -> int:
    """Поднимает обоих агентов локально и прогоняет запрос через их HTTP/SSE-API."""
    try:  # консоль cp1251: непонятные символы не должны ронять демо
        sys.stdout.reconfigure(errors="replace")
    except Exception:
        pass

    ctx_server = context_agent.serve(port=0, offline=offline_context)
    ctx_url = f"http://127.0.0.1:{ctx_server.server_address[1]}"
    llm = make_llm(force_fake=force_fake)
    disp_server = serve(port=0, context_url=ctx_url,
                        llm_factory=lambda: llm)
    base = f"http://127.0.0.1:{disp_server.server_address[1]}"
    print(f"demo: диспетчер {base}, контекст-агент {ctx_url} "
          f"({'offline' if offline_context else 'живые MOEX/ЦБ'}, "
          f"LLM {type(llm).__name__})")
    print(f"вопрос: {prompt}\n")

    exit_code = 1
    try:
        request = urllib.request.Request(f"{base}/api/events")
        with urllib.request.urlopen(request, timeout=timeout_s) as sse:
            client_id = None

            for event, data in iter_sse(sse):
                if event == "setup":
                    client_id = json.loads(data)["clientId"]
                    print(f">> setup (clientId={client_id[:8]}...)")
                    post = urllib.request.Request(
                        f"{base}/api/chat",
                        data=json.dumps({"clientId": client_id, "prompt": prompt},
                                        ensure_ascii=False).encode("utf-8"),
                        headers={"Content-Type": "application/json"},
                        method="POST")
                    with urllib.request.urlopen(post, timeout=10) as resp:
                        print(f">> POST /api/chat -> HTTP {resp.status} "
                              f"(ответы придут в SSE)\n")
                    continue
                if event == "done":
                    continue
                if event == "llm_token":
                    print(json.loads(data)["token"], end="", flush=True)
                    continue
                print(f"\n>> {event} {_compact(json.loads(data)) if data else ''}")
                if event in ("agent_finished", "error"):
                    exit_code = 0 if event == "agent_finished" else 1
                    break
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        print(f"!! демо не дошло до конца: {exc}")
    finally:
        disp_server.shutdown()
        disp_server.server_close()
        ctx_server.shutdown()
        ctx_server.server_close()
        print()  # токены печатались без перевода строки
        print(f"demo: {'OK' if exit_code == 0 else 'FAIL'}")
    return exit_code


# --- 8. --self-test ---------------------------------------------------------------------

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

    import io

    # --- fallback-маршрутизация
    check("keyword_route: финансовый вопрос",
          keyword_route("Стоит ли докупать юани и что делать со Сбером?")[0]
          == "market_analyst")
    check("keyword_route: общий вопрос",
          keyword_route("Что такое SSE?")[0] == "dispatcher_direct")

    # --- разбор SSE-пакетов модели
    check("extract_delta: обычная дельта",
          extract_delta('{"choices":[{"delta":{"content":"при"}}]}') == "при")
    check("extract_delta: пустые choices/битый JSON -> None",
          extract_delta('{"choices":[]}') is None
          and extract_delta("не json") is None
          and extract_delta('{"choices":[{"delta":{}}]}') is None)
    check("re_strip_fences", re_strip_fences('```json\n{"a": 1}\n```') == '{"a": 1}')

    # --- конверт A2A
    env = build_envelope("t1", DISPATCHER_NAME, ANALYST_NAME, "handoff_request",
                         "вопрос", "market_analyst", "причина")
    check("конверт: полный набор полей",
          set(env) == {"messageId", "traceId", "fromAgent", "toAgent", "type",
                       "payload", "timestamp"}
          and env["traceId"] == "t1" and env["payload"]["route"] == "market_analyst")

    # --- хаб: битая трубка не роняет пайплайн (Review Focus №3)
    hub = ClientHub()

    class DeadPipe(io.RawIOBase):
        def write(self, _):
            raise OSError("broken pipe")

    hub.add("dead", DeadPipe())
    check("hub.send на мёртвой трубке -> False, клиент удалён",
          hub.send("dead", "llm_token", {"token": "x"}) is False and hub.count() == 0)
    check("hub.send неизвестному клиенту -> False",
          hub.send("нет-такого", "llm_token", {"token": "x"}) is False)

    # --- пайплайн на контекст-агенте с фикстурами + FakeLlm (без сети)
    ctx_server = context_agent.serve(port=0, offline=True)
    ctx_url = f"http://127.0.0.1:{ctx_server.server_address[1]}"
    try:
        hub = ClientHub()
        events = run_pipeline(hub, FakeLlm(delay_s=0), ctx_url,
                              "Оцени мой портфель", "клиент-нет")
        check("pipeline: порядок событий (market_analyst)",
              events[:5] == ["agent_started", "a2a_handoff_started",
                             "a2a_handoff_completed", "context_requested",
                             "context_received"]
              and events[-1] == "agent_finished"
              and "llm_token" in events, str(events))

        captured: list[tuple[str, dict]] = []
        hub2 = ClientHub()

        # перехватываем отправку: какие события и с каким payload ушли клиенту
        real_send = hub2.send

        def spy(client_id, event, data):
            captured.append((event, data))
            return real_send(client_id, event, data)

        hub2.send = spy  # type: ignore[method-assign]
        events2 = run_pipeline(hub2, FakeLlm(delay_s=0), ctx_url,
                               "Оцени мой портфель", "клиент-нет")
        cr = [d for e, d in captured if e == "context_received"]
        check("pipeline: context_received несёт totals и sources",
              cr and cr[0]["status"] == "OK" and "totals" in cr[0]
              and cr[0]["sources"]["cbr"] == "fixture", str(cr)[:200])
        handoff = [d for e, d in captured if e == "a2a_handoff_started"]
        check("pipeline: envelope в SSE",
              handoff and handoff[0]["toAgent"] == ANALYST_NAME)
        check("pipeline: токены и финал",
              sum(1 for e, _ in captured if e == "llm_token") > 3
              and events2[-1] == "agent_finished")

        # --- контекст-агент недоступен (Review Focus №2)
        events3 = run_pipeline(ClientHub(), FakeLlm(delay_s=0),
                               "http://127.0.0.1:1", "Оцени мой портфель", "х")
        cr3_idx = events3.index("context_received")
        check("pipeline: мёртвый контекст -> ERROR и живой ответ",
              events3[-1] == "agent_finished" and "llm_token" in events3
              and cr3_idx == 4, str(events3))

        # --- общий вопрос: без обращения к контексту (Review Focus №6)
        events4 = run_pipeline(ClientHub(), FakeLlm(delay_s=0), ctx_url,
                               "Что такое SSE?", "х")
        check("pipeline: direct-маршрут без context_requested",
              "context_requested" not in events4
              and "context_skipped" in events4
              and events4[-1] == "agent_finished")
    finally:
        ctx_server.shutdown()
        ctx_server.server_close()

    # --- HTTP-слой диспетчера: валидации (Review Focus №4)
    server = serve(port=0, context_url="http://127.0.0.1:1",
                   llm_factory=lambda: FakeLlm(delay_s=0))
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        for body, why in [
            ("не json".encode(), "битый JSON"),
            (json.dumps({"prompt": "  "}).encode(), "пустой prompt"),
            (json.dumps({"prompt": "вопрос", "clientId": "нет-такого"}).encode(),
             "нет SSE-сессии"),
        ]:
            req = urllib.request.Request(f"{base}/api/chat", data=body,
                                         headers={"Content-Type": "application/json"})
            try:
                with urllib.request.urlopen(req, timeout=10) as resp:
                    code = resp.status
            except urllib.error.HTTPError as exc:
                code = exc.code
            check(f"POST /api/chat 400 ({why})", code == 400, str(code))
        status, health = http_json("GET", f"{base}/api/health")
        check("GET /api/health",
              status == 200 and isinstance(health, dict)
              and health.get("status") == "OK", str(health)[:120])
        status, page = http_json("GET", f"{base}/")
        page_text = page.decode("utf-8", "replace") if isinstance(page, bytes) else str(page)
        check("GET / -> UI с EventSource",
              status == 200 and "<!DOCTYPE html>" in page_text
              and "EventSource" in page_text, page_text[:80])

        # SSE-канал реально отдаёт setup с живым портом
        with urllib.request.urlopen(f"{base}/api/events", timeout=10) as sse_resp:
            for event, data in iter_sse(sse_resp):
                if event == "setup":
                    check("GET /api/events -> setup с clientId",
                          bool(json.loads(data).get("clientId")))
                    break
            else:
                check("GET /api/events -> setup с clientId", False)
    finally:
        server.shutdown()
        server.server_close()

    print(f"\n{passed}/{passed + failed} проверок пройдено")
    return 0 if failed == 0 else 1


# --- 9. main -------------------------------------------------------------------------

def main(argv: list[str]) -> int:
    load_dotenv()
    parser = argparse.ArgumentParser(
        prog="dispatcher_agent.py",
        description="Диспетчер A2A-демо lesson-9: контекст от agent_market_analyst, "
                    "стриминг ответа по SSE.",
    )
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--context-url", default=DEFAULT_CONTEXT_URL,
                        help="URL агента контекста (по умолчанию %(default)s)")
    parser.add_argument("--fake", action="store_true",
                        help="принудительно offline-заглушка LLM, даже с ключом")
    parser.add_argument("--demo", metavar="ВОПРОС", nargs="?", default=None,
                        const="Оцени мой портфель: что изменилось сегодня?",
                        help="прогнать сценарий без браузера (оба агента в процессе)")
    parser.add_argument("--offline-context", action="store_true",
                        help="в --demo контекст-агент работает на фикстурах (без MOEX/ЦБ)")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args(argv)

    if args.self_test:
        return _self_test()
    if args.demo is not None:
        return run_demo(args.demo, force_fake=args.fake,
                        offline_context=args.offline_context)

    llm = make_llm(force_fake=args.fake)
    server = serve(port=args.port, context_url=args.context_url,
                   llm_factory=lambda: llm)
    real_port = server.server_address[1]
    print(f"agent_dispatcher: http://127.0.0.1:{real_port} "
          f"(LLM: {type(llm).__name__}; контекст: {args.context_url})")
    print("откройте в браузере http://127.0.0.1:%d - UI с timeline и стримом. "
          "Ctrl+C - остановка." % real_port)
    try:
        threading.Event().wait()
    except KeyboardInterrupt:
        print("\nagent_dispatcher остановлен")
    finally:
        server.shutdown()
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
