"""ДЗ «Инструменты агента» (lesson-6): внешний инструмент + JSON-схема + вызов через LLM.

Инструмент: get_cbr_rate(charge_code, date) — официальный курс валют ЦБ РФ.
Источник: https://www.cbr.ru/scripts/XML_daily.asp (XML в windows-1251, ключ не нужен).

SOP использования инструмента — в SOP.md, JSON-схема функции — в function_schema.json (рядом с этим файлом).
"""

from __future__ import annotations

import json
import os
import re
import sys
import urllib.error
import urllib.request
import uuid
from datetime import datetime
from pathlib import Path
from xml.etree import ElementTree

# --- 1. Конфигурация ---------------------------------------------------------

CBR_URL = "https://www.cbr.ru/scripts/XML_daily.asp"
TIMEOUT_S = 10.0
MAX_TOOL_CALLS = 3          # бюджет повторов с исправлением аргументов
MAX_STEPS = 5               # бюджет шагов цикла агента
USER_AGENT = "course-agent-tools/1.0"

DOTENV_FILE = Path(__file__).with_name(".env")

# Ссылка на другую переменную в значении: $VAR или ${VAR}
_ENV_REF = re.compile(r"\$(?:\{([A-Za-z_]\w*)\}|([A-Za-z_]\w*))")


def _expand_env(value: str, earlier: dict[str, str]) -> str:
    """$VAR / ${VAR} → сначала переменные, объявленные выше в этом же .env, затем окружение.

    Необъявленная переменная разворачивается в пустую строку (как в python-dotenv):
    пустой LLM_API_KEY заметен сразу — скрипт уйдёт в offline-режим вместо 401.
    """

    def repl(match: re.Match) -> str:
        name = match.group(1) or match.group(2)
        return earlier.get(name, os.environ.get(name, ""))

    return _ENV_REF.sub(repl, value)


def parse_dotenv(text: str) -> dict[str, str]:
    """Мини-парсер .env без зависимостей: KEY=VALUE, #комментарии, 'кавычки', export, $VAR."""
    values: dict[str, str] = {}
    for line in text.splitlines():
        line = line.strip()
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


def load_dotenv(path: Path = DOTENV_FILE) -> None:
    """Переменные из .env попадают в окружение, если там ещё не заданы (оболочка важнее файла)."""
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return
    for key, value in parse_dotenv(text).items():
        os.environ.setdefault(key, value)

# --- 2. Определение функции и её JSON-схема ---------------------------------
#
# Единственный источник истины — function_schema.json: имя, описание и схема аргументов.
# Оттуда же схему берёт LLM (поле tools[].function в запросе к /chat/completions).

SCHEMA_FILE = Path(__file__).with_name("function_schema.json")

try:
    TOOL_SPEC = json.loads(SCHEMA_FILE.read_text(encoding="utf-8"))
except FileNotFoundError as exc:
    raise RuntimeError(f"Не найден файл схемы: {SCHEMA_FILE}") from exc
except json.JSONDecodeError as exc:
    raise RuntimeError(f"Файл схемы {SCHEMA_FILE.name} не читается как JSON: {exc}") from exc

FUNCTION_NAME = TOOL_SPEC["name"]
FUNCTION_DESCRIPTION = TOOL_SPEC["description"]
FUNCTION_SCHEMA = TOOL_SPEC["parameters"]


def check_function_schema() -> list[str]:
    """Возвращает замечания к function_schema.json; пустой список — схема валидна."""
    problems: list[str] = []

    name = TOOL_SPEC.get("name", "")
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", name):
        problems.append(f"имя функции {name!r}: допустимы буквы, цифры, _ и -, длина до 64")
    if not TOOL_SPEC.get("description", "").strip():
        problems.append("описание функции пустое — модели нечем выбирать инструмент")

    jsonschema = None
    try:                                # если библиотека установлена — проверяем метасхемой
        import jsonschema as _jsonschema

        jsonschema = _jsonschema
    except ImportError:
        pass
    if jsonschema is not None:
        try:
            jsonschema.Draft202012Validator.check_schema(FUNCTION_SCHEMA)
        except Exception as exc:        # noqa: BLE001 - показываем текст замечания
            problems.append(f"metaschema: {exc}")

    if FUNCTION_SCHEMA.get("type") != "object":
        problems.append("корневой type должен быть object")
    props = FUNCTION_SCHEMA.get("properties")
    if not isinstance(props, dict) or not props:
        problems.append("properties должен быть непустым объектом")
        props = {}
    for name, spec in props.items():
        if not isinstance(spec, dict) or "type" not in spec:
            problems.append(f"{name}: нет type")
            continue
        if "enum" in spec and not isinstance(spec["enum"], list):
            problems.append(f"{name}: enum должен быть списком")
        if "pattern" in spec:
            try:
                re.compile(spec["pattern"])
            except re.error as exc:
                problems.append(f"{name}: невалидный regex — {exc}")
    for name in FUNCTION_SCHEMA.get("required", []):
        if name not in props:
            problems.append(f"required ссылается на необязательное поле {name}")
    return problems


# --- 3. Реализация внешнего вызова ------------------------------------------


def tool_error(code: str, message: str, hint: str = "") -> dict:
    result = {"status": "ERROR", "error": code, "message": message}
    if hint:
        result["hint"] = hint
    return result


def _fetch(url: str, timeout: float) -> str:
    """HTTP GET + декодирование windows-1251. В тестах подменяется заглушкой."""
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return response.read().decode("windows-1251", errors="replace")


def _as_number(text: str) -> float | None:
    try:
        return float(text.strip().replace(",", "."))
    except (AttributeError, ValueError):
        return None


def get_cbr_rate(charge_code: str, date: str) -> dict:
    """Одна внешняя функция: курс ЦБ РФ на дату. Никогда не бросает исключение."""
    try:
        requested = datetime.strptime(date, "%Y-%m-%d").date()
    except ValueError:
        return tool_error(
            "INVALID_DATE",
            f"Дата {date!r} не читается",
            "Передай существующую дату в формате YYYY-MM-DD",
        )
    today = datetime.now().date()
    if requested > today:
        return tool_error(
            "NO_DATA",
            f"На {date} публикация ещё не вышла",
            f"Возьми дату не позже {today.isoformat()}",
        )

    url = f"{CBR_URL}?date_req={requested.strftime('%d/%m/%Y')}"
    try:
        xml_text = _fetch(url, TIMEOUT_S)
    except urllib.error.HTTPError as exc:
        return tool_error("HTTP_ERROR", f"ЦБ РФ ответил {exc.code} {exc.reason}",
                          "Повтори 1 раз; если не помогло — источник недоступен")
    except urllib.error.URLError as exc:
        return tool_error("NETWORK_ERROR", f"Нет доступа к www.cbr.ru: {exc.reason}",
                          "Проверь сеть; курс из другого источника не подставлять")
    except TimeoutError:
        return tool_error("TIMEOUT", f"ЦБ РФ не ответил за {TIMEOUT_S:g} с", "Повтори 1 раз")

    try:
        root = ElementTree.fromstring(xml_text)
    except ElementTree.ParseError as exc:
        return tool_error("PARSE_ERROR", f"Ответ не похож на XML: {exc}",
                          "Возможно, формат источника изменился — сообщить владельцу")

    if root.tag != "ValCurs":
        return tool_error("PARSE_ERROR", f"Ответ не похож на выпуск ЦБ РФ: корневой элемент <{root.tag}>",
                          "Возможно, вместо XML пришла страница ошибка — сообщить владельцу")

    published = root.get("Date")
    if not published:
        return tool_error("INVALID_DATE", "ЦБ РФ отклонил параметр даты",
                          "Проверь формат и существование даты (например 31.02 не существует)")
    records = root.findall("Valute")
    if not records:
        return tool_error("NO_DATA", f"В выпуске за {published} нет валют",
                          "Предложи ближайшую дату с данными")

    code = charge_code.strip().upper()
    item = next((v for v in records if (v.findtext("CharCode") or "").strip().upper() == code), None)
    if item is None:
        available = sorted((v.findtext("CharCode") or "").strip() for v in records)
        return tool_error("UNSUPPORTED_CURRENCY", f"{code} нет в выпуске за {published}",
                          f"Доступные коды: {', '.join(available[:12])} …")

    nominal_text = (item.findtext("Nominal") or "1").strip()
    nominal = int(nominal_text) if nominal_text.isdigit() else 1
    value = _as_number(item.findtext("Value") or "")
    unit_rate = _as_number(item.findtext("VunitRate") or "")
    if value is None or unit_rate is None:
        return tool_error("PARSE_ERROR", f"Не удалось прочитать числовые поля для {code}",
                          "Сообщить владельцу: изменился формат ответа")
    actual = datetime.strptime(published, "%d.%m.%Y").date().isoformat()

    return {
        "status": "OK",
        "charge_code": code,
        "name": (item.findtext("Name") or "").strip(),
        "nominal": nominal,
        "value_rub_for_nominal": value,
        "rate_rub_per_unit": unit_rate,
        "date_requested": requested.isoformat(),
        "date_actual": actual,
        "source": "www.cbr.ru",
    }


# --- 4. Валидация аргументов и реестр инструментов --------------------------

TOOL_FUNCTIONS = {FUNCTION_NAME: get_cbr_rate}


def validate_args(args: dict) -> str | None:
    """Возвращает текст ошибки или None, если аргументы соответствуют схеме."""
    if not isinstance(args, dict):
        return "arguments должны быть JSON-объектом"
    props = FUNCTION_SCHEMA["properties"]
    for name in FUNCTION_SCHEMA["required"]:
        if name not in args:
            return f"пропущено обязательное поле '{name}' (нужны {list(props)})"
    for name, value in args.items():
        if name not in props:
            return f"лишнее поле '{name}'; разрешены только {list(props)}"
        spec = props[name]
        if spec["type"] == "string" and not isinstance(value, str):
            return f"'{name}' должен быть строкой, получено {type(value).__name__}"
        if "enum" in spec:
            candidate = value.upper() if isinstance(value, str) else value
            if candidate not in spec["enum"]:
                return f"'{name}'={value!r} вне списка: {', '.join(spec['enum'])}"
        if "pattern" in spec and isinstance(value, str) and not re.match(spec["pattern"], value):
            return f"'{name}'={value!r} не соответствует формату {spec['pattern']}"
    return None


def run_tool(name: str, args: dict) -> dict:
    """Единая точка исполнения инструмента: реестр → валидация → executor."""
    if name not in TOOL_FUNCTIONS:
        return tool_error("UNKNOWN_TOOL", f"Инструмент {name!r} не зарегистрирован",
                          f"Доступен только {FUNCTION_NAME}")
    problem = validate_args(args)
    if problem:
        return tool_error("VALIDATION_ERROR", problem, "Исправь аргументы и повтори вызов")
    return TOOL_FUNCTIONS[name](**args)


# --- 5. Вызов функции через LLM ---------------------------------------------

SYSTEM_PROMPT = f"""Ты — агент-аналитик. Тебе доступен один инструмент:
{FUNCTION_NAME}(charge_code, date) — официальный курс валюты ЦБ РФ на дату.

Правила:
- Любое число, связанное с курсом валют, бери только из ответа инструмента; не выдумывай.
- Дату приводи к YYYY-MM-DD. «Сегодня» — {datetime.now():%Y-%m-%d}.
- Если инструмент вернул status=ERROR, исправь аргументы по hint и вызови снова,
  но не больше {MAX_TOOL_CALLS} раз; затем честно сообщи пользователю причину.
- Если date_actual отличается от запрошенной даты, скажи об этом.
- Готовый ответ дай по-русски: курс, валюту, дату, источник и расчёт.
"""


def _assistant_tool_call(call_id: str, args: dict) -> dict:
    return {
        "role": "assistant",
        "content": None,
        "tool_calls": [{
            "id": call_id,
            "type": "function",
            "function": {"name": FUNCTION_NAME, "arguments": json.dumps(args, ensure_ascii=False)},
        }],
    }


def _final(text: str) -> dict:
    return {"role": "assistant", "content": text}


class FakeLlmClient:
    """Offline-режим: выдаёт assistant-сообщения той же формы, что и OpenAI API.

    Правила вместо рассуждений модели: валюту ищет по ISO-коду или русскому названию,
    дату — по шаблону YYYY-MM-DD, иначе берёт сегодняшнюю.
    """

    CURRENCY_NAMES = {
        "доллар": "USD", "евро": "EUR", "юан": "CNY", "фунт": "GBP", "иен": "JPY",
        "франк": "CHF", "лир": "TRY", "злот": "PLN", "сингап": "SGD",
        "дирхам": "AED", "лари": "GEL", "драм": "AMD",
    }

    def next_message(self, messages: list[dict]) -> dict:
        tool_messages = [m for m in messages if m["role"] == "tool"]
        if tool_messages:
            question = next((m["content"] for m in messages if m["role"] == "user"), "")
            return _final(_describe_result(json.loads(tool_messages[-1]["content"]), question))

        question = next((m["content"] for m in messages if m["role"] == "user"), "")
        codes = FUNCTION_SCHEMA["properties"]["charge_code"]["enum"]
        code = next((c for c in codes if re.search(rf"\b{c}\b", question.upper())), None)
        if code is None:
            lowered = question.lower()
            code = next((c for stem, c in self.CURRENCY_NAMES.items() if stem in lowered), "USD")
        found = re.search(r"\b\d{4}-\d{2}-\d{2}\b", question)
        date = found.group(0) if found else datetime.now().strftime("%Y-%m-%d")
        return _assistant_tool_call("call_fake_1", {"charge_code": code, "date": date})


class ScriptedLlmClient:
    """Тестовый клиент: отдаёт заранее заготовленные assistant-сообщения."""

    def __init__(self, messages: list[dict]) -> None:
        self._messages = list(messages)
        self._index = 0

    def next_message(self, messages: list[dict]) -> dict:
        if self._index >= len(self._messages):
            raise RuntimeError("ScriptedLlmClient: сообщения закончились")
        message = self._messages[self._index]
        self._index += 1
        return message


class LlmClient:
    """Реальная модель: OpenAI-совместимый /chat/completions с tools (function calling).

    Переменные LLM_API_KEY / LLM_BASE_URL / LLM_MODEL читаются из окружения,
    а то, чего в окружении нет, дополняется из .env рядом с этим файлом.
    Шлюз OpenCode Go требует стабильный заголовок x-opencode-session — он один
    на экземпляр клиента, то есть на весь прогон агента.
    """

    def __init__(self) -> None:
        load_dotenv()
        self.api_key = os.environ.get("LLM_API_KEY", "").strip()
        if not self.api_key:
            raise RuntimeError(
                "LLM_API_KEY не задан. Без ключа файл сам использует FakeLlmClient "
                "(offline). Для реальной модели положи LLM_API_KEY, LLM_BASE_URL и "
                "LLM_MODEL в .env рядом с этим файлом или экспортируй в оболочку."
            )
        self.base_url = os.environ.get("LLM_BASE_URL", "https://api.openai.com/v1").rstrip("/")
        self.model = os.environ.get("LLM_MODEL", "gpt-4o-mini")
        self.session_id = f"agent-tools-{uuid.uuid4()}"

    def next_message(self, messages: list[dict]) -> dict:
        payload = {
            "model": self.model,
            "messages": messages,
            "tools": [{
                "type": "function",
                "function": {
                    "name": FUNCTION_NAME,
                    "description": FUNCTION_DESCRIPTION,
                    "parameters": FUNCTION_SCHEMA,
                },
            }],
            "tool_choice": "auto",
            "temperature": 0,
        }
        request = urllib.request.Request(
            f"{self.base_url}/chat/completions",
            data=json.dumps(payload).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {self.api_key}",
                "User-Agent": USER_AGENT,
                "x-opencode-session": self.session_id,
            },
        )
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                body = json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")[:300]
            raise RuntimeError(f"LLM API ответил {exc.code}: {detail}") from exc
        except (urllib.error.URLError, TimeoutError) as exc:
            raise RuntimeError(f"LLM API недоступен: {exc}") from exc
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"LLM API вернул не JSON: {exc}") from exc
        try:
            return body["choices"][0]["message"]
        except (KeyError, IndexError) as exc:
            raise RuntimeError(f"В ответе модели нет choices[0].message: {exc}") from exc


def _amount_in(question: str) -> float | None:
    """Число из вопроса, не входящее в дату: «переведи 2500 EUR …» → 2500."""
    match = re.search(r"(?<![\d.,-])(\d[\d ]{0,9})(?![\d.,-])", question or "")
    if not match:
        return None
    digits = match.group(1).strip().replace(" ", "")
    return float(digits) if digits.isdigit() else None


def _describe_result(result: dict, question: str = "") -> str:
    if result.get("status") == "OK":
        extra = "" if result["date_actual"] == result["date_requested"] else (
            f" Публикация датирована {result['date_actual']} (ближайший рабочий день ЦБ).")
        amount = _amount_in(question)
        if amount:
            extra += (f" Пересчёт: {amount:g} {result['charge_code']} = "
                      f"{amount * result['rate_rub_per_unit']:.2f} ₽ "
                      f"({amount:g} × {result['rate_rub_per_unit']:g}).")
        return (f"Курс {result['charge_code']} ({result['name']}): "
                f"{result['rate_rub_per_unit']:g} ₽ за 1 единицу"
                f", {result['value_rub_for_nominal']:g} ₽ за номинал {result['nominal']}."
                f" Источник: {result['source']}.{extra}")
    return f"Инструмент вернул ошибку {result.get('error')}: {result.get('message')}"


def run_agent(question: str, client, max_steps: int = MAX_STEPS) -> dict:
    """Цикл Reason → Act → Observe: модель решает, runtime исполняет."""
    messages: list[dict] = [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": question},
    ]
    trace: list[dict] = []
    tool_calls_used = 0

    for step in range(1, max_steps + 1):
        try:
            message = client.next_message(messages)
        except Exception as exc:                      # noqa: BLE001 - сбой модели не роняем CLI
            return {"status": "ERROR", "error": "LLM_ERROR", "message": str(exc), "trace": trace}
        messages.append(message)

        calls = message.get("tool_calls") or []
        if not calls:
            return {"status": "OK", "steps": step,
                    "answer": message.get("content") or "", "trace": trace}

        # Учебное упрощение: за один шаг исполняем ровно один вызов инструмента.
        call = calls[0]
        tool_calls_used += 1
        if tool_calls_used > MAX_TOOL_CALLS:
            return {
                "status": "ERROR",
                "error": "MAX_TOOL_CALLS",
                "message": f"Лимит вызовов инструмента исчерпан ({MAX_TOOL_CALLS} на вопрос)",
                "hint": "Остановиться и показать пользователю последнюю ошибку из trace",
                "trace": trace,
            }
        name = (call.get("function") or {}).get("name", "")
        raw_args = (call.get("function") or {}).get("arguments") or "{}"
        try:
            args = json.loads(raw_args)
        except json.JSONDecodeError:
            args = None

        if isinstance(args, dict):
            result = run_tool(name, args)
        else:
            result = tool_error("INVALID_MODEL_OUTPUT",
                                f"arguments инструмента {name!r} не являются JSON: {raw_args[:80]!r}",
                                "Верни корректный JSON аргументов")
        trace.append({"step": step, "tool": name, "arguments": args, "result": result})
        messages.append({
            "role": "tool",
            "tool_call_id": call.get("id", "call_0"),
            "content": json.dumps(result, ensure_ascii=False),
        })

    return {"status": "ERROR", "error": "MAX_STEPS",
            "message": f"Цикл агента не завершился за {max_steps} шагов", "trace": trace}


# --- 6. CLI ------------------------------------------------------------------


def _report(run: dict) -> str:
    lines = []
    for item in run["trace"]:
        status = item["result"].get("status")
        args = json.dumps(item["arguments"], ensure_ascii=False) if item["arguments"] else "-"
        lines.append(f"[{item['step']}] Act: {item['tool']}({args}) → Observe: {status}")
    if run["status"] == "OK":
        lines.append(f"Ответ ({run['steps']} шага): {run['answer']}")
    else:
        lines.append(f"Сбой {run['error']}: {run['message']}")
    return "\n".join(lines)


def _self_test() -> int:
    sample_ok = (
        '<?xml version="1.0" encoding="windows-1251"?>'
        '<ValCurs Date="04.12.2026" name="Foreign Currency Market">'
        '<Valute ID="R01235"><NumCode>840</NumCode><CharCode>USD</CharCode><Nominal>1</Nominal>'
        '<Name>Dollar USA</Name><Value>78,4123</Value><VunitRate>78,4123</VunitRate></Valute>'
        '<Valute ID="R01200"><NumCode>978</NumCode><CharCode>EUR</CharCode><Nominal>1</Nominal>'
        '<Name>Euro</Name><Value>91,2500</Value><VunitRate>91,2500</VunitRate></Valute>'
        '<Valute ID="R01375"><NumCode>702</NumCode><CharCode>SGD</CharCode><Nominal>10</Nominal>'
        '<Name>Singapore Dollar</Name><Value>601,2000</Value><VunitRate>60,1200</VunitRate></Valute>'
        "</ValCurs>"
    )
    real_fetch = _fetch
    cases: list[tuple[str, bool]] = []

    def check(name: str, ok: bool) -> None:
        cases.append((name, ok))

    try:
        def stub(body: str):
            return lambda url, timeout: body

        def code_of(tool: str, args: dict) -> str | None:
            return run_tool(tool, args).get("error")

        check("схема функции валидна", check_function_schema() == [])
        parsed = parse_dotenv(
            "# комментарий\nexport LLM_BASE_URL=\"https://opencode.ai/inference/go/openai/v1\"\n"
            "LLM_MODEL='gpt-6-luna'\nСТРОКА_БЕЗ_РАВНО\nLLM_API_KEY=\n"
        )
        check("парсер .env: комментарии, export, кавычки",
              parsed.get("LLM_BASE_URL") == "https://opencode.ai/inference/go/openai/v1"
              and parsed.get("LLM_MODEL") == "gpt-6-luna"
              and "СТРОКА_БЕЗ_РАВНО" not in parsed)
        os.environ["LESSON6_PROBE"] = "oc_sk_from_env"
        try:
            refs = parse_dotenv(
                "A=oc_sk_file\nB=${A}-sfx\nC=$LESSON6_PROBE\nD=нет-такой-$VARS\nE=цена$100\n"
            )
        finally:
            del os.environ["LESSON6_PROBE"]
        check("ссылки $VAR / ${VAR} в .env разворачиваются",
              refs["A"] == "oc_sk_file" and refs["B"] == "oc_sk_file-sfx"
              and refs["C"] == "oc_sk_from_env" and refs["D"] == "нет-такой-"
              and refs["E"] == "цена$100")
        check("нет файла .env — load_dotenv не падает",
              load_dotenv(Path(__file__).with_name(".env-absent-test")) is None)
        check("схема загружена из function_schema.json",
              FUNCTION_NAME == "get_cbr_rate"
              and set(FUNCTION_SCHEMA["properties"]) == {"charge_code", "date"}
              and SCHEMA_FILE.is_file())
        check("ошибка: нет обязательного поля",
              code_of(FUNCTION_NAME, {"charge_code": "USD"}) == "VALIDATION_ERROR")
        check("ошибка: лишнее поле",
              code_of(FUNCTION_NAME, {"charge_code": "USD", "date": "2026-12-04", "x": 1})
              == "VALIDATION_ERROR")
        check("ошибка: дата вне шаблона",
              code_of(FUNCTION_NAME, {"charge_code": "USD", "date": "04.12.2026"})
              == "VALIDATION_ERROR")
        check("ошибка: валюта вне enum",
              code_of(FUNCTION_NAME, {"charge_code": "MXN", "date": "2026-12-04"})
              == "VALIDATION_ERROR")
        check("ошибка: неизвестный инструмент",
              code_of("get_weather", {}) == "UNKNOWN_TOOL")

        globals()["_fetch"] = stub(sample_ok)
        check("регистр кода валюты не важен",
              run_tool(FUNCTION_NAME, {"charge_code": "usd", "date": "2026-12-04"})["status"] == "OK")
        ok = get_cbr_rate("EUR", "2026-12-04")
        check("парсинг XML и десятичная запятая",
              ok["status"] == "OK" and ok["rate_rub_per_unit"] == 91.25)
        check("номинал 10: курс за единицу из VunitRate",
              get_cbr_rate("SGD", "2026-12-04").get("rate_rub_per_unit") == 60.12)
        check("валюты нет в выпуске",
              code_of(FUNCTION_NAME, {"charge_code": "JPY", "date": "2026-12-04"})
              == "UNSUPPORTED_CURRENCY")
        globals()["_fetch"] = stub('<?xml version="1.0"?><ValCurs>\nError in parameters\n</ValCurs>')
        check("несуществующая дата (31.02) → INVALID_DATE",
              get_cbr_rate("USD", "2026-02-31")["error"] == "INVALID_DATE")
        globals()["_fetch"] = stub('<ValCurs Date="03.11.2030" name="x"></ValCurs>')
        check("будущая дата → NO_DATA",
              get_cbr_rate("USD", "2030-12-04")["error"] == "NO_DATA")
        globals()["_fetch"] = stub(sample_ok.replace('Date="04.12.2026"', 'Date="05.12.2026"'))
        weekend = get_cbr_rate("USD", "2026-12-06")
        check("выходной: date_actual раньше запрошенной",
              weekend["status"] == "OK" and weekend["date_requested"] == "2026-12-06"
              and weekend["date_actual"] == "2026-12-05")
        globals()["_fetch"] = stub("<html><body>502 bad gateway</body></html>")
        check("страница ошибки вместо выпуска → PARSE_ERROR",
              get_cbr_rate("USD", "2026-12-04").get("error") == "PARSE_ERROR")
        globals()["_fetch"] = stub("<<< не xml >>>")
        check("нечитаемый XML → PARSE_ERROR",
              get_cbr_rate("USD", "2026-12-04").get("error") == "PARSE_ERROR")
        def raise_timeout(url, timeout):
            raise TimeoutError
        globals()["_fetch"] = raise_timeout
        check("таймаут сети → TIMEOUT",
              get_cbr_rate("USD", "2026-12-04")["error"] == "TIMEOUT")

        globals()["_fetch"] = stub(sample_ok)
        run = run_agent("Какой курс EUR на 2026-12-04?", FakeLlmClient())
        check("цикл агента: инструмент вызван и есть ответ",
              run["status"] == "OK" and len(run["trace"]) == 1 and "91,25" not in run["answer"]
              and "91.25" in run["answer"])
        check("цикл агента: аргументы из вопроса",
              run["trace"][0]["arguments"] == {"charge_code": "EUR", "date": "2026-12-04"})
        money = run_agent("Переведи 2500 EUR в рубли на 2026-12-04", FakeLlmClient())
        check("пересчёт суммы из вопроса в ответ", "228125.00 ₽" in money["answer"])
        yuan = run_agent("Какой сейчас курс юаня", FakeLlmClient())
        check("название валюты по-русски → код ISO",
              yuan["trace"][0]["arguments"]["charge_code"] == "CNY")

        bad_call = _assistant_tool_call("c1", {"charge_code": "MXN", "date": "2026-12-04"})
        good_call = _assistant_tool_call("c2", {"charge_code": "USD", "date": "2026-12-04"})
        retry = run_agent("курс", ScriptedLlmClient([
            bad_call, good_call, _final("Курс доллара 78.4123 ₽ на 04.12.2026, источник www.cbr.ru"),
        ]))
        check("повтор после VALIDATION_ERROR",
              retry["status"] == "OK" and retry["trace"][0]["result"]["error"] == "VALIDATION_ERROR"
              and retry["trace"][1]["result"]["status"] == "OK")
        broken_call = {
            "role": "assistant",
            "content": None,
            "tool_calls": [{
                "id": "c1",
                "type": "function",
                "function": {"name": FUNCTION_NAME, "arguments": "{charge code bad json"},
            }],
        }
        broken = run_agent("курс", ScriptedLlmClient([broken_call]))
        check("нечитаемые аргументы модели → INVALID_MODEL_OUTPUT",
              broken["trace"][0]["result"]["error"] == "INVALID_MODEL_OUTPUT")
        endless = [_assistant_tool_call(f"c{i}", {"charge_code": "USD", "date": "2026-12-04"})
                   for i in range(6)]
        stuck_calls = run_agent("курс", ScriptedLlmClient(endless))
        check("лимит вызовов инструмента → MAX_TOOL_CALLS",
              stuck_calls["error"] == "MAX_TOOL_CALLS"
              and len(stuck_calls["trace"]) == MAX_TOOL_CALLS)
        stuck_steps = run_agent("курс", ScriptedLlmClient(endless), max_steps=2)
        check("лимит шагов цикла → MAX_STEPS", stuck_steps["error"] == "MAX_STEPS")
    finally:
        globals()["_fetch"] = real_fetch

    failed = [name for name, ok in cases if not ok]
    for name, ok in cases:
        print(f"{'PASS' if ok else 'FAIL'}  {name}")
    print(f"\n{len(cases) - len(failed)}/{len(cases)} проверок пройдено")
    return 1 if failed else 0


def main(argv: list[str]) -> int:
    load_dotenv()                        # .env не перекрывает то, что уже задано в оболочке
    if not argv or argv[0] in {"-h", "--help"}:
        print(__doc__)
        print("Команды: --schema | --self-test | --tool '<json>' | --fake \"вопрос\" | \"вопрос\"")
        return 0
    if argv[0] == "--schema":
        print(SCHEMA_FILE.read_text(encoding="utf-8").rstrip())
        problems = check_function_schema()
        verdict = "схема валидна" if not problems else "замечания: " + "; ".join(problems)
        print(f"\n{SCHEMA_FILE.name}: {verdict}")
        return 0
    if argv[0] == "--self-test":
        return _self_test()
    if argv[0] == "--tool":
        if len(argv) < 2:
            print("--tool ожидает JSON аргументов, например --tool "
                  "'{\"charge_code\":\"USD\",\"date\":\"2026-12-04\"}'")
            return 2
        try:
            args = json.loads(argv[1])
        except json.JSONDecodeError as exc:
            print(f"Аргументы --tool не читаются как JSON: {exc}")
            return 2
        print(json.dumps(run_tool(FUNCTION_NAME, args), ensure_ascii=False, indent=2))
        return 0

    force_fake = argv[0] == "--fake"
    question = " ".join(argv[1:] if force_fake else argv)
    if force_fake or not os.environ.get("LLM_API_KEY", "").strip():
        client = FakeLlmClient()
        mode = "FakeLlmClient (offline, без сети и ключа)"
    else:
        client = LlmClient()
        mode = f"LlmClient {client.model} @ {client.base_url}"
    print(f"Режим: {mode}\nВопрос: {question}\n")
    print(_report(run_agent(question, client)))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
