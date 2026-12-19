# Разработка ИИ-агентов Курс Отус
Казанцев Андрей

Репозиторий с домашними заданиями курса: описания кейсов и рабочие артефакты.

## Структура

| Путь | Содержание |
|---|---|
| `lesson-3/` | Кейсы 2: агент аналитики данных (два варианта) |
| `lesson-6/` | ДЗ «Инструменты агента»: внешний инструмент + JSON-схема + SOP + вызов через LLM |
| `lesson-9/` | ДЗ «Подключение контекста и streaming»: два A2A-агента, контекст по HTTP, SSE-стриминг, UI |
| `examples/` | Примеры из курса (не версионируется, см. `.gitignore`) |

### Кейсы (`lesson-3/`)

- `case-2-data-analytics-agent.md` — агент аналитики данных поверх СЕВКО WMS на 1С:Предприятие 8:
  два MCP-сервера, инструменты, цикл Reason → Act → Observe, прогоны, логика роутинга моделей.
- `case-2-text-to-sql.md` — упрощённый вариант того же класса агента: Text-to-SQL над базой MDM
  организации. Четыре тула (`get_ddl`, `domains_extract`, `sql_validate`, `sql_run`), цикл
  «сложность → SQL → проверка корректности» и эскалация на более сильную модель после третьей
  неудачи. Две Mermaid-диаграммы.

---

## ДЗ «Инструменты агента» (`lesson-6/`)

Условие: определить одну функцию, описать её JSON-схему, реализовать вызов через LLM, оформить
SOP и обработать базовые ошибки.

Инструмент — **`get_cbr_rate(charge_code, date)`**: официальный курс валют Банка России с
`https://www.cbr.ru/scripts/XML_daily.asp`. Ответ — XML в windows-1251, ключ API не требуется,
нужен только доступ к сайту ЦБ.

### Состав

| Файл | Что внутри |
|---|---|
| `function_schema.json` | Схема функции: `name`, `description` для модели, `parameters` (JSON Schema Draft 2020-12: `enum` из 20 кодов валют, `pattern` для даты, `additionalProperties: false`) |
| `SOP.md` | SOP: когда вызывать и когда нет, контракт входа-выхода, порядок шагов агента, таблица кодов ошибок с действиями, бюджеты, команды проверки |
| `homework_agent_tools.py` | Код: реализация инструмента, валидация аргументов, клиент LLM + offline-заглушки, цикл Reason → Act → Observe, CLI, self-test |
| `.env.example` | Шаблон настроек реальной LLM (OpenCode Go): скопировать в `.env` и вписать ключ. Сам `.env` в git не попадает |

`function_schema.json` — единственный источник истины: код грузит его при импорте (`TOOL_SPEC` →
`FUNCTION_NAME` / `FUNCTION_DESCRIPTION` / `FUNCTION_SCHEMA`) и тем же объектом заполняет
`tools[].function` в запросе к модели. Схема на диске и схема в запросе разойтись не могут.

### Окружение

- Проверено на Python 3.14, только стандартная библиотека — ставиться ничего не нужно
  (`jsonschema` не требуется: если библиотека всё же установлена, `--self-test` дополнительно
  проверит схему метасхемой `Draft202012Validator`).
- Настройки реальной LLM берутся из переменных окружения `LLM_API_KEY` / `LLM_BASE_URL` /
  `LLM_MODEL`; если переменной нет в окружении, она догружается из файла `.env` рядом со
  скриптом (мини-парсер на 20 строк в том же файле; окружение всегда важнее `.env`).
  Файл `.env` в `.gitignore` — ключ в репозиторий не попадёт.

### Варианты запуска

Все команды — из каталога `lesson-6/`.

| Команда | Что делает | Сеть | Код возврата |
|---|---|---|---|
| `python homework_agent_tools.py --help` | Краткое описание задачи и список команд | нет | 0 |
| `python homework_agent_tools.py --schema` | Печатает `function_schema.json` и вердикт «схема валидна» | нет | 0 |
| `python homework_agent_tools.py --self-test` | Прогон проверок: схема, валидация, парсинг XML, ошибки, цикл агента, бюджеты | нет | 0 — все пройдены, 1 — есть падения |
| `python homework_agent_tools.py --tool '<json>'` | Прямой вызов инструмента в обход LLM | да | 0 (в том числе при `status=ERROR`) |
| `python homework_agent_tools.py "вопрос"` | Цикл агента: реальная модель, если задан `LLM_API_KEY` (в оболочке или `.env`), иначе offline-заглушка | да | 0 |
| `python homework_agent_tools.py --fake "вопрос"` | То же, но offline-заглушка принудительно, даже с ключом | да | 0 |

Код `2` — `--tool` без аргумента или с аргументом, который не читается как JSON.

**Важно для Windows.** В интерактивной консоли кириллица и рубли выводятся нормально, но при
перенаправлении вывода в файл или в конвейер Python переключается на кодовую страницу 1251 и
падает на символах `→` и `₽`. Перед прогонами с перенаправлением задайте UTF-8:

```powershell
$env:PYTHONIOENCODING = "utf-8"          # PowerShell
cmd /c "chcp 65001 && python homework_agent_tools.py --self-test > out.txt"
export PYTHONIOENCODING=utf-8            # bash / Git Bash
```

**Кавычки для `--tool`** — нативный парсинг аргументов в PowerShell 5.1 съедает двойные кавычки
внутри одинарных, поэтому проверенные формы такие:

```powershell
# PowerShell 5.1 — кавычки внутри JSON экранируются
python homework_agent_tools.py --tool '{\"charge_code\":\"USD\",\"date\":\"2026-12-04\"}'
```

```cmd
:: cmd.exe
python homework_agent_tools.py --tool "{\"charge_code\":\"USD\",\"date\":\"2026-12-04\"}"
```

```bash
# bash / Git Bash — обычные одинарные кавычки
python homework_agent_tools.py --tool '{"charge_code":"USD","date":"2026-12-04"}'
```

В PowerShell 7+ (`pwsh`) работает обычная bash-форма с одинарными кавычками.

### Примеры вывода

`--tool` на реальную дату (курсы меняются каждый день — числа будут другие):

```json
{
  "status": "OK",
  "charge_code": "USD",
  "name": "Доллар США",
  "nominal": 1,
  "value_rub_for_nominal": 82.838,
  "rate_rub_per_unit": 82.838,
  "date_requested": "2026-12-04",
  "date_actual": "2026-12-04",
  "source": "www.cbr.ru"
}
```

Ошибка — это данные, а не исключение: `VALIDATION_ERROR` на валюту вне `enum` и на лишнее поле,
`INVALID_DATE` на несуществующую дату:

```json
{
  "status": "ERROR",
  "error": "VALIDATION_ERROR",
  "message": "'charge_code'='BRL' вне списка: USD, EUR, CNY, GBP, JPY, ...",
  "hint": "Исправь аргументы и повтори вызов"
}
```

```json
{
  "status": "ERROR",
  "error": "INVALID_DATE",
  "message": "Дата '2026-02-31' не читается",
  "hint": "Передай существующую дату в формате YYYY-MM-DD"
}
```

На выходной или праздник ЦБ отдаёт ближайший предыдущий опубликованный день — это видно по
`date_actual`, и агент обязан сказать пользователю о подмене даты:

```json
{
  "status": "OK",
  "charge_code": "USD",
  "date_requested": "2026-12-06",
  "date_actual": "2026-12-05"
}
```

Полный цикл агента (offline-режим, сеть до www.cbr.ru реальная):

```text
$ python homework_agent_tools.py --fake "Переведи 2500 EUR в рубли на 2026-12-04"
Режим: FakeLlmClient (offline, без сети и ключа)
Вопрос: Переведи 2500 EUR в рубли на 2026-12-04

[1] Act: get_cbr_rate({"charge_code": "EUR", "date": "2026-12-04"}) → Observe: OK
Ответ (2 шага): Курс EUR (Евро): 89.9289 ₽ за 1 единицу, 89.9289 ₽ за номинал 1.
Источник: www.cbr.ru. Пересчёт: 2500 EUR = 224822.25 ₽ (2500 × 89.9289).
```

Русские названия валют offline-заглушка тоже понимает: `--fake "Какой сейчас курс юаня"` →
`charge_code: "CNY"`.

### Запуск с реальной моделью

Реальная модель подключается, когда задан `LLM_API_KEY`; иначе включается offline-заглушка.
Настройки читаются из окружения, а чего в окружении нет — догружается из `lesson-6/.env`
(он в `.gitignore`, ключ наружу не уходит). Скопируйте шаблон `.env.example` в `.env` и
впишите ключ — содержимое уже подстроено под подписку **OpenCode Go**:

```powershell
Copy-Item .env.example .env      # bash: cp .env.example .env
```

```ini
# ключ: https://opencode.ai/console → Account → Personal API keys → Add API key
# вместо literal можно указать ссылку на другую переменную: LLM_API_KEY=${OPENCODE_API_KEY}
LLM_API_KEY=oc_sk_....
LLM_BASE_URL=https://opencode.ai/inference/go/openai/v1
LLM_MODEL=gpt-6-luna
```

`LLM_BASE_URL` — OpenAI-совместимый шлюз Go; скрипт сам добавляет `/chat/completions`.
Каталог моделей Go и лимиты: `https://opencode.ai/console/go#models`. Для Go скрипт шлёт
требуемый заголовок `x-opencode-session` (один стабильный id на весь прогон агента).

Можно не править `.env`, а задать переменные в оболочке — тогда они имеют приоритет над файлом:

```powershell
$env:LLM_API_KEY  = "oc_sk_..."                   # обязательно, иначе включится FakeLlmClient
$env:LLM_BASE_URL = "https://opencode.ai/inference/go/openai/v1"
$env:LLM_MODEL    = "gpt-6-luna"

python homework_agent_tools.py "Переведи 2500 EUR в рубли на 2026-12-04"
```

Запрос идёт в OpenAI-совместимый `/chat/completions` с `tools` и `tool_choice: "auto"`;
`tool_calls` разбираются, результат возвращается модели в роли `tool`. При недоступном API или
битом ответе цикл не падает, а отдаёт `LLM_ERROR` с читаемым текстом:

```text
Сбой LLM_ERROR: LLM API недоступен: <urlopen error ...>
```

### Что проверяет `--self-test`

28 проверок, полностью офлайн (транспорт заглушается фиксированным XML): валидность схемы и её
загрузка из файла; парсер `.env` (комментарии, `export`, кавычки, ссылки `$VAR`/`${VAR}`) и
устойчивость к отсутствию файла; обязательные поля, лишние поля, шаблон даты, `enum` валюты,
регистр кода;
парсинг XML с десятичной запятой и номиналом 10; `NO_DATA`, `UNSUPPORTED_CURRENCY`, `INVALID_DATE`,
`PARSE_ERROR` (страница ошибки и нечитаемый XML), `TIMEOUT`; цикл агента (аргументы из вопроса,
пересчёт суммы, повтор после `VALIDATION_ERROR`); бюджеты `MAX_TOOL_CALLS` и `MAX_STEPS`.

```text
$ python homework_agent_tools.py --self-test
PASS  схема функции валидна
...
28/28 проверок пройдено
```

### Логику и контракты смотреть в SOP.md

Порядок шагов агента, полную таблицу кодов ошибок (`VALIDATION_ERROR`, `UNKNOWN_TOOL`,
`INVALID_MODEL_OUTPUT`, `INVALID_DATE`, `NO_DATA`, `UNSUPPORTED_CURRENCY`, `HTTP_ERROR`,
`NETWORK_ERROR`, `TIMEOUT`, `PARSE_ERROR`, `MAX_TOOL_CALLS`, `MAX_STEPS`, `LLM_ERROR`) и
ограничения — §5–§8 файла `SOP.md`. Runtime исполняет бюджеты: не больше 3 вызовов инструмента
на вопрос и 5 шагов цикла.

---

## ДЗ «Подключение контекста и streaming» (`lesson-9/`)

Условие: простой источник контекста (файл или API) → подключить к агенту → streaming ответа →
воспроизводимый сценарий → зафиксировать архитектуру. Тема урока — несколько связанных
агентов (A2A), поэтому контекст подаёт **второй агент по HTTP**, а ответ модели стримится
по SSE в браузер и в консоль. Схема повторяет демо вебинара, реализация — Python 3.14,
только стандартная библиотека.

Два агента:

- **`agent_dispatcher`** (`dispatcher_agent.py`, порт 8000) — UI, SSE-канал `/api/events`,
  приём вопросов `POST /api/chat` (202), решение маршрута через LLM, A2A-handoff, вызов
  источника контекста, стриминг финального ответа;
- **`agent_market_analyst`** (`context_agent.py`, порт 8100) — источник контекста: файл
  `portfolio.json` + котировки MOEX ISS + курсы ЦБ РФ (оба API без ключа), считает стоимость
  портфеля в ₽, дневную дельту и нереализованный PnL; отдаёт `/agent-card` и `/analyze`.

### Состав

| Файл | Что внутри |
|---|---|
| `common.py` | общее: мини-загрузчик `.env` (паттерн lesson-6), `iter_sse()`/`send_sse()`, JSON-HTTP-клиент, id/timestamp |
| `context_agent.py` | агент контекста: портфель, MOEX+ЦБ, фикстуры offline, `/agent-card`, `/analyze`, self-test |
| `dispatcher_agent.py` | диспетчер: HTTP+SSE-сервер, `LlmClient` (stream) и `FakeLlm`, A2A-конверт, пайплайн, `--demo`, self-test |
| `portfolio.json` | учебный портфель: SBER/GAZP/LKOH + USD/EUR/CNY (кол-во и цена покупки) |
| `web/index.html` | одностраничный UI: вопрос, стрим ответа, таймлайн SSE-событий (без CDN) |
| `ARCHITECTURE.md` | фиксация архитектуры: mermaid sequence + блоки, таблица событий, контракты, как заменить источник контекста |
| `.env.example` | шаблон настроек реальной LLM (OpenCode Go) и URL агента контекста |
| `demo-live.log`, `demo-offline.log` | логи двух прогонов `--demo` (материал для скриншота/видео) |
| `screenshots/` | два скриншота UI: маршрут через аналитика и прямой ответ |

### Окружение

- Python 3.14, ставить ничего не нужно. Все команды — из каталога `lesson-9/`.
- Реальная модель подключается, когда задан `LLM_API_KEY` (в оболочке или в `lesson-9/.env`);
  без ключа включается `FakeLlm`, а с `--offline-context` контекст берётся из фикстур —
  сценарий полностью воспроизводится без сети. Скопируйте шаблон и впишите ключ:

```powershell
Copy-Item .env.example .env      # bash: cp .env.example .env
```

`.env` в `.gitignore`; значение ключа можно задать ссылкой на переменную окружения
(`LLM_API_KEY=${OPENCODE_API_KEY}`), чтобы секрет не лежал в файле.

### Варианты запуска

| Команда | Что делает | Сеть | Код возврата |
|---|---|---|---|
| `python context_agent.py --self-test` | 18 проверок: парсинг ЦБ/MOEX, расчёты, HTTP-API | нет | 0 / 1 |
| `python dispatcher_agent.py --self-test` | 20 проверок: SSE-разбор, пайплайн, валидации HTTP | нет | 0 / 1 |
| `python context_agent.py [--port 8100] [--offline]` | агент контекста как сервис | да / нет | 0 |
| `python dispatcher_agent.py [--port 8000] [--fake]` | диспетчер как сервис, UI на http://127.0.0.1:8000 | да / нет | 0 |
| `python dispatcher_agent.py --demo "вопрос"` | оба агента в процессе, timeline + стрим в консоль | да | 0 — `agent_finished`, 1 — `error` |
| `python dispatcher_agent.py --demo --fake --offline-context` | тот же сценарий полностью офлайн | нет | 0 / 1 |

**Важно для Windows:** при перенаправлении вывода в файл задайте UTF-8, иначе cp1251 спотыкается
о `₽` (в интерактивной консоли всё читается):

```powershell
$env:PYTHONIOENCODING = "utf-8"
```

### Сценарий для видео

1. `python context_agent.py` — виден `agent_market_analyst`, порты 8100.
2. `python dispatcher_agent.py` — откройте `http://127.0.0.1:8000` (статус SSE: «сессия …»).
3. Вопрос «Оцени мой портфель: что изменилось сегодня?» → в таймлайне:
   `agent_started` → `a2a_handoff_started/completed` (конверт с `route: market_analyst`) →
   `context_requested` → `context_received` (sources `live`, totals в ₽) → `llm_token` ×N в
   блоке ответа → `agent_finished`.
4. Вопрос «Что такое SSE простыми словами?» → `context_skipped`, прямого обращения к
   аналитику нет, ответ стримится.
5. То же одной командой без браузера: `python dispatcher_agent.py --demo "Оцени мой портфель"`.

Полные контракты, таблица событий, диаграммы и разбор отказоустойчивости — `ARCHITECTURE.md`.
