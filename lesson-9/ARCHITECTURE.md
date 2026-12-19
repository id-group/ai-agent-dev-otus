# Архитектура ДЗ lesson-9: подключение контекста + streaming (A2A + SSE)

Условие ДЗ: простой источник контекста (файл или API) → подключить к агенту → streaming
ответа → воспроизводимый сценарий → зафиксированная архитектура. Тема урока — несколько
связанных агентов (A2A), поэтому контекст подаёт **второй агент по HTTP**, а streaming идёт
**двухслойно**: SSE от нашего диспетчера клиенту и SSE от LLM-шлюза самому диспетчеру.
Схема повторяет демо вебинара (`examples/lesson-9/...Webinar8.sse...`), реализация —
Python 3.14, только стандартная библиотека.

## 1. Состав и зоны ответственности

| Компонент | Файл | Порт | Зона ответственности |
|---|---|---|---|
| Агент-диспетчер `agent_dispatcher` | `dispatcher_agent.py` | 8000 | UI, SSE-канал клиентов, приём вопросов (`POST /api/chat` → 202), решение маршрута, A2A-handoff, вызов источника контекста, стриминг ответа LLM, события пайплайна |
| Агент-аналитик `agent_market_analyst` | `context_agent.py` | 8100 | Источник контекста: файл портфеля + MOEX ISS + ЦБ РФ, расчёт стоимости/дельт/PnL, `/agent-card`, `/analyze`, журнал `trace` |
| Браузер / CLI | `web/index.html`, `--demo` | — | Клиент SSE: timeline событий + потоковый вывод ответа |
| Общие помощники | `common.py` | — | `.env`-загрузчик, `iter_sse`/`send_sse`, JSON-HTTP-клиент, id/ timestamps |
| Данные | `portfolio.json` | — | Состав портфеля (акции MOEX + валюты ЦБ), количество и цена покупки |

Границы: диспетчер **не знает** про MOEX/ЦБ/файл портфеля — он знает только контракт
`POST /analyze` и поле `market_analysis`. Агент контекста **не знает** про LLM, SSE и браузер.
Транспортные детали LLM (разбор чанков, заголовок сессии) закрыты в `LlmClient`.

## 2. Диаграмма последовательности

```mermaid
sequenceDiagram
    autonumber
    participant U as Клиент: браузер (UI) или CLI --demo
    participant D as agent_dispatcher, порт 8000
    participant A as agent_market_analyst, порт 8100
    participant M as LLM OpenCode Go, chat/completions

    U->>D: GET /api/events
    D-->>U: setup с clientId, далее heartbeat
    U->>D: POST /api/chat с clientId и prompt
    D-->>U: 202 Accepted, ответ пойдёт в SSE
    Note over D: пайплайн в отдельном потоке
    D-->>U: agent_started с traceId
    D->>M: решение маршрута (обычный запрос, JSON route/reason)
    M-->>D: route market_analyst (фолбэк по ключевым словам)
    D-->>U: a2a_handoff_started, конверт handoff_request
    D-->>U: a2a_handoff_completed, конверт handoff_result
    D-->>U: context_requested с url
    D->>A: POST /analyze
    A->>A: портфель + MOEX ISS + ЦБ РФ XML
    A-->>D: 200 status OK, market_analysis, sources, trace
    D-->>U: context_received с sources и totals
    D->>M: stream = true, system с компактным контекстом, user с вопросом
    M-->>D: SSE чанки chat.completion.chunk, затем DONE
    D-->>U: llm_token по одному на дельту
    D-->>U: agent_finished с route и summary
    Note over D,U: маршрут dispatcher_direct идёт без шагов контекста, событие context_skipped
    Note over D,U: сбои LLM и контекста оформляются событием error
```

## 3. Блоки и потоки

```mermaid
flowchart LR
    subgraph client["Клиент"]
        UI["web/index.html<br/>EventSource + timeline"]
        DEMO["dispatcher_agent.py --demo<br/>тот же протокол из консоли"]
    end
    subgraph disp["agent_dispatcher, порт 8000"]
        HUB["ClientHub: clientId -> wfile"]
        PIPE["run_pipeline: маршрут -> handoff -> контекст -> стрим"]
        LLM["LlmClient / FakeLlm"]
    end
    subgraph ctx["agent_market_analyst, порт 8100"]
        AN["POST /analyze"]
        SRC["portfolio.json + MOEX ISS + ЦБ РФ XML"]
        FIX["фикстуры для offline"]
    end
    GO["OpenCode Go<br/>stream: true, SSE"]

    UI -- "GET /api/events" --> HUB
    DEMO -- "GET /api/events" --> HUB
    UI -- "POST /api/chat -> 202" --> PIPE
    DEMO -- "POST /api/chat -> 202" --> PIPE
    PIPE -- "A2A POST /analyze" --> AN
    AN --> SRC
    AN -. "offline" .-> FIX
    PIPE --> LLM
    LLM --> GO
    HUB -- "SSE события" --> UI
```

## 4. Протокол агентов (A2A)

Оба агента — обычный HTTP/JSON; «A2A» здесь — согласованный контракт обмена и конверт
передачи хода, как в демо урока (не официальная спецификация A2A — это не-цель ДЗ).

### Конверт handoff

```json
{
  "messageId": "uuid",
  "traceId": "uuid (один на весь прогон пайплайна)",
  "fromAgent": "agent_dispatcher",
  "toAgent": "agent_market_analyst",
  "type": "handoff_request | handoff_result",
  "payload": { "prompt": "…", "route": "market_analyst", "reason": "…" },
  "timestamp": "2026-12-06T18:28:29+00:00"
}
```

Конверт кладётся в `data:` событий `a2a_handoff_started` / `a2a_handoff_completed` целиком —
в UI видно, кто кому передал ход и почему.

### Карточка агента контекста — `GET /agent-card`

`name`, `description`, `version`, `url`, `skills[]` (id, name, input, output),
`capabilities` — упрощённый аналог agent card из A2A: диспетчер (и человек) может узнать,
что умеет второй агент, до всякого вызова.

### Ответ контекста — `POST /analyze`

Тело запроса необязательное; `{}` — весь портфель, `{"symbols": ["SBER"], "codes": ["CNY"]}`
— фильтр (полезно, когда вопрос про одну бумагу).

```json
{
  "status": "OK",
  "agent": "agent_market_analyst",
  "request_id": "uuid",
  "generated_at": "…",
  "sources": { "cbr": "live | fixture | error", "moex": "live | partial | fixture | error" },
  "market_analysis": {
    "as_of": "2026-12-06T18:28:29+00:00", "currency": "RUB",
    "stocks": [{ "symbol": "SBER", "name": "Сбербанк", "qty": 200, "last": 283.32,
                 "prev": 280.16, "buy_price": 265.4, "value_rub": 56664.0,
                 "day_change_rub": 632.0, "pnl_rub": 3584.0 }],
    "currencies": [{ "code": "USD", "qty": 800, "rate": 83.3782, "prev_rate": 82.838,
                     "buy_rate": 88.5, "value_rub": 66702.56, "day_change_rub": 432.16,
                     "pnl_rub": -4097.44 }],
    "totals": { "value_rub": 793772.0, "day_change_rub": 1026.04,
                "day_change_pct": 0.13, "pnl_rub": -52828.0 },
    "missing_symbols": []
  },
  "trace": [{ "step": "portfolio_loaded", "stocks": 3, "currencies": 3, "at": "2026-12-06T18:28:29+00:00" }]
}
```

`GET /healthz` — `{status: OK, agent}`. Ошибка источника не роняет агента: соответствующая
секция помечается `error`, в `market_analysis` попадает только посчитанное, а непредвиденная
ошибка возвращается как `{"status": "ERROR", "error": "…"}` с HTTP 200.

## 5. SSE-события канала диспетчера

Клиент подписывается на `GET /api/events`; имена событий и payload:

| Событие | Payload | Смысл |
|---|---|---|
| `setup` | `{clientId}` | соединение открыто, clientId — ключ маршрутизации ответов |
| `agent_started` | `{traceId, agent, message}` | запрос принят, пайплайн запущен |
| `a2a_handoff_started` | A2AEnvelope `handoff_request` | диспетчер передал ход (себе или аналитику) |
| `a2a_handoff_completed` | A2AEnvelope `handoff_result` | передача хода зафиксирована |
| `context_requested` | `{traceId, from, to, url}` | старт HTTP-вызова источника контекста |
| `context_received` | `{traceId, from, status, sources?, totals?, missing_symbols?, detail?}` | контекст получен **или** `status:"ERROR"` с причиной |
| `context_skipped` | `{traceId, reason}` | маршрут `dispatcher_direct` — контекст не нужен |
| `llm_token` | `{token}` | кусочек финального ответа (из SSE-чанков модели) |
| `agent_finished` | `{traceId, route, summary}` | ответ собран полностью |
| `error` | `{traceId, message}` | сбой LLM/внешнего мира; пайплайн остановлен, сервер жив |

Формат кадра — стандартный: `event: <имя>\ndata: <json>\n\n`; keep-alive — комментарий
`: ping` каждые 15 с. Разбор чанков LLM-шлюза и запись нашим клиентам используют один и тот
же код (`common.iter_sse` / `common.send_sse`).

## 6. Как контекст попадает в промпт

`compact_context()` превращает `market_analysis` в текстовый блок (итоги + по каждой бумаге
и валюте), который кладётся вторым `system`-сообщением перед `user`-вопросом. Модель видит
числа и отвечает по ним; в `context_received` и `agent_finished` тот же `traceId` — прогон
полностью прослеживается по логам.

## 7. Streaming: два слоя

1. **LLM → диспетчер**: `POST {base}/chat/completions` с `stream: true`; ответ читается
   построчно (`iter_sse`), из каждого `chat.completion.chunk` берётся
   `choices[0].delta.content`; пакеты без `choices` (usage) и битый JSON молча пропускаются;
   `data: [DONE]` завершает поток. Пустой поток → `RuntimeError("LLM_ERROR: …")` → событие
   `error`, а не падение сервера.
2. **Диспетчер → клиент**: каждая дельта тут же уходит как `llm_token` в SSE-канал
   конкретного `clientId`. UI дописывает их в блок ответа, CLI печатает в консоль.

## 8. Отказоустойчивость и границы

| Ситуация | Поведение |
|---|---|
| LLM недоступна / битый JSON / пустой стрим | `error` с текстом `LLM_ERROR: …`, сервер жив |
| Агент контекста выключен / HTTP 5xx / не-JSON | `context_received {status:"ERROR", detail}`, ответ LLM стримится без контекста |
| MOEX или ЦБ недоступны | `sources.* = "error"`, `missing_symbols`, в ответе только посчитанное |
| SSE-клиент отвалился в середине стрима | запись в мёртвую трубку → клиент молча удалён из хаба, пайплайн и остальные клиенты не затронуты |
| `POST /api/chat` без `clientId` / с чужим `clientId` / без `prompt` | 400 + `{error}`, пайплайн не запускается |
| Два вопроса одновременно | независимые потоки пайплайнов, общий хаб клиентов |
| Таймауты | контекст 15 с, LLM-решение/стрим 90 с, источник внутри аналитика 10 с |

## 9. Offline-режим (воспроизводимость без ключа и сети)

- `FakeLlm` (или запуск без `LLM_API_KEY`, или `--fake`): маршрут по ключевым словам,
  ответ — заготовка, нарезанная на «токены» с паузой 20 мс → весь SSE-рисунок сохраняется.
- `context_agent.py --offline` и `--demo --offline-context`: MOEX/ЦБ не запрашиваются,
  берутся фикстуры `FIXTURE_MOEX` / `FIXTURE_CBR`, `sources = "fixture"`.
- `--self-test` обоих агентов (18 + 20 проверок) не ходит в сеть и не требует ключа.

## 10. Как заменить источник контекста

Диспетчер зависит только от двух эндпоинтов. Свой агент контекста = тот же результат ДЗ:

1. реализовать `GET /agent-card` (произвольная карточка) и `POST /analyze`, возвращающий
   `{status:"OK", market_analysis:{…}}` — достаточно полей `totals`, `stocks`, `currencies`,
   `missing_symbols` (см. §6 компактификатора);
2. запустить его, например, на 8200 и дать диспетчеру `--context-url http://127.0.0.1:8200`
   (или `CONTEXT_AGENT_URL` в `.env`);
3. события `context_requested/context_received` и блок в промпте подставятся сами —
   код диспетчера не правится.

Аналогично заменяется LLM: любой OpenAI-совместимый `/chat/completions` с `stream: true`
подходит через `LLM_BASE_URL` / `LLM_MODEL` / `LLM_API_KEY`.

## 11. Команды

| Команда | Что делает |
|---|---|
| `python context_agent.py` | агент контекста на :8100, живые MOEX/ЦБ |
| `python context_agent.py --offline` | то же на фикстурах (без сети) |
| `python context_agent.py --self-test` | 18 офлайн-проверок парсеров, расчётов, HTTP-API |
| `python dispatcher_agent.py` | диспетчер на :8000 (UI по адресу http://127.0.0.1:8000) |
| `python dispatcher_agent.py --fake` | диспетчер с FakeLlm, даже если ключ задан |
| `python dispatcher_agent.py --demo "вопрос"` | оба агента в процессе, timeline + стрим в консоль (exit 0 — `agent_finished`, 1 — `error`) |
| `python dispatcher_agent.py --demo --fake --offline-context` | полный offline-прогон сценария |
| `python dispatcher_agent.py --self-test` | 20 офлайн-проверок SSE, пайплайна, HTTP-валидаций |
