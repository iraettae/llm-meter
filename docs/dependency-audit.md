# Аудит зависимостей, 08.07.2026

Каждое утверждение в этом файле воспроизводится командой, стоящей рядом с ним. Ни одно не взято
из памяти и ни одно не взято из блог-поста.

Зачем файл существует. Техническое задание писалось под стек, который к июлю 2026 успел
измениться в трёх местах, и в каждом из трёх наивное следование заданию дало бы работающий, но
неправильный код. Дешевле было потратить время на проверку, чем потом объяснять на собеседовании,
почему в новом сервисе стоит клиент Redis вне поддержки.

## Пины и причина каждого

| Пакет | Пин | Почему именно так |
|---|---|---|
| python | `>=3.14` | 3.14 получает обычные багфиксы до 10.2027. У 3.13 они кончаются 06.10.2026, у 3.12 уже кончились. Смоук-тест ниже подтверждает, что весь стек на ней живёт |
| fastapi | `>=0.139,<0.140` | Всё ещё 0.x. За год минорки ломали API: 0.128 выкинул `pydantic.v1`, 0.132 включил `strict_content_type`, 0.137 сделал `router.routes` деревом |
| uvicorn | `>=0.51,<0.52` | 0.x. 0.50 сменил семантику кодов выхода, 0.51 переделал SIGHUP |
| pydantic | `>=2.13.4,<2.14` | По собственной versioning policy меняет поведение в минорках. Semver тут не работает |
| pydantic-settings | `>=2.14.2` | 2.14.2 это security-релиз GHSA-4xgf-cpjx-pc3j: выход по симлинку за пределы `secrets_dir` |
| sqlalchemy | `>=2.0.51,<2.1` | 2.0.47+ нужен для PEP 649 на 3.14. Верхняя граница потому, что `opentelemetry-instrumentation-sqlalchemy` объявляет `sqlalchemy < 2.1.0` и падает с `DependencyConflict`, а не предупреждает |
| asyncpg | `>=0.31,<0.32` | 0.31.0 первая версия с колёсами cp314 |
| redis | `>=8.0.1,<9` | 8.0 сменил протокол по умолчанию на RESP3. Мы шлём простые команды и EVALSHA, форма ответов не задета |
| httpx | `>=0.28.1,<0.29` | Заморожен, оставлен сознательно. См. [ADR 0005](adr/0005-staying-on-httpx.md) |
| testcontainers | `>=4.14.2,<4.15` | 4.15 три месяца в RC и переносит модули в `testcontainers.community.*` |
| ruff | `==0.15.20` | Точный пин: 0.x, и 0.15.0 привёз style guide 2026 года, то есть минорка переформатирует репозиторий |
| mypy | `>=2.2,<3` | 2.0 включил `--local-partial-types` и `--strict-bytes` по умолчанию. Дефолты стали строже, это правильно |

Образы: `postgres:18.4` (18 это текущий GA, 19 в бете), `redis:8.8.0-alpine`.

Две ловушки в образах, каждая стоит потерянного вечера:

- В образе postgres начиная с 18 `VOLUME` это `/var/lib/postgresql`, а НЕ
  `/var/lib/postgresql/data`. Скопированный из интернета compose под 16/17 даст пустую базу
  на каждом рестарте.
- В официальном образе redis persistence по умолчанию ВКЛЮЧЕНА (RDB save points 3600/1,
  300/100, 60/10000). Сценарий "рестарт Redis без persistence" из технического задания требует
  явного `command: ["redis-server", "--save", "", "--appendonly", "no"]`, иначе он просто не
  воспроизводится.

## Находка 1: ARQ несовместим с тестовой инфраструктурой проекта

Техническое задание предписывало ARQ. Первоисточник:

```console
$ python3 -c "import json,urllib.request as u; d=json.load(u.urlopen('https://pypi.org/pypi/arq/json')); \
             print([r for r in d['info']['requires_dist'] if 'redis' in r])"
['redis[hiredis]<6,>=4.2.0']
```

Актуальный `redis-py` это 8.0.1 (23.06.2026). Единственная версия под пин ARQ это 5.3.1
(25.07.2025): classifiers обрываются на 3.12, патчей не было, тогда как ветки 7.2.2, 7.3.1 и
7.4.1 пропатчены 05.06.2026.

Резолвер выносит приговор:

```console
$ printf 'arq==0.28.0\ntestcontainers[redis]==4.14.2\n' > r.txt && uv pip compile r.txt -p 3.14
  x No solution found when resolving dependencies:
  '-> Because arq==0.28.0 depends on redis[hiredis]>=4.2.0,<6 and
      testcontainers[redis]==4.14.2 depends on redis>=7, we can conclude that
      arq==0.28.0 and testcontainers[redis]==4.14.2 are incompatible.
```

Опаснее то, что происходит БЕЗ точных пинов. Резолвер не падает, а молча откатывает
`testcontainers` до 4.13.3:

```console
$ printf 'arq\ntestcontainers[redis]\n' > r.txt && uv pip compile r.txt -p 3.14 | grep -E '^(arq|redis|testcontainers)=='
arq==0.28.0
redis==5.3.1
testcontainers==4.13.3
```

Отдельно: сам ARQ в maintenance-only с 18.10.2025
([issue #510](https://github.com/python-arq/arq/issues/510)), 10 коммитов за год, ни одной фичи.

Решение: [ADR 0001](adr/0001-outbox-without-a-queue-framework.md).

Проверено также, что альтернативы резолвятся: `saq[redis] + testcontainers[redis]` дают
`redis-py` 7.4.1 (SAQ пинит `redis<8.0`), `procrastinate + testcontainers[redis]` тоже 7.4.1
и дополнительно тянут `psycopg`.

## Находка 2: micro_usd недостаточно для стоимости токена

Цена одного токена в `micro_usd` дробна у большинства моделей. Самая дешёвая публичная ставка,
`deepseek-v4-flash` cache hit, это $0.0028 за 1M токенов, то есть **один micro_usd покупает 357
токенов**. Запрос из 30 кэшированных токенов к `gpt-5.4-nano` стоит 0.6 micro_usd и при `floor`
списывается как ноль.

При этом цена за 1M токенов, выраженная в микродолларах, у всех наблюдаемых прайсов целая
(2800, 20000, 75000, 200000, 5000000, 30000000), и тогда

```
cost_pico_usd = price_per_1m_micro_usd * tokens
```

это точное произведение целых чисел, без деления и без округления.

Решение: [ADR 0004](adr/0004-money-representation-pico-usd.md).

Источники цен: [OpenAI](https://developers.openai.com/api/docs/pricing),
[DeepSeek](https://api-docs.deepseek.com/quick_start/pricing), зафиксировано 08.07.2026.

## Находка 3: httpx заморожен, но заменять его нечем

`httpx` 0.28.1 выпущен 06.12.2024, стабильных релизов с тех пор нет. Pydantic ведёт преемника
под именем `httpx2` (2.5.0, 25.06.2026).

Пакет `opentelemetry-instrumentation-httpx2` на PyPI существует, и это ловушка для невнимательного:

```console
$ python3 -c "import json,urllib.request as u; \
             i=json.load(u.urlopen('https://pypi.org/pypi/opentelemetry-instrumentation-httpx2/json'))['info']; \
             print(i['version'], '|', i['summary'])"
0.0.0 | Add your description here
```

Один релиз, ноль зависимостей, дефолтный `summary` от `uv init`. Застолблённое имя, не пакет.

Решение: [ADR 0005](adr/0005-staying-on-httpx.md).

## Смоук-тест: весь стек на Python 3.14.6

Разведка предупреждала, что `alembic` не заявляет поддержку 3.14 (classifiers до 3.13, CI-матрица
до 3.13), а `httpx` до 3.12. Проверено, а не принято на веру:

```console
$ uv venv -p 3.14 .venv && uv pip install -p .venv fastapi 'uvicorn[standard]' pydantic \
    pydantic-settings 'sqlalchemy[asyncio]' asyncpg alembic redis httpx sse-starlette \
    structlog argon2-cffi prometheus-client anyio tiktoken pytest pytest-asyncio \
    hypothesis testcontainers
$ .venv/bin/python -c "import fastapi, sqlalchemy, asyncpg, alembic, redis, httpx, tiktoken"
$ .venv/bin/alembic --version && .venv/bin/alembic init -t async mig
alembic 1.18.5
```

Результат: 21 пакет импортируется, `alembic init -t async` работает, `httpx` делает живой
round-trip и отдаёт `client._transport._pool` (на этом стоит `test_stream_cancel.py`),
`anyio.CancelScope(shield=True)` спасает финализацию из-под отмены.

Опасения по 3.14 не подтвердились ни для одного пакета.

## Что осталось непроверенным

Список ведётся честно, потому что "я всё проверил" это всегда неправда.

- `tiktoken` не знает энкодинга `gpt-5.x` ([issue #464](https://github.com/openai/tiktoken/issues/464)
  открыт). Мы это ловим и помечаем оценку как `heuristic`, но какой энкодинг там на самом деле,
  публично не подтверждено.
- В документации DeepSeek две страницы цен расходятся между собой (`/quick_start/pricing` против
  `/quick_start/pricing-details-usd`). Взяты числа с канонической.
- Есть ли отдельный long-context тариф у `gpt-5.4-mini` и `gpt-5.4-nano`, со страницы цен
  надёжно не считывается. В прайс-таблице заведён `context_tier`, значения проставлены только
  там, где подтверждены.
- Насколько болезненна миграция `redis-py` на RESP3 по умолчанию для pubsub и стримов, не
  проверялось: мы их не используем.
