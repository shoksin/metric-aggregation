# metric-aggregation

Сервис на Go для сбора времени ответа приложений. Клиент отправляет пакет измерений, а сервис группирует значения по ряду и минуте UTC. Для каждого окна клиент получает количество, сумму, минимум, максимум и среднее. Ряд задают имя метрики и метки `service` и `route`.

Реализовано ядро агрегации в [internal/domain](internal/domain). Оно группирует точки по ряду и минуте UTC, объединяет результаты нескольких пакетов и вычисляет среднее с точностью до тысячной миллисекунды. HTTP-сервис принимает пакеты, сохраняет их в PostgreSQL и возвращает минутные окна.

## Проверка основы

Из корня проекта выполните:

```sh
go version
go list -m
go test ./...
```

Тесты работают без БД. Для сверки с последовательным эталоном на 3017 точках запустите `go test ./internal/domain -run TestBatchPartitionInvariance -v`. Выборка воспроизводится генератором PCG с параметрами (20261124, 2).

Модуль — `github.com/shoksin/metric-aggregation`, версия Go указана в [go.mod](go.mod). Для проверки [спецификации OpenAPI 3.1.1](api/openapi.yaml) достаточно Python 3 с pip. Следующие команды установят валидатор во временный каталог и проверят контракт без запущенного сервиса:

```sh
validator_dir=$(mktemp -d)
python3 -m pip install --target "$validator_dir" 'openapi-spec-validator==0.7.2'
PYTHONPATH="$validator_dir" python3 -m openapi_spec_validator api/openapi.yaml
```

## PostgreSQL и миграции

Стенд требует Docker Engine с Compose. Из корня проекта запустите PostgreSQL 17.12 и примените встроенные SQL-миграции goose. Команды ниже рассчитаны на отдельную локальную базу. Пароль задаётся до первого запуска тома.

```sh
export POSTGRES_PASSWORD=metrics_local
export POSTGRES_PORT=5432
docker compose up -d --wait postgres
export DATABASE_URL="postgres://metrics:${POSTGRES_PASSWORD}@127.0.0.1:${POSTGRES_PORT}/metrics?sslmode=disable&connect_timeout=5&pool_max_conns=8&pool_min_conns=1"
go run ./cmd/migrate
```

Фаза F03 содержит одну миграцию. При первом запуске команда выводит `applied 1 migrations`, при повторном — `applied 0 migrations`. Настройки `pool_max_conns` и `pool_min_conns` задают границы пула pgx, `connect_timeout` — время подключения в секундах. Опубликованный порт привязан к loopback. При занятом порте выберите другой `POSTGRES_PORT` до запуска Compose.

Если с хоста подключение к опубликованному порту истекает по тайм-ауту, мигратор можно запустить **внутри контейнера стенда**. Для Linux той же архитектуры, что и контейнер:

```sh
mkdir -p bin
CGO_ENABLED=0 GOOS=linux go build -o bin/migrate ./cmd/migrate
docker compose cp bin/migrate postgres:/tmp/metricsd-migrate
docker compose exec -T -e "DATABASE_URL=postgres://metrics:${POSTGRES_PASSWORD}@127.0.0.1:5432/metrics?sslmode=disable&pool_max_conns=8" postgres /tmp/metricsd-migrate
```

Посмотреть таблицы и остановить стенд с сохранением именованного тома можно так:

```sh
docker compose exec -T postgres psql -U metrics -d metrics -c '\dt'
docker compose down
```

### Схема хранения

- `processed_batches` содержит UUID пакета (первичный ключ), 32 байта SHA-256 исходного тела и время обработки. Индекс по `processed_at` позволяет искать устаревшие ID.
- `metric_windows` содержит одну строку на сочетание имени метрики, сервиса, маршрута и начала минуты. Именно в таком порядке составной первичный ключ поддерживает точный фильтр ряда и выборку по интервалу времени с `ORDER BY window_start`. Контракт ограничивает ключ фиксированным именем метрики, 63 байтами для сервиса и 128 для маршрута. Сравнение строк использует коллацию `C`.
- Момент начала окна хранится в `timestamptz` с проверкой выравнивания по минуте UTC. Отдельный индекс по `window_start` позволяет искать истёкшие окна сразу по всем рядам. Для срока в семь суток от конца окна условие отбора сравнивает `window_start` с временем проверки за вычетом 168 часов и одной минуты.
- Количество и сумма хранятся в точном типе `numeric`, минимум и максимум — в `integer` в диапазоне от 0 до 86 400 000 мс. Среднее вычисляется при чтении. Исходные таблицы и ограничения определены в [SQL-миграции](migrations/00001_create_metrics.sql).

### Интеграционная проверка

```sh
go test -tags=integration -count=1 -v ./...
```

Testcontainers создаёт отдельные пустые базы для тестов миграции и хранилища. Проверки охватывают повторное применение миграции, выборку ряда по полуоткрытому интервалу, точные целые больше 64 бит, откат после ошибки записи и параллельные запросы к одному окну. Дополнительные сценарии проверяют границы хранения, восстановление PostgreSQL после принудительного отключения клиентов и повтор после потери HTTP-ответа. Тесты используют собственные контейнеры без тома Compose.

На Linux с локальным Docker при недоступности опубликованных TCP-портов используйте временный Unix-сокет. При таком запуске тест сам останавливает и удаляет свой контейнер через `t.Cleanup`:

```sh
METRICSD_TEST_UNIX_SOCKET=1 TESTCONTAINERS_RYUK_DISABLED=true go test -tags=integration -count=1 -v ./...
```

## HTTP-сервер

После применения миграции запустите сервер в терминале с тем же `DATABASE_URL`:

```sh
go run ./cmd/metricsd
```

Сервер слушает `127.0.0.1:8080`. Другой адрес задаётся переменной `HTTP_ADDR`. Для приёма пакетов действуют три настройки:

| Переменная | По умолчанию | Назначение |
|---|---:|---|
| `INGEST_WORKERS` | 4 | Число горутин, обрабатывающих пакеты. Значение 1 задаёт последовательный режим для сравнения. |
| `INGEST_QUEUE_SIZE` | 32 | Сколько декодированных пакетов может ждать свободную горутину. |
| `INGEST_MAX_REQUESTS` | 64 | Лимит одновременных POST, включая чтение тела, ожидание в очереди и запись. |

При заполнении очереди или исчерпании лимита POST сервер возвращает HTTP 429 с `Retry-After: 1`. GET обслуживается независимо. Ответ 200 на POST приходит после фиксации пакета или подтверждения повтора. Срок обработки включает чтение тела, ожидание в очереди и запись. При отключении клиента ожидающий пакет пропускается, а выполняемая запись получает отмену через контекст. Если результат фиксации неизвестен, повторите запрос с теми же байтами и ID.

При Ctrl+C или SIGTERM сервер закрывает вход для новых соединений и даёт принятым запросам до 20 секунд на завершение. Затем очередь закрывается. При исчерпании времени сервер отменяет оставшиеся запросы и закрывает соединения.

### Проверки состояния и очистка

```sh
curl -i http://127.0.0.1:8080/livez
curl -i http://127.0.0.1:8080/readyz
```

`/livez` проверяет, отвечает ли HTTP-процесс. `/readyz` возвращает 200, когда доступна PostgreSQL с применённой схемой в режиме записи и приложение принимает трафик. При потере связи с базой или начале завершения он возвращает 503. После восстановления базы проверка возвращает 200 без перезапуска HTTP-процесса.

При запуске и затем раз в минуту сервис удаляет ID пакетов, которым исполнилось 48 часов, и окна, закончившиеся как минимум семь суток назад. За транзакцию удаляется до 1000 строк из каждой таблицы. Заблокированные строки пропускаются до следующего прохода. Если ID уже удалён, повтор обрабатывается по общим правилам приёма, включая допустимый возраст измерений.

### Локальный запуск через Unix-сокет

Если локальный Docker на Linux не пропускает TCP-трафик с хоста к опубликованному порту PostgreSQL, добавьте общий каталог для Unix-сокета. Следующий блок выполняется из корня репозитория с уже заданным `POSTGRES_PASSWORD`.

```sh
socket_dir=$(mktemp -d /tmp/metricsd-pg.XXXXXX)
cat > "$socket_dir/compose.socket.yaml" <<EOF
services:
  postgres:
    volumes:
      - "$socket_dir:/var/run/postgresql"
EOF
docker compose -f compose.yaml -f "$socket_dir/compose.socket.yaml" up -d --wait postgres
export DATABASE_URL="postgres://metrics:${POSTGRES_PASSWORD}@localhost/metrics?host=$socket_dir&sslmode=disable&connect_timeout=5&pool_max_conns=8"
go run ./cmd/migrate
go run ./cmd/metricsd
```

Для остановки этой конфигурации после завершения HTTP-сервера используйте `docker compose -f compose.yaml -f "$socket_dir/compose.socket.yaml" down`.

## Дашборд Grafana

Поднимите PostgreSQL, metricsd, Prometheus и Grafana одной командой из корня репозитория. Если в томе уже есть локальная база, используйте пароль, заданный при её создании. Контейнер metricsd применяет миграции перед запуском.

```sh
export POSTGRES_PASSWORD=metrics_local
docker compose --profile observability up --build -d --wait
```

Откройте [дашборд metricsd](http://localhost:3000/d/metricsd-overview/metricsd). Grafana настроена на просмотр без входа с локального компьютера. [Prometheus](http://localhost:9090/targets) опрашивает `/metrics` каждые 5 секунд. Если какой-то порт занят, задайте соответствующую переменную `METRICSD_PORT`, `GRAFANA_PORT` или `PROMETHEUS_PORT` перед запуском. Для примера ниже используется HTTP-порт 8080.

Отправьте контрольный пакет дважды. Через один или два опроса по умолчанию на свежем стенде появятся 3 записанных измерения и 1 повтор пакета. Дашборд также показывает скорость записи, текущую и допустимую длину очереди, p95 успешных HTTP-запросов, частоту 429 и 503 и среднее ожидание соединения, когда пул PostgreSQL был пуст. Счётчики относятся к текущему процессу. Задержка HTTP включает очередь и обработку, а показатель PostgreSQL учитывает только успешные ожидания свободного или нового соединения.

Для диагностики включите `LOG_LEVEL=debug`. Обработчик пишет `batch_id` и результат в структурированный журнал для поиска конкретного пакета. Метки Prometheus используют шаблон API-маршрута, код HTTP или один из фиксированных результатов записи.

```sh
docker compose --profile observability logs metricsd
docker compose --profile observability down
```

## Контрольный пакет

Оставьте сервер на `http://localhost:8080` запущенным и выполните блоки в другой оболочке из корня проекта. Используйте новый каталог на каждый прогон и отправляйте пакет в течение суток после генерации.

```sh
demo_dir=$(mktemp -d)
python3 - "$demo_dir" <<'PY'
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys
from uuid import uuid4

directory = Path(sys.argv[1])
first = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(minutes=2)

def utc(moment):
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")

samples = [
    {"name": "request_duration_ms", "labels": {"service": "checkout", "route": "/orders/{id}"},
     "timestamp": utc(first + timedelta(seconds=offset)), "value": value}
    for offset, value in [(59, 20), (59, 40), (60, 90)]
]
batch = {"batch_id": str(uuid4()), "samples": samples}
(directory / "batch.json").write_bytes(json.dumps(batch).encode("utf-8"))
(directory / "from").write_text(utc(first))
(directory / "to").write_text(utc(first + timedelta(minutes=2)))
PY
```

Примените пакет, затем повторите тот же запрос. Сохраните исходный файл: повторная сериализация того же JSON может изменить его байты. В течение 48 часов первый ответ содержит `"result":"applied"`, повтор — `"result":"duplicate"`, оба с HTTP 200. При изменении тела с уже принятым ID сервер возвращает 409.

```sh
for attempt in 1 2; do
  curl --silent --show-error --include \
    -H 'Content-Type: application/json' \
    --data-binary "@$demo_dir/batch.json" \
    http://localhost:8080/v1/batches
  printf '\n'
done
```

Получите окна ряда за две минуты. Параметры кодируются отдельно, включая фигурные скобки шаблона маршрута:

```sh
curl --silent --show-error --get http://localhost:8080/v1/series/windows \
  --data-urlencode 'name=request_duration_ms' \
  --data-urlencode 'service=checkout' \
  --data-urlencode 'route=/orders/{id}' \
  --data-urlencode "from=$(cat "$demo_dir/from")" \
  --data-urlencode "to=$(cat "$demo_dir/to")"
```

На чистом стенде первый объект должен содержать `count="2"`, `sum="60"`, `min=20`, `max=40`, `avg="30.000"`. Во втором окне одна точка и `avg="90.000"`. Поле `start` задаёт начало соответствующей минуты. Обе записи сохраняют значения после повтора. Остановите и снова запустите сервер с тем же `DATABASE_URL`, затем повторите GET для проверки сохранности данных. Для ряда без точек в заданном диапазоне ответ равен `[]`.

Примеры ответов для пакета, в котором первое окно начинается в `12:00 UTC`:

```json
{"batch_id":"706c16a4-a6bc-4936-8544-d360b1df5a6a","result":"applied"}
```

```json
{"batch_id":"706c16a4-a6bc-4936-8544-d360b1df5a6a","result":"duplicate"}
```

```json
[
  {"start":"2026-11-26T12:00:00Z","count":"2","sum":"60","min":20,"max":40,"avg":"30.000"},
  {"start":"2026-11-26T12:01:00Z","count":"1","sum":"90","min":90,"max":90,"avg":"90.000"}
]
```

Сумма и количество передаются десятичными строками, чтобы JSON-клиенты могли точно прочитать большие целые. Среднее — десятичная строка с тремя знаками после точки, округлённая до ближайшей тысячной миллисекунды с округлением половины вверх. В спецификации приведены фиксированный пример двух окон, коды ошибок и правила повтора при перегрузке.

## Нагрузочный прогон и сверка

Генератор k6 запускает итерации с заданной частотой по схеме [constant-arrival-rate](https://grafana.com/docs/k6/latest/using-k6/scenarios/executors/constant-arrival-rate/). Один запуск итерации отправляет один пакет. После измерения программа независимо группирует подтверждённые точки по минутам и сверяет все ряды через GET. Пропущенные, лишние или отличающиеся окна дают ненулевой код выхода.

### Короткая проверка в Docker

Поднимите отдельный стенд. Нулевые номера портов позволяют Docker выбрать свободные адреса. Генератор обращается к сервисам по их именам внутри сети Compose.

```sh
export POSTGRES_PASSWORD=metrics_load
export POSTGRES_PORT=0 METRICSD_PORT=0 PROMETHEUS_PORT=0 GRAFANA_PORT=0
docker compose -p metricsd-load --profile observability up --build -d --wait
docker build -t metricsd-loadtest loadtest
mkdir -p results/loadtest
```

Одна команда проводит нагрузку, сверку и сохранение результатов:

```sh
docker run --rm --network metricsd-load_default --user "$(id -u):$(id -g)" \
  -v "$PWD/results/loadtest:/results" \
  -e BASE_URL=http://metricsd:8080 -e PROMETHEUS_URL=http://prometheus:9090 \
  -e LOAD_RESULTS_DIR=/results metricsd-loadtest
```

После проверки стенд можно остановить командой `docker compose -p metricsd-load --profile observability down`. При запуске с другой машины можно использовать установленные Node.js 24 и k6 2.4.0, задав `BASE_URL` и при необходимости `PROMETHEUS_URL`, затем выполнить `node loadtest/run.mjs`.

| Настройка | Значение по умолчанию | Назначение |
|---|---:|---|
| `LOAD_RATE` | 5 | Запусков пакета в секунду. |
| `LOAD_DURATION_SECONDS` | 6 | Длительность нагрузки в секундах. |
| `LOAD_BATCH_SIZE` | 10 | Измерений в пакете. |
| `LOAD_SERIES_COUNT` | 8 | Число рядов. При сверке запрашиваются и ряды без подтверждённых точек. |
| `LOAD_DISTRIBUTION` | `uniform` | `uniform` распределяет измерения по всем рядам. `hot` отправляет 9 из каждых 10 точек в ряд 0, остальные распределяет по другим рядам. |
| `LOAD_SEED` | 20261126 | Начальное число для воспроизводимой последовательности. |
| `LOAD_PREALLOCATED_VUS`, `LOAD_MAX_VUS` | 16, 64 | Начальное и предельное число виртуальных пользователей. |
| `LOAD_EVENT_START` | Текущее время UTC минус 15 секунд | Начальный момент событий в ISO 8601. Метки времени вычисляются из порядкового номера итерации и частоты. При повторном опыте убедитесь, что время укладывается в интервал приёма сервиса. |
| `LOAD_REVISION` | пусто | Идентификатор версии сервиса, который нужно сохранить в манифесте. |
| `LOAD_RESULTS_DIR` | `results/loadtest` | Папка результатов. |

При недоступном ответе, тайм-ауте или 503 результат фиксации считается неопределённым. По окончании измерения проверка отправляет тот же ID и исходные байты, сверенные по SHA-256. Успешные повторы учитываются при проверке окон. Метрики измеряемого прогона собраны до этих повторов. Неразрешённый исход делает проверку неполной. Обычный 429 фиксируется как отказ первоначальной попытки.

### Файлы прогона

Каждый запуск создаёт отдельную папку UUID. Новый UUID изолирует ключи пакетов и метку сервиса. Сохранённый в папке `workload.mjs` позволяет вызвать `makeBatch(manifest, iteration)` для точного восстановления пакета из журнала.

- `manifest.json`, `workload.mjs`, `k6-version.txt` содержат параметры, алгоритм генерации и версию k6.
- `attempts.jsonl` содержит номер итерации, ID пакета, SHA-256 тела, HTTP-код и результат каждой измеренной попытки. `reconciliation.jsonl` содержит отдельный журнал повторов.
- `k6.json.gz`, `k6-summary.json` и `k6-console.log` содержат исходные метрики, итог k6 и строки консоли. В отчёте зафиксированы номинальное число запланированных пакетов и фактические итерации. Фактические значения могут отличаться от произведения частоты на длительность на границе сценария.
- `metrics-before.prom`, `metrics-after-load.prom` сохраняют сырые снимки `/metrics`. При заданном `PROMETHEUS_URL` файл `prometheus.json` содержит временные ряды нагрузки с шагом 5 секунд.
- `report.json` содержит фактические ответы, число пропущенных итераций, итоги сверки и результат проверки. При несовпадении в него попадают примеры ожидаемых и полученных окон.

Проверка инструментов и микробенчмарк доменного алгоритма:

```sh
node --test loadtest/workload.test.mjs
go test ./internal/domain -run '^$' -bench '^BenchmarkAggregateBatch$' -benchmem -count=3
```
