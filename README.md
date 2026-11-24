# metric-aggregation

Сервис на Go для сбора времени ответа приложений. Клиент отправляет пакет измерений, а сервис группирует значения по ряду и минуте UTC. Для каждого окна клиент получает количество, сумму, минимум, максимум и среднее. Ряд задают имя метрики и метки `service` и `route`.

Реализовано ядро агрегации в [internal/domain](internal/domain). Оно группирует точки по ряду и минуте UTC, объединяет результаты нескольких пакетов и вычисляет среднее с точностью до тысячной миллисекунды. PostgreSQL появится в F03, HTTP-сервер — в F05.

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

## Контрольный пакет

Команды ниже создают входные данные уже сейчас. Для отправки и чтения потребуется работающий сервер на `http://localhost:8080`. Выполняйте блоки в одной оболочке из корня проекта. Используйте новый каталог на каждый прогон и отправляйте пакет в течение суток после генерации.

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

На чистом стенде первый объект должен содержать `count="2"`, `sum="60"`, `min=20`, `max=40`, `avg="30.000"`. Во втором окне одна точка и `avg="90.000"`. Поле `start` задаёт начало соответствующей минуты. Обе записи сохраняют значения после повтора. Для ряда без точек в заданном диапазоне ответ равен `[]`.

Сумма и количество передаются десятичными строками, чтобы JSON-клиенты могли точно прочитать большие целые. Среднее — десятичная строка с тремя знаками после точки, округлённая до ближайшей тысячной миллисекунды с округлением половины вверх. В спецификации приведены фиксированный пример двух окон, коды ошибок и правила повтора при перегрузке.
