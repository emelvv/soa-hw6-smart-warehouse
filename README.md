# ДЗ 6 — event-driven управление складом (Kafka + Cassandra)

Решение задания курса «Сервис-ориентированные архитектуры»: [карточка ДЗ 6 в Т‑Образовании](https://edu.tbank.ru/my-activities/courses/stream/77fd6383-f401-44f4-9b06-e745d0b662fb/practice/c76d8a22-7532-4ebc-9138-73b132788597/overview). WMS публикует события, отдельный consumer строит запросные проекции в Cassandra. Доступны проверяемые сценарии, метрики и инструкции для защиты.

## Быстрый запуск

Нужны Docker и `docker-compose`. Для трёх узлов Cassandra вместе с Kafka и мониторингом выделите Docker VM **не менее 10–12 ГБ RAM**. Первый запуск скачивает образы и последовательно поднимает Cassandra; обычно это занимает несколько минут. Миграция CQL и конфигурация мониторинга входят в образы, поэтому стенд работает и в Colima с ограниченным доступом к папкам Mac.

```bash
docker-compose up --build -d
docker-compose ps
curl -i http://127.0.0.1:18086/health
docker-compose exec -T app python -m scripts.demo
```

Ожидается `HTTP/1.1 200 OK` и `"status": "ok"`, а демонстрация заканчивается `"status": "PASS"`. Если Cassandra ещё инициализируется, дождитесь `docker-compose ps`: все три узла должны быть healthy, `cassandra-init` — exited (0). `GET /health` возвращает `503`, если недоступны Kafka или Cassandra QUORUM.

Логи и данные:

```bash
docker-compose logs --tail=100 app
docker-compose exec -T cassandra-1 cqlsh -e 'SELECT * FROM warehouse.inventory_by_product LIMIT 10;'
docker-compose exec -T cassandra-1 cqlsh -e 'SELECT * FROM warehouse.inventory_by_product_zone LIMIT 10;'
docker-compose exec -T cassandra-1 cqlsh -e 'SELECT * FROM warehouse.inventory_by_zone LIMIT 10;'
docker-compose exec -T cassandra-1 cqlsh -e 'SELECT * FROM warehouse.event_history_by_product LIMIT 10;'
```

HTTP-API (локально): `GET /health`, `/inventory/products/{product_id}`, `/inventory/zones/{zone_id}`, `/inventory/history/{product_id}`, `/orders/{order_id}`, `/metrics`. OpenAPI: <http://127.0.0.1:18086/docs>. Prometheus: <http://127.0.0.1:9090>. Grafana: <http://127.0.0.1:3000/d/warehouse-events/warehouse-events> (анонимное чтение; admin / `warehouse-demo` для настройки).

## Поток данных

```mermaid
flowchart LR
    WMS[WMS producer] -->|Avro, key=product_id| K[Kafka warehouse-events]
    SR[Schema Registry] <-->|schema ID / compatibility| WMS
    K -->|consumer group warehouse-state-consumer| C[Warehouse projector]
    SR <-->|writer schema| C
    C -->|logged BATCH, QUORUM| DB[(Cassandra x3)]
    C -->|manual commit after Cassandra write| K
    C -->|invalid event + reason| D[Kafka warehouse-events-dlq]
    C -->|/metrics| P[Prometheus]
    K -->|committed and latest offsets| L[Kafka lag exporter]
    L -->|/metrics| P
    P --> G[Grafana]
```

Топик `warehouse-events` имеет 3 партиции. Для всех событий одного товара ключом служит `product_id`: порядок в пределах товара сохраняется даже при нескольких экземплярах consumer group. `warehouse-events-dlq` хранит исходное Avro-сообщение в base64, декодированный объект, код/причину ошибки, время, исходные partition и offset. После успешной публикации в DLQ consumer коммитит offset и продолжает работу. Если Cassandra или Kafka недоступны, offset остаётся незафиксированным и сообщение повторяется. Структурный лог каждого события содержит id, тип, partition и offset.

## События и правила склада

| Тип | Действие |
| --- | --- |
| `PRODUCT_RECEIVED` | Увеличивает `on_hand` в зоне и общий остаток. |
| `PRODUCT_SHIPPED` | Уменьшает только доступный (`on_hand - reserved`) остаток. |
| `PRODUCT_MOVED` | Переносит доступное количество между зонами, общий остаток неизменен. |
| `PRODUCT_RESERVED` | Увеличивает резерв, проверяя доступное количество. |
| `PRODUCT_RELEASED` | Снимает резерв; с `order_id` также закрывает однопозиционный заказ. |
| `INVENTORY_COUNTED` | Устанавливает доступный остаток зоны по результату пересчёта и сохраняет резерв. |
| `ORDER_CREATED` | Создаёт заказ в статусе `CREATED` и резервирует каждую позицию. |
| `ORDER_COMPLETED` | Списывает товары и резервы по позициям, переводит заказ в `COMPLETED`. |

Модель вычисляется чистой функцией [`app/domain.py`](app/domain.py). Для товара последовательные версии должны идти без пропусков (`1, 2, 3…`). `event_id` ищется в `processed_events_by_product` до применения: повтор после записи в Cassandra и до Kafka commit не меняет состояние. Событие с версией `<= last_version` и новым `event_id` фиксируется как `ignored_old`; пропуск версии уходит в DLQ с `VERSION_GAP`. Это не даёт позднему событию перезаписать более новое состояние. Порядок определяется версией источника, а `occurred_at` сохраняется для аудита; одного wall-clock времени для разрешения гонок недостаточно.

`ORDER_CREATED` принимает `items[]`: каждая позиция содержит `product_id`, `zone_id`, `quantity` и необязательную собственную `version`. Пример из `scripts.demo` резервирует два разных товара в одном заказе и затем отгружает оба. Для каждой позиции consumer проверяет её остаток и версию; все проекции обоих товаров и запись заказа попадают в **один logged BATCH**. Поля верхнего уровня совпадают с первой позицией и служат Kafka key/совместимым сокращением для однопозиционного заказа. При нескольких позициях указывайте версию каждой: отсутствие версии для второй и последующих позиций использует следующую локальную версию, что подходит только для одного consumer. В учебном Compose запущен один consumer-процесс. Масштабирование обработчиков для многопозиционных заказов потребует сериализации по заказу или отдельного координатора и политики разрешения конфликтов между товарными партициями.

## Данные Cassandra

Миграция [`cql/001_schema.cql`](cql/001_schema.cql) запускается автоматически сервисом `cassandra-init`. Keyspace: `NetworkTopologyStrategy`, `datacenter1: 3` (RF=3). Запись, чтение проекций и health — `QUORUM` (2 из 3 реплик): после отказа одного узла система остаётся работоспособной и не подтверждает запись, не достигшую большинства. Это дороже и медленнее, чем `ONE`, но чтение пересекается с успешно подтверждённой записью. Несколько HTTP-запросов к разным таблицам всё равно не образуют единого снимка.

| Таблица | Partition key / clustering key | Запрос и назначение |
| --- | --- | --- |
| `inventory_by_product_zone` | `(product_id)` / `zone_id` | Остаток товара в зоне, список зон товара. |
| `inventory_by_product` | `(product_id)` / — | Суммарный остаток и последняя версия товара. |
| `inventory_by_zone` | `(zone_id)` / `product_id` | Товары в конкретной зоне. |
| `event_history_by_product` | `(product_id)` / `processed_at DESC`, `event_id` | История и аудит, включая `supplier_id`. |
| `processed_events_by_product` | `(product_id)` / `event_id` | Идемпотентность повторной доставки. |
| `orders_by_id` | `(order_id)` / — | Состояние резерва заказа. |

Одно применённое событие записывает все затронутые денормализованные представления, историю и ключ дедупликации через **logged BATCH** (`BatchStatement`, `QUORUM`). Cassandra batch обеспечивает восстановление записи всех мутаций через batchlog, но **не даёт изоляцию между партициями**: параллельный читатель может временно увидеть разные версии. Решение опирается на последовательную обработку каждого `product_id` в Kafka и `QUORUM` для решений о наличии остатков. При больших объёмах историю и дедупликацию надо разбить на временные бакеты; здесь они оставлены по товару, чтобы показать модель запросов.

## Эволюция Avro

[`product_received_v1.avsc`](schemas/product_received_v1.avsc) описывает `warehouse.ProductReceived` без `supplier_id`. [`product_received_v2.avsc`](schemas/product_received_v2.avsc) добавляет `supplier_id: ["null", "string"]` с `default: null`. Обе версии автоматически регистрируются под одним subject `warehouse.ProductReceived` в Schema Registry с режимом `BACKWARD`, затем producer публикует обе версии в **один** топик `warehouse-events`. Consumer читает writer schema по ID из Confluent wire format, для V1 устанавливает `supplier_id = null`, для V2 сохраняет фактическое значение в истории.

Проверка регистрации:

```bash
curl -s http://127.0.0.1:8081/config/warehouse.ProductReceived
curl -s http://127.0.0.1:8081/subjects/warehouse.ProductReceived/versions
```

Чтобы изменить схему, добавьте только совместимое поле с default, проверьте compatibility через Schema Registry, зарегистрируйте новую версию и обновите producer. Старый consumer по writer schema продолжит читать V1/V2; удалять поля без анализа совместимости нельзя. Для остальных семи типов применяется отдельный Avro record `warehouse.WarehouseEvent`.

## Демонстрации критериев

`python -m scripts.demo` делает сквозную проверку: приём 100, резерв 30, перенос 20, отгрузка 10, заказ на 15 и его завершение (промежуточный итог: 75 на складе, 30 в резерве). Затем отдельно применяет снятие 10 из резерва и инвентаризацию, чтобы проверить все восемь типов событий. Отдельный заказ с двумя позициями резервирует и отгружает разные товары. Скрипт сверяет три проекции, заказы и историю; повторяет событие с тем же `event_id`; показывает поздний приём с временем `12:02` после отгрузки `12:05` (состояние остаётся 80); публикует V1 и V2 `ProductReceived`, проверяя `supplier_id`; отправляет отгрузку `-5` в DLQ и затем успешно применяет корректное событие. Скрипт завершается ошибкой при несовпадении любого результата.

Отказ одного узла Cassandra (сценарий: принять 200, остановить `cassandra-2`, отгрузить 50):

```bash
bash scripts/failover.sh
```

Скрипт проверяет чтение с `ONE`, `QUORUM` и `ALL` при остановленном узле и автоматически возвращает `cassandra-2`. При двух доступных репликах `ONE` и `QUORUM` работают, а `ALL` требует все три реплики и возвращает ошибку.

Проверка восстановления consumer после перезапуска (сообщение ждёт в Kafka, пока app выключен):

```bash
product_id="restart-$(date +%s)"
docker-compose stop app
docker-compose run --rm --no-deps app python -m scripts.produce PRODUCT_RECEIVED "$product_id" A 5 1
docker-compose start app
curl "http://127.0.0.1:18086/inventory/products/$product_id"
```

Повторяйте последний `curl`, пока `last_version` не станет `1`. Consumer читает незафиксированное сообщение после рестарта. Логи: `docker-compose logs --tail=100 app`.

### Проверка мониторинга и отставания

`/metrics` обработчика экспортирует `consumer_lag` по партициям, `events_processed_total{event_type,result}`, гистограмму `event_processing_duration_seconds` и `cassandra_write_errors_total`. Отдельный `lag-exporter` опрашивает Kafka и измеряет отставание, даже когда обработчик остановлен. Grafana использует этот ряд для панели lag и метрики обработчика для пропускной способности, ошибок записи и p95 длительности.

```bash
docker-compose stop app
docker-compose run --rm --no-deps app python -m scripts.lag_demo
```

Скрипт публикует 110 событий. В [Prometheus](http://127.0.0.1:9090) запрос `sum(consumer_lag{job="warehouse-lag"})` покажет накопившиеся события, а правило `WarehouseConsumerLagHigh` на [странице алертов](http://127.0.0.1:9090/alerts) сработает после двух минут выше 100. Затем восстановите обработку и проверьте, что отставание вернулось к нулю:

```bash
docker-compose start app
```

## Ограничения

Это локальный учебный стенд. В нём один Kafka broker (его отказ останавливает ingestion), без TLS и авторизации; Cassandra из трёх узлов демонстрирует отказоустойчивость хранилища. Producer отдаёт в Kafka только после `acks=all`; внешний WMS должен иметь свой durable outbox, если ему нужна атомарность собственной БД и публикации. Cassandra logged BATCH не заменяет транзакцию между Kafka и Cassandra, поэтому используется at-least-once обработка и `event_id` дедупликация. Дедупликация/версии предполагают, что события одного товара имеют одинаковый Kafka key. Для нескольких независимых источников нужен единый секвенсор версий или конфликтная политика. При реальной нагрузке широкие партиции истории и таблицы зоны надо бакетировать; при горизонтальном масштабировании consumer ограничен числом партиций.
