"""Warehouse projector, health/read API and Prometheus metrics."""

import base64
import json
import threading
import time
from datetime import datetime, timezone

import uvicorn
import requests
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from fastapi import FastAPI, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

from app import config
from app.domain import RejectedEvent, validate
from app.registry import Registry
from app.repository import WarehouseRepository


events_processed = Counter(
    "events_processed_total", "Processed warehouse events", ["event_type", "result"]
)
consumer_lag = Gauge(
    "consumer_lag", "Unconsumed records per Kafka partition", ["topic", "partition"]
)
processing_duration = Histogram(
    "event_processing_duration_seconds", "Time to validate and project an event",
    ["event_type"], buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10),
)
cassandra_write_errors = Counter(
    "cassandra_write_errors_total", "Cassandra write failures; offset was not committed"
)
dlq_events = Counter("dlq_events_total", "Events published to DLQ", ["code"])


class Runtime:
    repo: WarehouseRepository | None = None
    admin: AdminClient | None = None


runtime = Runtime()
api = FastAPI(title="Warehouse event projector", version="1.0.0")


def log(**values):
    print(json.dumps({"at": datetime.now(timezone.utc).isoformat(), **values}, ensure_ascii=False), flush=True)


@api.get("/health")
def health():
    try:
        kafka_ok = runtime.admin is not None and runtime.admin.list_topics(timeout=2) is not None
    except Exception:
        kafka_ok = False
    cassandra_ok = runtime.repo is not None and runtime.repo.healthy()
    if not kafka_ok or not cassandra_ok:
        return Response(
            json.dumps({"kafka": kafka_ok, "cassandra": cassandra_ok}),
            status_code=503, media_type="application/json",
        )
    return {"status": "ok", "kafka": True, "cassandra": True}


@api.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


def require_repo() -> WarehouseRepository:
    if runtime.repo is None:
        raise HTTPException(503, "Cassandra is not connected")
    return runtime.repo


@api.get("/inventory/products/{product_id}")
def product_state(product_id: str):
    return require_repo().product_state(product_id)


@api.get("/inventory/zones/{zone_id}")
def zone_state(zone_id: str):
    return {"zone_id": zone_id, "products": require_repo().zone_state(zone_id)}


@api.get("/inventory/history/{product_id}")
def history(product_id: str):
    return {"product_id": product_id, "events": require_repo().history(product_id)}


@api.get("/orders/{order_id}")
def order_state(order_id: str):
    data = require_repo().order_state(order_id)
    if data is None:
        raise HTTPException(404, "order not found")
    return data


def create_topics(admin: AdminClient):
    requested = [
        NewTopic(config.KAFKA_TOPIC, num_partitions=3, replication_factor=1),
        NewTopic(config.KAFKA_DLQ_TOPIC, num_partitions=3, replication_factor=1),
    ]
    results = admin.create_topics(requested)
    for name, future in results.items():
        try:
            future.result(timeout=30)
            log(action="topic_created", topic=name)
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise


def refresh_lag(consumer: Consumer):
    for partition in consumer.assignment():
        try:
            committed = consumer.committed([partition], timeout=2)[0].offset
            # Negative offsets mean this partition has no committed position.
            # The first readable offset is the low watermark.
            low, high = consumer.get_watermark_offsets(partition, timeout=1)
            position = low if committed < 0 else committed
            consumer_lag.labels(partition.topic, str(partition.partition)).set(max(0, high - position))
        except Exception:
            pass


def publish_dlq(producer: Producer, msg, original_event: dict | None, code: str, reason: str):
    payload = {
        "original_event": original_event,
        "original_payload_base64": base64.b64encode(msg.value() or b"").decode("ascii"),
        "reason": reason,
        "code": code,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "source_topic": msg.topic(),
        "source_partition": msg.partition(),
        "source_offset": msg.offset(),
    }
    errors = []
    producer.produce(
        config.KAFKA_DLQ_TOPIC,
        key=(original_event or {}).get("product_id", "unknown").encode("utf-8"),
        value=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        on_delivery=lambda err, _msg: errors.append(str(err)) if err else None,
    )
    if producer.flush(10) or errors:
        raise RuntimeError(f"DLQ delivery failed: {errors}")
    dlq_events.labels(code).inc()


def run_consumer():
    while True:
        consumer = None
        repo = None
        try:
            admin = AdminClient({"bootstrap.servers": config.KAFKA_BOOTSTRAP})
            admin.list_topics(timeout=10)
            create_topics(admin)
            registry = Registry(config.SCHEMA_REGISTRY_URL)
            schema_ids = registry.register_all()
            repo = WarehouseRepository(config.CASSANDRA_HOSTS)
            consumer = Consumer({
                "bootstrap.servers": config.KAFKA_BOOTSTRAP,
                "group.id": config.KAFKA_GROUP,
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
                "enable.partition.eof": False,
            })
            producer = Producer({
                "bootstrap.servers": config.KAFKA_BOOTSTRAP,
                "enable.idempotence": True,
                "acks": "all",
            })
            consumer.subscribe([config.KAFKA_TOPIC])
            runtime.admin = admin
            runtime.repo = repo
            log(action="consumer_ready", group=config.KAFKA_GROUP, schema_ids=schema_ids)
            last_lag_refresh = 0.0
            while True:
                msg = consumer.poll(1)
                if time.monotonic() - last_lag_refresh >= 5:
                    refresh_lag(consumer)
                    last_lag_refresh = time.monotonic()
                if msg is None:
                    continue
                if msg.error():
                    log(action="kafka_poll_error", error=str(msg.error()))
                    continue
                started = time.monotonic()
                event = None
                kind = "unreadable"
                try:
                    try:
                        event = registry.decode(msg.value())
                    except requests.RequestException:
                        # Schema Registry outage is transient: retain offset.
                        raise
                    except Exception as exc:
                        # Corrupt Avro, missing schema ID and registry decode
                        # errors are poison records, not Cassandra retries.
                        publish_dlq(producer, msg, None, "DECODE_ERROR", str(exc))
                        consumer.commit(message=msg, asynchronous=False)
                        events_processed.labels(kind, "dlq").inc()
                        log(
                            event_id=None, event_type=kind, result="dlq",
                            code="DECODE_ERROR", reason=str(exc),
                            partition=msg.partition(), offset=msg.offset(),
                        )
                        continue
                    kind = str(event.get("event_type", "unknown"))
                    validate(event)
                    if msg.key() != event["product_id"].encode("utf-8"):
                        raise RejectedEvent("BAD_KAFKA_KEY", "Kafka key must equal product_id")
                    try:
                        result = repo.apply(event)
                    except RejectedEvent:
                        raise
                    except Exception:
                        cassandra_write_errors.inc()
                        raise
                    # A crash between this write and commit is safe: event_id dedupe
                    # makes replay idempotent on consumer restart.
                    consumer.commit(message=msg, asynchronous=False)
                    events_processed.labels(kind, result).inc()
                    log(
                        event_id=event["event_id"], event_type=kind, result=result,
                        partition=msg.partition(), offset=msg.offset(),
                    )
                except RejectedEvent as exc:
                    publish_dlq(producer, msg, event, exc.code, str(exc))
                    consumer.commit(message=msg, asynchronous=False)
                    events_processed.labels(kind, "dlq").inc()
                    log(
                        event_id=(event or {}).get("event_id"), event_type=kind,
                        result="dlq", code=exc.code, reason=str(exc),
                        partition=msg.partition(), offset=msg.offset(),
                    )
                except Exception as exc:
                    # Cassandra/Kafka errors leave this offset uncommitted. Seek back
                    # rather than processing later records for the same product.
                    log(
                        event_id=(event or {}).get("event_id"), event_type=kind,
                        result="retry", error=str(exc), partition=msg.partition(), offset=msg.offset(),
                    )
                    consumer.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))
                    time.sleep(2)
                finally:
                    processing_duration.labels(kind).observe(time.monotonic() - started)
        except Exception as exc:
            runtime.repo = None
            runtime.admin = None
            log(action="consumer_start_failed", error=str(exc))
            time.sleep(3)
        finally:
            if consumer is not None:
                consumer.close()
            if repo is not None:
                repo.close()


def main():
    threading.Thread(target=run_consumer, name="warehouse-consumer", daemon=True).start()
    uvicorn.run(api, host="0.0.0.0", port=8080, access_log=False)


if __name__ == "__main__":
    main()
