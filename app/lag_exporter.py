"""Export Kafka group lag without joining the warehouse consumer group."""

import logging

import uvicorn
from confluent_kafka import ConsumerGroupTopicPartitions, KafkaError, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec
from fastapi import FastAPI, Response
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Gauge, generate_latest

from app import config


log = logging.getLogger(__name__)
api = FastAPI(title="Warehouse Kafka lag exporter")
admin = AdminClient({"bootstrap.servers": config.KAFKA_BOOTSTRAP})
REQUEST_TIMEOUT = 1.5


def partition_lag() -> dict[int, int]:
    topic = config.KAFKA_TOPIC
    metadata = admin.list_topics(topic, timeout=REQUEST_TIMEOUT).topics[topic]
    if metadata.error:
        raise KafkaException(metadata.error)
    partitions = [TopicPartition(topic, pid) for pid in metadata.partitions]
    if not partitions:
        raise RuntimeError(f"No partitions found for {topic}")

    committed = admin.list_consumer_group_offsets(
        [ConsumerGroupTopicPartitions(config.KAFKA_GROUP, partitions)],
        request_timeout=REQUEST_TIMEOUT,
    )[config.KAFKA_GROUP]
    first = admin.list_offsets(
        {partition: OffsetSpec.earliest() for partition in partitions},
        request_timeout=REQUEST_TIMEOUT,
    )
    last = admin.list_offsets(
        {partition: OffsetSpec.latest() for partition in partitions},
        request_timeout=REQUEST_TIMEOUT,
    )

    committed_offsets = {}
    try:
        group_partitions = committed.result(timeout=2).topic_partitions
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.GROUP_ID_NOT_FOUND:
            raise
        group_partitions = []
    for partition in group_partitions:
        if partition.error:
            raise KafkaException(partition.error)
        committed_offsets[partition.partition] = partition.offset

    lag = {}
    for partition in partitions:
        earliest = first[partition].result(timeout=2).offset
        latest = last[partition].result(timeout=2).offset
        cursor = max(earliest, committed_offsets.get(partition.partition, earliest))
        lag[partition.partition] = max(0, latest - cursor)
    return lag


@api.get("/metrics")
def metrics():
    try:
        lag = partition_lag()
    except (KafkaException, KeyError, RuntimeError, TimeoutError):
        log.warning("Kafka lag sample failed", exc_info=True)
        return Response("Kafka lag unavailable\n", status_code=503)
    registry = CollectorRegistry()
    metric = Gauge(
        "consumer_lag", "Unconsumed records per Kafka partition",
        ["topic", "partition"], registry=registry,
    )
    for partition, value in lag.items():
        metric.labels(config.KAFKA_TOPIC, str(partition)).set(value)
    return Response(generate_latest(registry), media_type=CONTENT_TYPE_LATEST)


if __name__ == "__main__":
    uvicorn.run(api, host="0.0.0.0", port=8080, access_log=False)
