"""
producer.py
Kafka producer wrapper — configures topics and exposes a clean send interface.
Import this instead of creating raw KafkaProducer instances everywhere.
"""

import json
import logging
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

logging.basicConfig(level=logging.INFO, format="%(asctime)s [PRODUCER] %(message)s")
log = logging.getLogger(__name__)

# ─── Configuration ────────────────────────────────────────────
BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC_NAME        = "security_logs"
TOPIC_PARTITIONS  = 3      # Parallelism for consumers
TOPIC_REPLICATION = 1      # 1 = single-broker dev setup


# ─── Topic Management ─────────────────────────────────────────

def ensure_topic_exists():
    """Create the Kafka topic if it doesn't already exist."""
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS)
    topic = NewTopic(
        name=TOPIC_NAME,
        num_partitions=TOPIC_PARTITIONS,
        replication_factor=TOPIC_REPLICATION,
    )
    try:
        admin.create_topics([topic])
        log.info(f"Topic '{TOPIC_NAME}' created ({TOPIC_PARTITIONS} partitions).")
    except TopicAlreadyExistsError:
        log.info(f"Topic '{TOPIC_NAME}' already exists — skipping creation.")
    finally:
        admin.close()


# ─── Producer Factory ─────────────────────────────────────────

def build_producer(
    bootstrap_servers=None,
    compression="gzip",
    batch_size_bytes=16384,
    linger_ms=10,
):
    """
    Build a configured KafkaProducer.

    Args:
        bootstrap_servers: List of broker addresses.
        compression:       Compression type ('gzip', 'snappy', 'lz4', or None).
        batch_size_bytes:  Max bytes per batch before flushing.
        linger_ms:         Wait time (ms) to fill a batch before sending.

    Returns:
        KafkaProducer instance.
    """
    servers = bootstrap_servers or BOOTSTRAP_SERVERS

    producer = KafkaProducer(
        bootstrap_servers=servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",                     # Wait for all replicas to ack
        retries=5,
        compression_type=compression,
        batch_size=batch_size_bytes,
        linger_ms=linger_ms,
        max_block_ms=10_000,            # Raise after 10s if broker unavailable
    )

    log.info(f"Producer connected to {servers}")
    return producer


# ─── Send Helper ──────────────────────────────────────────────

def send_log(producer, log_entry: dict, topic=TOPIC_NAME):
    """
    Send a single log entry to Kafka.

    The IP address is used as the message key so that events from the
    same IP always land on the same partition (ordered processing).

    Args:
        producer:  KafkaProducer instance.
        log_entry: Dict with at least an 'ip_address' key.
        topic:     Target Kafka topic name.

    Returns:
        RecordMetadata future.
    """
    key = log_entry.get("ip_address", "unknown")
    future = producer.send(topic, key=key, value=log_entry)

    # Optional: attach callbacks for async monitoring
    future.add_callback(_on_send_success)
    future.add_errback(_on_send_error)

    return future


def _on_send_success(metadata):
    log.debug(
        f"Delivered → topic={metadata.topic} "
        f"partition={metadata.partition} offset={metadata.offset}"
    )


def _on_send_error(exc):
    log.error(f"Kafka send error: {exc}")


# ─── CLI Test ─────────────────────────────────────────────────

if __name__ == "__main__":
    import time
    from datetime import datetime

    ensure_topic_exists()
    producer = build_producer()

    test_event = {
        "timestamp": datetime.utcnow().isoformat(),
        "ip_address": "45.33.32.156",
        "event_type": "login_failed",
        "username": "admin",
        "country": "Russia",
        "is_internal": False,
        "port": 22,
        "user_agent": "curl/7.88",
        "session_id": "test-session-001",
        "severity": "WARNING",
    }

    log.info("Sending test event...")
    send_log(producer, test_event)
    producer.flush()
    log.info("Test event delivered. ✓")
    producer.close()
