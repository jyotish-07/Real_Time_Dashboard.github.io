"""
consumer.py
Kafka consumer — reads security_logs topic, deserializes JSON,
and forwards each event to the processing engine.
"""

import json
import logging
import signal
import sys
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [CONSUMER] %(levelname)s %(message)s",
)
log = logging.getLogger(__name__)

# ─── Configuration ────────────────────────────────────────────
BOOTSTRAP_SERVERS  = ["localhost:9092"]
TOPIC_NAME         = "security_logs"
CONSUMER_GROUP     = "security-dashboard-group"
AUTO_OFFSET_RESET  = "latest"   # 'earliest' to replay all history
MAX_POLL_RECORDS   = 50         # Batch size per poll loop


def build_consumer(
    topics=None,
    group_id=CONSUMER_GROUP,
    bootstrap_servers=None,
    auto_offset_reset=AUTO_OFFSET_RESET,
):
    """
    Create a configured KafkaConsumer subscribed to one or more topics.

    Args:
        topics:             List of topic names (defaults to [TOPIC_NAME]).
        group_id:           Consumer group ID for offset tracking.
        bootstrap_servers:  List of broker addresses.
        auto_offset_reset:  Where to start if no offset exists.

    Returns:
        KafkaConsumer instance.
    """
    servers = bootstrap_servers or BOOTSTRAP_SERVERS
    subscribe_to = topics or [TOPIC_NAME]

    try:
        consumer = KafkaConsumer(
            *subscribe_to,
            bootstrap_servers=servers,
            group_id=group_id,
            auto_offset_reset=auto_offset_reset,
            enable_auto_commit=True,
            auto_commit_interval_ms=1000,
            max_poll_records=MAX_POLL_RECORDS,
            value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
            key_deserializer=lambda raw: raw.decode("utf-8") if raw else None,
            session_timeout_ms=30_000,
            heartbeat_interval_ms=10_000,
        )
        log.info(f"Consumer joined group '{group_id}', subscribed to {subscribe_to}")
        return consumer

    except NoBrokersAvailable:
        log.error("No Kafka brokers available. Is Kafka running?")
        sys.exit(1)


# ─── Main Poll Loop ───────────────────────────────────────────

def run_consumer(on_message_fn):
    """
    Run the consumer loop indefinitely.

    Args:
        on_message_fn: Callable that receives a single deserialized log dict.
                       Signature: on_message_fn(log_entry: dict) -> None
    """
    consumer = build_consumer()
    running = True

    # Graceful shutdown on Ctrl-C / SIGTERM
    def shutdown(sig, frame):
        nonlocal running
        log.info("Shutdown signal received — closing consumer...")
        running = False

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    log.info("Consumer started. Waiting for messages...")

    try:
        while running:
            records = consumer.poll(timeout_ms=1000)

            for tp, messages in records.items():
                for msg in messages:
                    try:
                        log_entry = msg.value

                        log.debug(
                            f"partition={msg.partition} offset={msg.offset} "
                            f"key={msg.key} event={log_entry.get('event_type')}"
                        )

                        on_message_fn(log_entry)

                    except Exception as exc:
                        log.error(f"Error processing message: {exc}", exc_info=True)

    finally:
        consumer.close()
        log.info("Consumer closed.")


# ─── Default handler (used when running this file directly) ───

def _default_handler(log_entry: dict):
    severity = log_entry.get("severity", "INFO")
    event    = log_entry.get("event_type", "unknown")
    ip       = log_entry.get("ip_address", "?")
    ts       = log_entry.get("timestamp", "")

    print(f"  [{severity:8}] {ts}  {ip:18}  {event}")


if __name__ == "__main__":
    log.info("Running consumer with default print handler...")
    run_consumer(_default_handler)
