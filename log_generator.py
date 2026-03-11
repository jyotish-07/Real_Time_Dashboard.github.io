"""
log_generator.py
Generates realistic fake security logs every second and sends them to Kafka.
"""

import json
import time
import random
from datetime import datetime
from faker import Faker
from kafka import KafkaProducer

fake = Faker()

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = ["localhost:9092"]
KAFKA_TOPIC = "security_logs"

# Event types and their probabilities
EVENT_TYPES = [
    ("login_success", 0.55),
    ("login_failed", 0.25),
    ("suspicious_ip", 0.10),
    ("port_scan", 0.05),
    ("brute_force", 0.05),
]

# Pre-defined suspicious IPs (simulates repeat attackers)
SUSPICIOUS_IPS = [
    "45.33.32.156",
    "192.241.235.165",
    "23.95.97.58",
    "104.236.246.175",
    "198.199.88.124",
]

# Internal company IP range
INTERNAL_IPS = [f"192.168.1.{i}" for i in range(1, 255)]


def pick_event_type():
    """Weighted random selection of event type."""
    types, weights = zip(*EVENT_TYPES)
    return random.choices(types, weights=weights, k=1)[0]


def generate_log_entry():
    """Generate a single realistic security log entry."""
    event_type = pick_event_type()

    # Pick IP based on event type
    if event_type in ("suspicious_ip", "brute_force", "port_scan"):
        ip = random.choice(SUSPICIOUS_IPS)
        country = fake.country()
        is_internal = False
    elif event_type == "login_failed":
        # Mix of internal and external failed logins
        if random.random() < 0.4:
            ip = random.choice(SUSPICIOUS_IPS)
            country = fake.country()
            is_internal = False
        else:
            ip = random.choice(INTERNAL_IPS)
            country = "Internal"
            is_internal = True
    else:
        ip = random.choice(INTERNAL_IPS)
        country = "Internal"
        is_internal = True

    return {
        "timestamp": datetime.utcnow().isoformat(),
        "ip_address": ip,
        "event_type": event_type,
        "username": fake.user_name(),
        "country": country,
        "is_internal": is_internal,
        "port": random.choice([22, 80, 443, 3389, 8080]) if event_type == "port_scan" else 443,
        "user_agent": fake.user_agent(),
        "session_id": fake.uuid4(),
        "severity": assign_severity(event_type),
    }


def assign_severity(event_type):
    """Map event type to severity level."""
    severity_map = {
        "login_success": "INFO",
        "login_failed": "WARNING",
        "suspicious_ip": "HIGH",
        "port_scan": "HIGH",
        "brute_force": "CRITICAL",
    }
    return severity_map.get(event_type, "INFO")


def create_producer():
    """Create and return a Kafka producer."""
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
        retries=3,
    )


def run_generator(logs_per_second=1, duration_seconds=None):
    """
    Run the log generator.

    Args:
        logs_per_second: How many log entries to emit per second.
        duration_seconds: How long to run. None = run forever.
    """
    producer = create_producer()
    print(f"[LOG GENERATOR] Connected to Kafka. Sending to topic: {KAFKA_TOPIC}")
    print(f"[LOG GENERATOR] Rate: {logs_per_second} log(s)/second\n")

    start_time = time.time()
    count = 0

    try:
        while True:
            for _ in range(logs_per_second):
                log = generate_log_entry()
                producer.send(
                    KAFKA_TOPIC,
                    key=log["ip_address"],
                    value=log,
                )
                print(f"  → [{log['severity']:8}] {log['timestamp']}  {log['ip_address']:18}  {log['event_type']}")
                count += 1

            producer.flush()

            if duration_seconds and (time.time() - start_time) >= duration_seconds:
                break

            time.sleep(1)

    except KeyboardInterrupt:
        print(f"\n[LOG GENERATOR] Stopped. Total logs sent: {count}")
    finally:
        producer.close()


if __name__ == "__main__":
    run_generator(logs_per_second=2)
