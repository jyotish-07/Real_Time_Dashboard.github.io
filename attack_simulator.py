"""
attack_simulator.py
Simulates realistic attack scenarios: brute force, port scans,
credential stuffing, and DDoS spikes — for testing the pipeline end-to-end.
"""

import json
import time
import random
import threading
from datetime import datetime
from faker import Faker
from kafka import KafkaProducer

fake = Faker()

KAFKA_BOOTSTRAP_SERVERS = ["localhost:9092"]
KAFKA_TOPIC = "security_logs"

ATTACKER_IPS = [
    "45.33.32.156",
    "192.241.235.165",
    "23.95.97.58",
    "104.236.246.175",
    "198.199.88.124",
]

TARGET_USERNAMES = ["admin", "root", "administrator", "user", "test", "guest"]


def make_producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
    )


def send_event(producer, event):
    producer.send(KAFKA_TOPIC, key=event["ip_address"], value=event)
    print(f"  [ATTACK SIM] {event['event_type']:20} from {event['ip_address']}")


# ─────────────────────────────────────────────────────────────
# Attack Scenarios
# ─────────────────────────────────────────────────────────────

def simulate_brute_force(producer, attacker_ip=None, attempts=20):
    """
    Rapid failed login attempts from one IP — classic brute force.
    Triggers the >5 failed logins in 1 minute alert rule.
    """
    ip = attacker_ip or random.choice(ATTACKER_IPS)
    username = random.choice(TARGET_USERNAMES)
    print(f"\n[SCENARIO] Brute Force: {attempts} attempts from {ip} targeting '{username}'")

    for i in range(attempts):
        event = {
            "timestamp": datetime.utcnow().isoformat(),
            "ip_address": ip,
            "event_type": "brute_force" if i > 5 else "login_failed",
            "username": username,
            "country": fake.country(),
            "is_internal": False,
            "port": 22,
            "user_agent": "Python-requests/2.28",
            "session_id": fake.uuid4(),
            "severity": "CRITICAL" if i > 5 else "WARNING",
        }
        send_event(producer, event)
        time.sleep(0.1)   # Fast — 10 attempts/second

    producer.flush()


def simulate_port_scan(producer, attacker_ip=None):
    """Sweep common ports from one IP."""
    ip = attacker_ip or random.choice(ATTACKER_IPS)
    ports = [21, 22, 23, 25, 53, 80, 110, 143, 443, 445, 3306, 3389, 5900, 8080, 8443]
    print(f"\n[SCENARIO] Port Scan: {len(ports)} ports from {ip}")

    for port in ports:
        event = {
            "timestamp": datetime.utcnow().isoformat(),
            "ip_address": ip,
            "event_type": "port_scan",
            "username": "unknown",
            "country": fake.country(),
            "is_internal": False,
            "port": port,
            "user_agent": "nmap/7.93",
            "session_id": fake.uuid4(),
            "severity": "HIGH",
        }
        send_event(producer, event)
        time.sleep(0.05)

    producer.flush()


def simulate_credential_stuffing(producer, num_ips=5, attempts_per_ip=8):
    """
    Many IPs each trying a few logins — distributed attack.
    Harder to detect by single-IP rules.
    """
    print(f"\n[SCENARIO] Credential Stuffing: {num_ips} IPs × {attempts_per_ip} attempts")
    ips = [fake.ipv4_public() for _ in range(num_ips)]

    def attack_from(ip):
        for _ in range(attempts_per_ip):
            event = {
                "timestamp": datetime.utcnow().isoformat(),
                "ip_address": ip,
                "event_type": "login_failed",
                "username": fake.user_name(),
                "country": fake.country(),
                "is_internal": False,
                "port": 443,
                "user_agent": fake.user_agent(),
                "session_id": fake.uuid4(),
                "severity": "WARNING",
            }
            send_event(producer, event)
            time.sleep(random.uniform(0.2, 0.8))

    threads = [threading.Thread(target=attack_from, args=(ip,)) for ip in ips]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    producer.flush()


def simulate_ddos_spike(producer, num_events=100):
    """Sudden traffic spike — potential DDoS."""
    ip = random.choice(ATTACKER_IPS)
    print(f"\n[SCENARIO] DDoS Spike: {num_events} events from {ip} in rapid succession")

    for _ in range(num_events):
        event = {
            "timestamp": datetime.utcnow().isoformat(),
            "ip_address": ip,
            "event_type": "suspicious_ip",
            "username": "anonymous",
            "country": fake.country(),
            "is_internal": False,
            "port": 80,
            "user_agent": fake.user_agent(),
            "session_id": fake.uuid4(),
            "severity": "HIGH",
        }
        send_event(producer, event)
        time.sleep(0.02)

    producer.flush()


# ─────────────────────────────────────────────────────────────
# Main runner
# ─────────────────────────────────────────────────────────────

def run_all_scenarios():
    producer = make_producer()
    print("=" * 60)
    print("  ATTACK SIMULATOR — Running all scenarios")
    print("=" * 60)

    simulate_brute_force(producer, attempts=15)
    time.sleep(2)

    simulate_port_scan(producer)
    time.sleep(2)

    simulate_credential_stuffing(producer, num_ips=4, attempts_per_ip=6)
    time.sleep(2)

    simulate_ddos_spike(producer, num_events=50)

    producer.close()
    print("\n[ATTACK SIM] All scenarios complete.")


if __name__ == "__main__":
    run_all_scenarios()
