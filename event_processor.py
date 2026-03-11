"""
event_processor.py
Consumes events from Kafka, enriches them, applies detection logic,
and writes results to Elasticsearch.
"""

import logging
from collections import defaultdict, deque
from datetime import datetime, timedelta

from kafka_stream.consumer import run_consumer
from processing_engine.alert_engine import AlertEngine
from database.elastic_config import ElasticsearchClient

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [PROCESSOR] %(levelname)s %(message)s",
)
log = logging.getLogger(__name__)


# ─── In-Memory State ──────────────────────────────────────────
# Tracks recent events per IP for sliding-window detection.
# For production: replace with Redis for multi-process safety.

class SlidingWindowCounter:
    """Track event timestamps per key within a rolling time window."""

    def __init__(self, window_seconds=60):
        self.window = timedelta(seconds=window_seconds)
        self._store: dict[str, deque] = defaultdict(deque)

    def record(self, key: str, ts: datetime = None):
        ts = ts or datetime.utcnow()
        self._store[key].append(ts)
        self._prune(key, ts)

    def count(self, key: str) -> int:
        self._prune(key, datetime.utcnow())
        return len(self._store[key])

    def _prune(self, key: str, now: datetime):
        cutoff = now - self.window
        dq = self._store[key]
        while dq and dq[0] < cutoff:
            dq.popleft()


# ─── Processor ────────────────────────────────────────────────

class EventProcessor:
    def __init__(self):
        self.alert_engine  = AlertEngine()
        self.es_client     = ElasticsearchClient()

        # Sliding windows (60-second)
        self.failed_logins = SlidingWindowCounter(window_seconds=60)
        self.all_events    = SlidingWindowCounter(window_seconds=60)

        # Cumulative counters (reset on restart)
        self.stats = defaultdict(int)

    # ── Enrichment ───────────────────────────────────────────

    def enrich(self, event: dict) -> dict:
        """Add derived fields to the raw event."""
        ts_str = event.get("timestamp")
        try:
            ts = datetime.fromisoformat(ts_str)
        except (ValueError, TypeError):
            ts = datetime.utcnow()

        event["processed_at"] = datetime.utcnow().isoformat()
        event["hour_of_day"]  = ts.hour
        event["day_of_week"]  = ts.strftime("%A")
        event["alert"]        = False       # Will be set by alert engine
        event["alert_reason"] = None

        return event

    # ── Detection Rules ──────────────────────────────────────

    def apply_rules(self, event: dict) -> dict:
        """Run all detection rules against the event. Mutates event in place."""
        ip         = event.get("ip_address", "")
        event_type = event.get("event_type", "")
        ts         = datetime.fromisoformat(event.get("timestamp", datetime.utcnow().isoformat()))

        # Track sliding window counts
        self.all_events.record(ip, ts)

        if event_type in ("login_failed", "brute_force"):
            self.failed_logins.record(ip, ts)

        failed_count = self.failed_logins.count(ip)
        total_count  = self.all_events.count(ip)

        # ── Rule 1: Brute Force ──────────────────────────────
        # > 5 failed logins from same IP within 60 seconds
        if failed_count > 5:
            event["alert"]        = True
            event["alert_reason"] = (
                f"Brute force detected: {failed_count} failed logins "
                f"in 60s from {ip}"
            )
            event["severity"] = "CRITICAL"

        # ── Rule 2: High-Volume Traffic ──────────────────────
        # > 30 events from same IP within 60 seconds
        elif total_count > 30:
            event["alert"]        = True
            event["alert_reason"] = (
                f"Traffic spike: {total_count} events in 60s from {ip}"
            )
            event["severity"] = "HIGH"

        # ── Rule 3: Known Attack Event Types ─────────────────
        elif event_type in ("brute_force", "port_scan", "suspicious_ip"):
            event["alert"]        = True
            event["alert_reason"] = f"Suspicious activity type: {event_type} from {ip}"

        return event

    # ── Main Handler ─────────────────────────────────────────

    def handle(self, raw_event: dict):
        """Full pipeline for one event: enrich → detect → store → alert."""

        event = self.enrich(raw_event)
        event = self.apply_rules(event)

        # Persist to Elasticsearch
        self.es_client.index_event(event)

        # Update stats
        self.stats["total"] += 1
        self.stats[event["event_type"]] += 1
        if event["alert"]:
            self.stats["alerts"] += 1

        # Trigger alert notification
        if event["alert"]:
            self.alert_engine.dispatch(event)

        # Progress logging every 100 events
        if self.stats["total"] % 100 == 0:
            log.info(
                f"Processed {self.stats['total']} events | "
                f"Alerts: {self.stats['alerts']} | "
                f"Failed logins: {self.stats.get('login_failed', 0)}"
            )


# ─── Entry Point ──────────────────────────────────────────────

def main():
    processor = EventProcessor()
    log.info("Event processor starting...")
    run_consumer(processor.handle)


if __name__ == "__main__":
    main()
