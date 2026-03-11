"""
elastic_config.py
Elasticsearch client setup, index template creation, and document indexing.
Works with Elasticsearch 8.x (adjust for 7.x if needed).
"""

import logging
from datetime import datetime

from elasticsearch import Elasticsearch, helpers
from elasticsearch.exceptions import ConnectionError, TransportError

log = logging.getLogger(__name__)

# ─── Connection ───────────────────────────────────────────────
ES_HOST       = "http://localhost:9200"
ES_USERNAME   = "elastic"
ES_PASSWORD   = "changeme"          # Set via env var in production
INDEX_PREFIX  = "security-logs"     # Daily indices: security-logs-2024.01.15


# ─── Index Mapping ────────────────────────────────────────────
# Defines how Elasticsearch stores and indexes each field.

INDEX_MAPPING = {
    "mappings": {
        "properties": {
            "timestamp":     {"type": "date"},
            "processed_at":  {"type": "date"},
            "ip_address":    {"type": "ip"},
            "event_type":    {"type": "keyword"},
            "username":      {"type": "keyword"},
            "country":       {"type": "keyword"},
            "is_internal":   {"type": "boolean"},
            "port":          {"type": "integer"},
            "user_agent":    {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}},
            "session_id":    {"type": "keyword"},
            "severity":      {"type": "keyword"},
            "alert":         {"type": "boolean"},
            "alert_reason":  {"type": "text"},
            "hour_of_day":   {"type": "byte"},
            "day_of_week":   {"type": "keyword"},
        }
    },
    "settings": {
        "number_of_shards":   1,
        "number_of_replicas": 0,       # 0 for single-node dev
        "refresh_interval":   "1s",    # Near-real-time search
    },
}

# Index Lifecycle Policy name (configure in Kibana / ILM API)
ILM_POLICY_NAME = "security-logs-policy"


class ElasticsearchClient:
    """
    Thin wrapper around the official Elasticsearch client.
    Handles connection, index creation, and document indexing.
    """

    def __init__(self, host=ES_HOST, username=ES_USERNAME, password=ES_PASSWORD):
        self.client = Elasticsearch(
            host,
            basic_auth=(username, password),
            verify_certs=False,         # Set True in production with proper certs
            request_timeout=30,
        )
        self._ensure_index_template()

    # ── Index Management ──────────────────────────────────────

    def _today_index(self) -> str:
        """Return today's index name: security-logs-YYYY.MM.DD"""
        return f"{INDEX_PREFIX}-{datetime.utcnow().strftime('%Y.%m.%d')}"

    def _ensure_index_template(self):
        """Create an index template so new daily indices get the right mapping."""
        template_name = f"{INDEX_PREFIX}-template"

        try:
            exists = self.client.indices.exists_index_template(name=template_name)
            if not exists:
                self.client.indices.put_index_template(
                    name=template_name,
                    body={
                        "index_patterns": [f"{INDEX_PREFIX}-*"],
                        "template": INDEX_MAPPING,
                        "priority": 100,
                    },
                )
                log.info(f"Index template '{template_name}' created.")
            else:
                log.debug(f"Index template '{template_name}' already exists.")
        except (ConnectionError, TransportError) as e:
            log.warning(f"Elasticsearch not available — events will be lost: {e}")

    # ── Indexing ──────────────────────────────────────────────

    def index_event(self, event: dict):
        """
        Index a single security event document.

        Args:
            event: Enriched event dict from EventProcessor.
        """
        index = self._today_index()
        try:
            self.client.index(index=index, document=event)
        except (ConnectionError, TransportError) as e:
            log.error(f"Failed to index event to ES: {e}")

    def bulk_index(self, events: list[dict]):
        """
        Bulk-index a list of events (more efficient for high volumes).

        Args:
            events: List of enriched event dicts.
        """
        index = self._today_index()
        actions = [{"_index": index, "_source": e} for e in events]

        try:
            success, errors = helpers.bulk(self.client, actions, raise_on_error=False)
            if errors:
                log.warning(f"Bulk index: {len(errors)} failures out of {len(actions)}")
            return success
        except (ConnectionError, TransportError) as e:
            log.error(f"Bulk index failed: {e}")
            return 0

    # ── Query Helpers ─────────────────────────────────────────

    def get_recent_alerts(self, minutes=5, size=50) -> list[dict]:
        """Fetch recent alert events from the last N minutes."""
        query = {
            "query": {
                "bool": {
                    "must": [
                        {"term":  {"alert": True}},
                        {"range": {"timestamp": {"gte": f"now-{minutes}m", "lte": "now"}}},
                    ]
                }
            },
            "sort": [{"timestamp": {"order": "desc"}}],
            "size": size,
        }
        try:
            resp = self.client.search(index=f"{INDEX_PREFIX}-*", body=query)
            return [hit["_source"] for hit in resp["hits"]["hits"]]
        except (ConnectionError, TransportError) as e:
            log.error(f"Query failed: {e}")
            return []

    def get_top_attacker_ips(self, hours=1, top_n=10) -> list[dict]:
        """Aggregate top IPs by event count over the last N hours."""
        query = {
            "query": {
                "range": {"timestamp": {"gte": f"now-{hours}h"}}
            },
            "aggs": {
                "top_ips": {
                    "terms": {"field": "ip_address", "size": top_n}
                }
            },
            "size": 0,
        }
        try:
            resp = self.client.search(index=f"{INDEX_PREFIX}-*", body=query)
            buckets = resp["aggregations"]["top_ips"]["buckets"]
            return [{"ip": b["key"], "count": b["doc_count"]} for b in buckets]
        except (ConnectionError, TransportError) as e:
            log.error(f"Aggregation failed: {e}")
            return []

    def health_check(self) -> bool:
        """Return True if Elasticsearch cluster is reachable."""
        try:
            return self.client.ping()
        except Exception:
            return False


# ─── CLI test ─────────────────────────────────────────────────
if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    es = ElasticsearchClient()

    if es.health_check():
        log.info("Elasticsearch connection: OK ✓")
        test_doc = {
            "timestamp":    datetime.utcnow().isoformat(),
            "processed_at": datetime.utcnow().isoformat(),
            "ip_address":   "45.33.32.156",
            "event_type":   "login_failed",
            "username":     "admin",
            "country":      "Russia",
            "is_internal":  False,
            "port":         22,
            "user_agent":   "test",
            "session_id":   "test-001",
            "severity":     "WARNING",
            "alert":        False,
            "alert_reason": None,
            "hour_of_day":  10,
            "day_of_week":  "Monday",
        }
        es.index_event(test_doc)
        log.info("Test document indexed. ✓")
    else:
        log.error("Cannot reach Elasticsearch. Is it running?")
