# System Architecture

## Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                    DATA SOURCES (Phase 1)                       │
│                                                                 │
│  ┌─────────────────┐    ┌──────────────────────┐               │
│  │  log_generator  │    │  attack_simulator    │               │
│  │  (2 logs/sec)   │    │  (burst scenarios)   │               │
│  └────────┬────────┘    └──────────┬───────────┘               │
│           │                        │                            │
└───────────┼────────────────────────┼────────────────────────────┘
            │                        │
            ▼                        ▼
┌─────────────────────────────────────────────────────────────────┐
│                  KAFKA BROKER  (Phase 1)                        │
│                                                                 │
│   Topic: security_logs  (3 partitions)                          │
│   ┌────────────┐  ┌────────────┐  ┌────────────┐               │
│   │ partition0 │  │ partition1 │  │ partition2 │               │
│   └────────────┘  └────────────┘  └────────────┘               │
│                                                                 │
│   Key = ip_address  →  same IP always → same partition         │
└─────────────────────────────────────────────────────────────────┘
            │
            ▼
┌─────────────────────────────────────────────────────────────────┐
│              PROCESSING ENGINE  (Phase 2)                       │
│                                                                 │
│   ┌──────────────────────────────────────────────────────┐      │
│   │                  EventProcessor                      │      │
│   │                                                      │      │
│   │  1. Enrich  →  add derived fields (hour, weekday)    │      │
│   │  2. Detect  →  sliding window rules                  │      │
│   │               Rule 1: >5 failed logins / 60s → CRIT │      │
│   │               Rule 2: >30 events / 60s    → HIGH     │      │
│   │               Rule 3: known attack types  → HIGH     │      │
│   │  3. Store   →  Elasticsearch index                   │      │
│   │  4. Alert   →  AlertEngine (console/Slack/email)     │      │
│   └──────────────────────────────────────────────────────┘      │
│                                                                 │
└─────────────────────────┬───────────────────┬───────────────────┘
                          │                   │
                          ▼                   ▼
            ┌─────────────────────┐  ┌────────────────────┐
            │   Elasticsearch     │  │    Alert Engine    │
            │   (storage/search)  │  │  Console + file    │
            │   security-logs-*   │  │  Slack / email     │
            └──────────┬──────────┘  └────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────────────┐
│                  VISUALIZATION  (Phase 3)                       │
│                                                                 │
│   ┌───────────────────────────────────────────────────────┐     │
│   │                    Grafana                           │     │
│   │                                                       │     │
│   │  Panel 1: Failed Logins Over Time (time series)       │     │
│   │  Panel 2: Top Attacker IPs (bar chart)                │     │
│   │  Panel 3: Live Event Feed (logs panel)                │     │
│   │  Panel 4: Active Alerts Count (stat)                  │     │
│   │  Panel 5: Event Type Distribution (pie chart)         │     │
│   │  Panel 6: Attack Origins World Map (geomap)           │     │
│   │                                                       │     │
│   │  Refresh: every 5 seconds                             │     │
│   └───────────────────────────────────────────────────────┘     │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

## Data Flow (step by step)

```
1. log_generator.py
   └─ Generates 2 JSON log events per second
   └─ Sends to Kafka topic 'security_logs' with ip_address as key

2. Kafka Broker (localhost:9092)
   └─ Buffers messages across 3 partitions
   └─ Messages ordered within each partition by IP

3. consumer.py
   └─ Polls Kafka in a loop (max 50 records per poll, 1s timeout)
   └─ Deserializes JSON, forwards to EventProcessor.handle()

4. EventProcessor.handle()
   └─ enrich()  → adds processed_at, hour_of_day, day_of_week
   └─ apply_rules()
       ├─ Updates SlidingWindowCounter for this IP
       ├─ Evaluates Rule 1/2/3
       └─ Sets event['alert'] = True + event['alert_reason'] if triggered
   └─ es_client.index_event() → writes to Elasticsearch
   └─ alert_engine.dispatch() → if alert=True

5. Elasticsearch
   └─ Stores in daily index: security-logs-YYYY.MM.DD
   └─ Grafana queries via ES data source (HTTP API)

6. Grafana (localhost:3000)
   └─ Polls Elasticsearch every 5s
   └─ Renders all 6 dashboard panels in real time
```

## Port Map

| Service        | Default Port | Config File            |
|----------------|-------------|------------------------|
| Kafka          | 9092        | `server.properties`    |
| Zookeeper      | 2181        | `zookeeper.properties` |
| Elasticsearch  | 9200        | `elasticsearch.yml`    |
| Kibana         | 5601        | `kibana.yml`           |
| Grafana        | 3000        | `grafana.ini`          |

## Scaling Considerations

- **More throughput**: Increase `logs_per_second` in `log_generator.py`
- **More consumers**: Run multiple instances of `event_processor.py` in the same consumer group — Kafka distributes partitions automatically
- **Higher availability**: Set `replication_factor=3` in Kafka topic and run 3 brokers
- **Production storage**: Switch to a managed Elasticsearch cluster (Elastic Cloud, AWS OpenSearch)
