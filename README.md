# Real-Time Security Dashboard

A full-stack streaming pipeline that generates fake security logs, detects threats in real time using Kafka, and visualizes attacks on a live Grafana dashboard.

---

## Architecture

```
Log Generator → Kafka → Event Processor → Elasticsearch → Grafana
                                       ↓
                                  Alert Engine
                             (console / Slack / email)
```

See [docs/architecture.md](docs/architecture.md) for the full system diagram.

---

## Quick Start

### 1. Install system dependencies

```bash
# Java (required for Kafka)
sudo apt install default-jdk -y

# Python packages
pip install -r requirements.txt

# Elasticsearch (follow official docs for your OS)
# https://www.elastic.co/guide/en/elasticsearch/reference/current/install-elasticsearch.html

# Grafana
# https://grafana.com/docs/grafana/latest/setup-grafana/installation/debian/
```

### 2. Start Kafka

```bash
chmod +x scripts/start_kafka.sh
./scripts/start_kafka.sh
```

### 3. Start the full pipeline

```bash
chmod +x scripts/start_pipeline.sh
./scripts/start_pipeline.sh
```

This opens a tmux session with 4 windows:
- `generator` — live log stream
- `processor` — Kafka consumer + alert engine
- `attacker` — attack scenario simulator (press Enter to trigger)
- `monitor` — raw Kafka output

### 4. Set up Grafana

Follow [dashboard/grafana_setup.md](dashboard/grafana_setup.md) to add the Elasticsearch data source and import the dashboard.

---

## Project Structure

```
real-time-security-dashboard/
│
├── data_generator/
│   ├── log_generator.py      # Generates 2 realistic logs/sec → Kafka
│   └── attack_simulator.py   # Simulates brute force, port scan, DDoS
│
├── kafka_stream/
│   ├── producer.py           # Kafka producer factory + send helpers
│   └── consumer.py           # Kafka consumer loop
│
├── processing_engine/
│   ├── event_processor.py    # Enrichment + 3 detection rules
│   └── alert_engine.py       # Console / file / Slack / email alerts
│
├── database/
│   └── elastic_config.py     # ES client, index template, query helpers
│
├── dashboard/
│   └── grafana_setup.md      # Step-by-step Grafana configuration guide
│
├── scripts/
│   ├── start_kafka.sh        # Download, start Kafka + create topic
│   └── start_pipeline.sh     # Launch all services in tmux
│
├── sample_logs/
│   └── security_logs.csv     # 500 pre-generated sample log entries
│
├── docs/
│   └── architecture.md       # System design diagrams + data flow
│
├── requirements.txt
└── README.md
```

---

## Detection Rules

| Rule | Condition | Severity |
|------|-----------|----------|
| Brute Force | > 5 failed logins from same IP in 60s | CRITICAL |
| Traffic Spike | > 30 events from same IP in 60s | HIGH |
| Suspicious Activity | `brute_force`, `port_scan`, or `suspicious_ip` event type | HIGH |

---

## Simulated Event Types

| Event | Probability | Default Severity |
|-------|------------|-----------------|
| login_success | 55% | INFO |
| login_failed | 25% | WARNING |
| suspicious_ip | 10% | HIGH |
| port_scan | 5% | HIGH |
| brute_force | 5% | CRITICAL |

---

## Alert Channels

Configure in `processing_engine/alert_engine.py`:

- **Console** — always on
- **File** — writes to `alerts.log`
- **Slack** — set `SLACK_WEBHOOK_URL`
- **Microsoft Teams** — set `TEAMS_WEBHOOK_URL`
- **Email** — set `EMAIL_FROM`, `EMAIL_TO`, `EMAIL_PASSWORD`

---

## Grafana Dashboard Panels

1. **Failed Login Attempts Over Time** — time series with threshold at 5
2. **Top Attacker IPs** — horizontal bar chart
3. **Real-Time Security Events** — live log feed with severity colours
4. **Active Alerts (1h)** — stat panel with red/orange/green thresholds
5. **Event Type Distribution** — pie chart
6. **Attack Origins World Map** — geomap by country

---

## Industry Comparison

This project mirrors the architecture used in enterprise SIEM tools:

| This Project | Enterprise Equivalent |
|---|---|
| Kafka | Splunk Forwarders / IBM QRadar event pipeline |
| Event Processor + rules | Splunk SPL alerts / QRadar offense rules |
| Elasticsearch | Splunk indexer / QRadar Ariel database |
| Grafana | Splunk dashboards / QRadar console |

---

## License

MIT — free to use, modify, and distribute.
