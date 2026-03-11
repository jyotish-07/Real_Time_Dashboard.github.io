# Grafana Dashboard Setup Guide

## Prerequisites

- Grafana 10.x installed and running on `http://localhost:3000`
- Elasticsearch data source already receiving events (run `start_pipeline.sh` first)
- Default Grafana credentials: `admin / admin`

---

## Step 1 — Add Elasticsearch as a Data Source

1. Go to **Connections → Data Sources → Add data source**
2. Select **Elasticsearch**
3. Fill in the fields:

| Field | Value |
|---|---|
| Name | `Security Logs` |
| URL | `http://localhost:9200` |
| Index name | `security-logs-*` |
| Time field | `timestamp` |
| ES Version | `8.x` |

4. Click **Save & Test** — you should see *"Data source connected"*

---

## Step 2 — Create the Dashboard

### Option A: Import JSON (Recommended)

1. Go to **Dashboards → Import**
2. Paste the JSON from `grafana_dashboard.json` (in this folder)
3. Select `Security Logs` as the data source
4. Click **Import**

### Option B: Build Panels Manually

---

## Panel 1 — Failed Login Attempts Over Time

**Visualization:** Time Series  
**Query (Elasticsearch):**

```
Query: event_type:login_failed OR event_type:brute_force
Metric: Count
Group by: Date histogram (timestamp) — Auto interval
```

**Panel options:**
- Title: `Failed Login Attempts Over Time`
- Y-axis: `Attempts`
- Threshold line at `5` (red)
- Fill opacity: `20`

---

## Panel 2 — Top Attacker IPs

**Visualization:** Bar chart (horizontal)  
**Query:**

```
Query: alert:true
Metric: Count
Group by: Terms (ip_address) — Top 10, Order by Count DESC
```

**Panel options:**
- Title: `Top Attacker IPs`
- Colour mode: `palette-classic`
- Bar radius: `3`

---

## Panel 3 — Real-Time Security Events (Live Feed)

**Visualization:** Logs panel  
**Query:**

```
Query: *
Fields: timestamp, severity, ip_address, event_type, country, username
Sort: timestamp DESC
Limit: 100
```

**Panel options:**
- Enable *Wrap lines*
- Enable *Show time*
- Log level field: `severity`
- Map severity → Grafana log levels:
  - `CRITICAL` → Critical
  - `HIGH` → Error
  - `WARNING` → Warning
  - `INFO` → Info

---

## Panel 4 — Alert Notifications (Stat)

**Visualization:** Stat  
**Query:**

```
Query: alert:true
Metric: Count
Time range: Last 1 hour
```

**Panel options:**
- Title: `Active Alerts (1h)`
- Colour mode: `Background solid`
- Thresholds:
  - 0–5 → Green
  - 5–20 → Orange
  - 20+ → Red

---

## Panel 5 — Event Type Distribution

**Visualization:** Pie chart  
**Query:**

```
Query: *
Metric: Count
Group by: Terms (event_type) — Top 10
```

---

## Panel 6 — World Map (Attack Origins)

**Visualization:** Geomap  
**Requirements:** Install *Geomap* plugin  

```
Query: *
Metric: Count
Group by: Terms (country)
```

> Match `country` field to country names via the Geomap geo-lookup.

---

## Step 3 — Set Up Grafana Alerting

1. Go to **Alerting → Alert Rules → New alert rule**
2. Create rule: **Brute Force Alert**

```
Condition:
  Query: event_type:brute_force
  Metric: Count
  Over: last 1 minute
  Threshold: IS ABOVE 5

Labels:
  severity = critical
  team     = security

Annotations:
  Summary: Brute force attack detected
  Description: {{ $labels.ip_address }} — {{ $values.A }} attempts
```

3. Add **Notification channel:**
   - Slack, email, PagerDuty, or webhook (configured in Connections → Contact points)

---

## Step 4 — Dashboard Variables (Optional)

Add variables to make the dashboard filterable:

### `$severity` variable
- Type: Custom
- Values: `INFO,WARNING,HIGH,CRITICAL`
- Use in queries: `severity:$severity`

### `$country` variable
- Type: Query
- Query: Terms on `country` field
- Use in queries: `country:$country`

---

## Recommended Refresh Interval

Set dashboard auto-refresh to **5s** for near-real-time updates:

> Dashboard settings → Time options → Auto refresh: `5s`

---

## Troubleshooting

| Problem | Fix |
|---|---|
| No data in panels | Check Elasticsearch is running: `curl http://localhost:9200` |
| Time range mismatch | Ensure `timestamp` field is the correct time field in data source |
| Logs not appearing | Verify the pipeline is running: `ps aux | grep python` |
| Alert not firing | Check Grafana Alerting → Alert rules → Pending status |
