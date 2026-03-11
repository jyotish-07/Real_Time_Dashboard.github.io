#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────
# start_kafka.sh
# Downloads (if needed) and starts Zookeeper + Kafka broker
# for local development on Ubuntu/Debian.
# ─────────────────────────────────────────────────────────────

set -euo pipefail

KAFKA_VERSION="3.7.0"
SCALA_VERSION="2.13"
KAFKA_DIR="$HOME/kafka_${SCALA_VERSION}-${KAFKA_VERSION}"
KAFKA_TGZ="kafka_${SCALA_VERSION}-${KAFKA_VERSION}.tgz"
DOWNLOAD_URL="https://downloads.apache.org/kafka/${KAFKA_VERSION}/${KAFKA_TGZ}"

GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

log()  { echo -e "${GREEN}[KAFKA]${NC} $*"; }
warn() { echo -e "${YELLOW}[WARN]${NC}  $*"; }
err()  { echo -e "${RED}[ERROR]${NC} $*"; exit 1; }

# ── Check Java ────────────────────────────────────────────────
if ! command -v java &> /dev/null; then
  err "Java not found. Install with: sudo apt install default-jdk"
fi
JAVA_VER=$(java -version 2>&1 | head -1)
log "Java: $JAVA_VER"

# ── Download Kafka ─────────────────────────────────────────────
if [ ! -d "$KAFKA_DIR" ]; then
  log "Downloading Kafka ${KAFKA_VERSION}..."
  wget -q "$DOWNLOAD_URL" -O "/tmp/${KAFKA_TGZ}"
  tar -xzf "/tmp/${KAFKA_TGZ}" -C "$HOME"
  rm "/tmp/${KAFKA_TGZ}"
  log "Kafka extracted to $KAFKA_DIR"
else
  log "Kafka already installed at $KAFKA_DIR"
fi

# ── Clean previous state ──────────────────────────────────────
log "Cleaning previous Kafka/Zookeeper state..."
rm -rf /tmp/zookeeper /tmp/kafka-logs

# ── Start Zookeeper ───────────────────────────────────────────
log "Starting Zookeeper..."
"$KAFKA_DIR/bin/zookeeper-server-start.sh" \
  "$KAFKA_DIR/config/zookeeper.properties" \
  > /tmp/zookeeper.log 2>&1 &
ZK_PID=$!
echo $ZK_PID > /tmp/zookeeper.pid
log "Zookeeper PID: $ZK_PID — waiting 5s..."
sleep 5

# ── Start Kafka Broker ────────────────────────────────────────
log "Starting Kafka broker..."
"$KAFKA_DIR/bin/kafka-server-start.sh" \
  "$KAFKA_DIR/config/server.properties" \
  > /tmp/kafka.log 2>&1 &
KAFKA_PID=$!
echo $KAFKA_PID > /tmp/kafka.pid
log "Kafka broker PID: $KAFKA_PID — waiting 8s..."
sleep 8

# ── Create Topic ──────────────────────────────────────────────
log "Creating topic: security_logs..."
"$KAFKA_DIR/bin/kafka-topics.sh" \
  --create \
  --topic security_logs \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1 \
  --if-not-exists 2>&1 || warn "Topic may already exist — continuing."

# ── Verify ────────────────────────────────────────────────────
log "Listing topics:"
"$KAFKA_DIR/bin/kafka-topics.sh" \
  --list \
  --bootstrap-server localhost:9092

echo ""
echo -e "${GREEN}✓ Kafka is running!${NC}"
echo "  Broker:     localhost:9092"
echo "  Topic:      security_logs"
echo "  Zookeeper:  localhost:2181"
echo ""
echo "  Logs:  /tmp/kafka.log | /tmp/zookeeper.log"
echo "  Stop:  kill \$(cat /tmp/kafka.pid) \$(cat /tmp/zookeeper.pid)"
