#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────
# start_pipeline.sh
# Starts all pipeline components in separate terminal panes
# using tmux (auto-installed if missing).
# ─────────────────────────────────────────────────────────────

set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

log()  { echo -e "${GREEN}[PIPELINE]${NC} $*"; }
warn() { echo -e "${YELLOW}[WARN]${NC}    $*"; }

# ── Dependency checks ─────────────────────────────────────────

check_service() {
  local name="$1" host="$2" port="$3"
  if nc -z "$host" "$port" 2>/dev/null; then
    log "$name is running on $host:$port ✓"
    return 0
  else
    warn "$name is NOT reachable at $host:$port"
    return 1
  fi
}

log "Checking dependencies..."
check_service "Kafka"         localhost 9092 || { warn "Run ./scripts/start_kafka.sh first"; exit 1; }
check_service "Elasticsearch" localhost 9200 || warn "Elasticsearch not running — events won't be stored."

# ── tmux setup ────────────────────────────────────────────────

if ! command -v tmux &>/dev/null; then
  log "Installing tmux..."
  sudo apt-get install -y tmux -q
fi

SESSION="security-pipeline"

# Kill existing session if present
tmux kill-session -t "$SESSION" 2>/dev/null || true

log "Creating tmux session: $SESSION"
tmux new-session -d -s "$SESSION" -x 220 -y 50

# ── Window 1: Log Generator ───────────────────────────────────
tmux rename-window -t "$SESSION:0" "generator"
tmux send-keys -t "$SESSION:generator" \
  "cd $PROJECT_DIR && echo '=== LOG GENERATOR ===' && python -m data_generator.log_generator" \
  Enter

# ── Window 2: Event Processor ─────────────────────────────────
tmux new-window -t "$SESSION" -n "processor"
tmux send-keys -t "$SESSION:processor" \
  "cd $PROJECT_DIR && echo '=== EVENT PROCESSOR ===' && python -m processing_engine.event_processor" \
  Enter

# ── Window 3: Attack Simulator (on-demand) ────────────────────
tmux new-window -t "$SESSION" -n "attacker"
tmux send-keys -t "$SESSION:attacker" \
  "cd $PROJECT_DIR && echo 'Press Enter to run attack simulation...' && read && python -m data_generator.attack_simulator" \
  ""   # Don't auto-send — let user trigger it

# ── Window 4: Kafka console consumer (monitoring) ─────────────
tmux new-window -t "$SESSION" -n "monitor"
KAFKA_DIR=$(ls -d "$HOME"/kafka_* 2>/dev/null | head -1 || echo "")
if [ -n "$KAFKA_DIR" ]; then
  tmux send-keys -t "$SESSION:monitor" \
    "$KAFKA_DIR/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic security_logs --from-beginning" \
    Enter
else
  tmux send-keys -t "$SESSION:monitor" \
    "echo 'Kafka dir not found — monitor unavailable'" \
    Enter
fi

# ── Attach ────────────────────────────────────────────────────
echo ""
echo -e "${GREEN}✓ Pipeline started in tmux session: $SESSION${NC}"
echo ""
echo "  Windows:"
echo "    0: generator  — log generator (2 logs/sec)"
echo "    1: processor  — Kafka consumer + alert engine"
echo "    2: attacker   — attack simulator (press Enter to trigger)"
echo "    3: monitor    — raw Kafka output"
echo ""
echo "  Attach:  tmux attach -t $SESSION"
echo "  Switch:  Ctrl-b + n / p  (next/prev window)"
echo "  Detach:  Ctrl-b + d"
echo "  Stop:    tmux kill-session -t $SESSION"
echo ""

tmux attach-session -t "$SESSION"
