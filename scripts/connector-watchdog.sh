#!/bin/bash
#
# Kafka Connect Watchdog Service
# Auto-restart failed connector tasks when Elasticsearch recovers
#

set -euo pipefail

# ============================================================
# Configuration
# ============================================================
CONNECT_URL="${CONNECT_URL:-http://kafka-connect-es:8083}"
ES_URL="${ES_URL:-http://elasticsearch-1:9200}"
ES_USERNAME="${ES_USERNAME:-elastic}"
ES_PASSWORD="${ES_PASSWORD:-}"
CONNECTOR_NAME="${CONNECTOR_NAME:-elasticsearch-sink-connector}"
CHECK_INTERVAL="${CHECK_INTERVAL:-30}"

# Backoff settings
MAX_RESTARTS_PER_WINDOW=3
BACKOFF_WINDOW_SECONDS=300  # 5 minutes

# State tracking files (in-memory via associative arrays)
declare -A restart_counts
declare -A last_restart_time

# ============================================================
# Logging
# ============================================================
log() {
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*"
}

log_error() {
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] ERROR: $*" >&2
}

# ============================================================
# Health Checks
# ============================================================
check_es_health() {
  local health_response
  local status
  local auth_flag=""
  
  # Build auth flag if credentials provided
  if [[ -n "$ES_USERNAME" ]] && [[ -n "$ES_PASSWORD" ]]; then
    auth_flag="-u $ES_USERNAME:$ES_PASSWORD"
  fi
  
  # Split comma-separated URLs and try each one
  IFS=',' read -ra ES_URLS <<< "$ES_URL"
  for es_url in "${ES_URLS[@]}"; do
    # Trim whitespace
    es_url=$(echo "$es_url" | xargs)
    
    # Try to get cluster health
    health_response=$(curl -s -f $auth_flag "$es_url/_cluster/health" 2>/dev/null || echo "")
    
    if [[ -z "$health_response" ]]; then
      continue  # Try next URL
    fi
    
    # Parse status (green or yellow = healthy)
    status=$(echo "$health_response" | jq -r '.status' 2>/dev/null || echo "unknown")
    
    if [[ "$status" == "green" ]] || [[ "$status" == "yellow" ]]; then
      return 0  # Healthy
    fi
  done
  
  return 1  # All URLs failed
}

get_connector_status() {
  curl -s "$CONNECT_URL/connectors/$CONNECTOR_NAME/status" 2>/dev/null || echo "{}"
}

# ============================================================
# Restart Logic
# ============================================================
should_restart_task() {
  local task_id=$1
  local now=$(date +%s)
  local last_restart=${last_restart_time[$task_id]:-0}
  local count=${restart_counts[$task_id]:-0}
  
  # Reset counter if outside backoff window
  if (( now - last_restart > BACKOFF_WINDOW_SECONDS )); then
    restart_counts[$task_id]=0
    count=0
  fi
  
  # Check if hit restart limit
  if (( count >= MAX_RESTARTS_PER_WINDOW )); then
    local remaining=$((BACKOFF_WINDOW_SECONDS - (now - last_restart)))
    log "Task $task_id: Restart limit reached ($count/$MAX_RESTARTS_PER_WINDOW). Backoff for ${remaining}s"
    return 1
  fi
  
  return 0
}

restart_task() {
  local task_id=$1
  local now=$(date +%s)
  
  # Check backoff
  if ! should_restart_task "$task_id"; then
    return 1
  fi
  
  log "Restarting task $task_id..."
  
  # Call restart API
  local response
  response=$(curl -s -w "\n%{http_code}" -X POST \
    "$CONNECT_URL/connectors/$CONNECTOR_NAME/tasks/$task_id/restart" 2>/dev/null)
  
  local http_code=$(echo "$response" | tail -1)
  
  if [[ "$http_code" == "204" ]] || [[ "$http_code" == "200" ]]; then
    log "Task $task_id: Restart successful"
    restart_counts[$task_id]=$((${restart_counts[$task_id]:-0} + 1))
    last_restart_time[$task_id]=$now
    return 0
  else
    log_error "Task $task_id: Restart failed (HTTP $http_code)"
    return 1
  fi
}

# ============================================================
# Main Monitoring Loop
# ============================================================
monitor_loop() {
  log "=========================================="
  log "Kafka Connect Watchdog Started"
  log "=========================================="
  log "Connector: $CONNECTOR_NAME"
  log "Connect URL: $CONNECT_URL"
  log "Elasticsearch URL: $ES_URL"
  if [[ -n "$ES_USERNAME" ]] && [[ -n "$ES_PASSWORD" ]]; then
    log "ES Authentication: Enabled (user: $ES_USERNAME)"
  else
    log "ES Authentication: Disabled"
  fi
  log "Check Interval: ${CHECK_INTERVAL}s"
  log "Max Restarts: $MAX_RESTARTS_PER_WINDOW per ${BACKOFF_WINDOW_SECONDS}s"
  log "=========================================="
  
  while true; do
    # Fetch connector status
    local status
    status=$(get_connector_status)
    
    if [[ -z "$status" ]] || [[ "$status" == "{}" ]]; then
      log_error "Cannot fetch connector status (Connect unreachable?)"
      sleep "$CHECK_INTERVAL"
      continue
    fi
    
    # Check connector state
    local connector_state
    connector_state=$(echo "$status" | jq -r '.connector.state' 2>/dev/null || echo "UNKNOWN")
    
    if [[ "$connector_state" != "RUNNING" ]]; then
      log "Connector state: $connector_state (skipping task checks)"
      sleep "$CHECK_INTERVAL"
      continue
    fi
    
    # Find failed tasks
    local failed_tasks
    failed_tasks=$(echo "$status" | jq -r '.tasks[] | select(.state=="FAILED") | .id' 2>/dev/null || echo "")
    
    if [[ -z "$failed_tasks" ]]; then
      # All tasks healthy
      local task_count=$(echo "$status" | jq -r '.tasks | length' 2>/dev/null || echo "0")
      log "All $task_count task(s) healthy"
      sleep "$CHECK_INTERVAL"
      continue
    fi
    
    # Tasks are failed
    local task_count=$(echo "$failed_tasks" | wc -l)
    log "Detected $task_count failed task(s) with ID(s): [$(echo $failed_tasks | tr '\n' ' ' | sed 's/ $//' | tr ' ' ',')]"
    
    # Check Elasticsearch health
    if check_es_health; then
      log "Elasticsearch is healthy - proceeding with task restart..."
      
      # Restart each failed task
      local restart_pids=()
      for task_id in $failed_tasks; do
        restart_task "$task_id" &
        restart_pids+=($!)
      done
      
      # Wait for all background processes to complete
      wait
      
      log "All task restart operations completed. Tasks will transition to RUNNING state momentarily."
    else
      log "Elasticsearch is unhealthy - waiting for recovery..."
    fi
    
    sleep "$CHECK_INTERVAL"
  done
}

# ============================================================
# Signal Handling
# ============================================================
cleanup() {
  log "=========================================="
  log "Received shutdown signal"
  log "Stopping watchdog gracefully..."
  log "=========================================="
  exit 0
}

trap cleanup SIGTERM SIGINT

# ============================================================
# Startup Validation
# ============================================================
validate_dependencies() {
  local missing_deps=()
  
  if ! command -v curl &> /dev/null; then
    missing_deps+=("curl")
  fi
  
  if ! command -v jq &> /dev/null; then
    missing_deps+=("jq")
  fi
  
  if [[ ${#missing_deps[@]} -gt 0 ]]; then
    log_error "Missing required dependencies: ${missing_deps[*]}"
    log_error "Please install: apk add curl jq"
    exit 1
  fi
}

# ============================================================
# Entry Point
# ============================================================
main() {
  # Validate dependencies
  validate_dependencies
  
  # Start monitoring
  monitor_loop
}

# Run
main
