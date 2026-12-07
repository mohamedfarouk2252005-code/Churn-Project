#!/usr/bin/env bash
# ==============================================================================
# Real-Time Customer Churn Analytics — Unified Management Script (manage.sh)
#
# Supported Environment:
#   Windows 10/11 with Git Bash (MINGW64 / MSYS2) and Docker Desktop.
#   (Also compatible with standard Linux/macOS Bash 4+ with Docker Compose v2.)
#
# Usage:
#   ./manage.sh                 # Launch interactive menu
#   ./manage.sh help            # Show full CLI reference
#   ./manage.sh <command> ...   # Execute a direct CLI command
#
# Safety Guarantees:
#   - Never deletes persistent Docker volumes, Kafka topics, or checkpoints.
#   - Never prints database, NiFi, or Grafana passwords to stdout/logs.
#   - Works from any current working directory by resolving PROJECT_ROOT.
# ==============================================================================

set -u

# Prevent Git Bash (MSYS2) on Windows from rewriting container paths like /opt/spark
export MSYS_NO_PATHCONV=1

# ------------------------------------------------------------------------------
# Paths & Runtime State
# ------------------------------------------------------------------------------
SCRIPT_SOURCE="${BASH_SOURCE[0]}"
while [[ -h "$SCRIPT_SOURCE" ]]; do
    SCRIPT_DIR="$(cd -P -- "$(dirname -- "$SCRIPT_SOURCE")" && pwd)"
    SCRIPT_SOURCE="$(readlink "$SCRIPT_SOURCE")"
    [[ "$SCRIPT_SOURCE" != /* ]] && SCRIPT_SOURCE="$SCRIPT_DIR/$SCRIPT_SOURCE"
done
PROJECT_ROOT="$(cd -P -- "$(dirname -- "$SCRIPT_SOURCE")" && pwd)"
COMPOSE_FILE="$PROJECT_ROOT/docker-compose.yml"
ENV_FILE="$PROJECT_ROOT/.env"

STATE_DIR="${TMPDIR:-/tmp}/churn_manage"
PRODUCER_PID_FILE="$STATE_DIR/producer.pid"
PRODUCER_LOG_FILE="$STATE_DIR/producer.log"
SPARK_SUBMIT_PID_FILE="$STATE_DIR/spark_submit.pid"
SPARK_SUBMIT_LOG_FILE="$STATE_DIR/spark_submit.log"
SPARK_APP_ID_FILE="$STATE_DIR/spark_app_id"

# Topics defined in scripts/create_topics.sh
TOPIC_RAW="churn.raw"
TOPIC_CLEAN="churn.clean"
TOPIC_DLQ="churn.dlq"

# Active Spark application inside Docker/spark/ mounted at /opt/spark-apps
SPARK_APP_NAME="churn_realtime_analytics"
SPARK_APP_PATH="/opt/spark-apps/streaming_job.py"
SPARK_CHECKPOINT_PATH="/opt/spark-checkpoints/churn_streaming_v1"

# Default DB values matching .env.example (overridden safely from .env)
DB_NAME="${DB_NAME:-churn_db}"
DB_USER="${DB_USER:-churn_user}"
DB_HOST_PORT="${DB_HOST_PORT:-3306}"
NIFI_USERNAME="${NIFI_USERNAME:-admin_user_churn}"
GRAFANA_USER="${GRAFANA_USER:-admin}"

# Interactive flag (1 when inside menu loop, 0 for CLI)
INTERACTIVE_MODE=0

# ------------------------------------------------------------------------------
# Logging & Terminal Formatting
# ------------------------------------------------------------------------------
if [[ -t 1 ]]; then
    C_RESET=$'\033[0m'
    C_BOLD=$'\033[1m'
    C_RED=$'\033[0;31m'
    C_GREEN=$'\033[0;32m'
    C_YELLOW=$'\033[0;33m'
    C_CYAN=$'\033[0;36m'
else
    C_RESET="" C_BOLD="" C_RED="" C_GREEN="" C_YELLOW="" C_CYAN=""
fi

info()    { printf "%s[INFO]%s %s\n"    "$C_CYAN"   "$C_RESET" "$*"; }
ok()      { printf "%s[PASS]%s %s\n"    "$C_GREEN"  "$C_RESET" "$*"; }
warn()    { printf "%s[WARN]%s %s\n"    "$C_YELLOW" "$C_RESET" "$*"; }
err()     { printf "%s[ERROR]%s %s\n"   "$C_RED"    "$C_RESET" "$*" >&2; }
header()  { printf "\n%s=== %s ===%s\n" "$C_BOLD"  "$*" "$C_RESET"; }

ensure_state_dir() {
    mkdir -p "$STATE_DIR"
}

# Handle Ctrl+C gracefully
on_interrupt() {
    printf "\n"
    warn "Interrupted by user (Ctrl+C). Persistent Docker volumes and data remain untouched."
    exit 130
}
trap on_interrupt INT

# ------------------------------------------------------------------------------
# Environment & Prerequisite Checks
# ------------------------------------------------------------------------------
load_env_safe() {
    # Read non-secret config keys and verify presence of required keys without echoing secrets
    if [[ ! -f "$ENV_FILE" ]]; then
        return 1
    fi
    local line key val
    while IFS= read -r line || [[ -n "$line" ]]; do
        line="${line%$'\r'}"
        [[ -z "$line" || "$line" == \#* ]] && continue
        if [[ "$line" == *=* ]]; then
            key="${line%%=*}"
            val="${line#*=}"
            key="${key// /}"
            # Strip matching surrounding quotes
            val="${val#\"}" ; val="${val%\"}"
            val="${val#\'}" ; val="${val%\'}"
            case "$key" in
                DB_NAME|DB_USER|DB_HOST_PORT|NIFI_USERNAME|GRAFANA_USER|COMPOSE_PROJECT_NAME|SPARK_WORKER_MEMORY|SPARK_WORKER_CORES)
                    export "$key=$val"
                    ;;
            esac
        fi
    done < "$ENV_FILE"
    return 0
}

env_has_key() {
    local target="$1"
    [[ -f "$ENV_FILE" ]] || return 1
    grep -Eq "^[[:space:]]*${target}=.+" "$ENV_FILE"
}

require_env() {
    if [[ ! -f "$ENV_FILE" ]]; then
        err ".env file not found at: $ENV_FILE"
        err "Create it first: cp .env.example .env"
        return 1
    fi
    local missing=()
    local req_keys=(DB_NAME DB_USER DB_PASSWORD DB_ROOT_PASSWORD NIFI_USERNAME NIFI_PASSWORD GRAFANA_USER GRAFANA_PASSWORD)
    for k in "${req_keys[@]}"; do
        if ! env_has_key "$k"; then
            missing+=("$k")
        fi
    done
    if [[ ${#missing[@]} -gt 0 ]]; then
        err "Missing or empty required variables in .env: ${missing[*]}"
        return 1
    fi
    load_env_safe
    return 0
}

require_docker() {
    if ! command -v docker >/dev/null 2>&1; then
        err "Docker CLI ('docker') is not installed or not in PATH."
        err "Install Docker Desktop for Windows: https://docs.docker.com/desktop/install/windows-install/"
        return 1
    fi
    if ! docker compose version >/dev/null 2>&1; then
        err "Docker Compose v2 ('docker compose') is not available."
        return 1
    fi
    if ! docker info >/dev/null 2>&1; then
        err "Docker daemon is not running or not reachable."
        err "Start Docker Desktop and wait until the engine is ready."
        return 1
    fi
    if [[ ! -f "$COMPOSE_FILE" ]]; then
        err "docker-compose.yml not found at: $COMPOSE_FILE"
        return 1
    fi
    return 0
}

dc() {
    (
        cd "$PROJECT_ROOT" && docker compose -f docker-compose.yml "$@"
    )
}

is_service_running() {
    local svc="$1"
    dc ps --status running --services 2>/dev/null | grep -Fxq "$svc"
}

get_container_health() {
    local container="$1"
    local out
    out="$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$container" 2>/dev/null || true)"
    out="${out//$'\r'/}"
    out="${out//$'\n'/}"
    if [[ -n "$out" ]]; then
        echo "$out"
    else
        echo "missing"
    fi
}

wait_for_service_healthy() {
    local svc="$1"
    local container="$2"
    local timeout_sec="${3:-90}"
    local elapsed=0
    info "Waiting for service '$svc' to become healthy (timeout: ${timeout_sec}s)..."
    while (( elapsed < timeout_sec )); do
        local st
        st="$(get_container_health "$container")"
        if [[ "$st" == "healthy" ]]; then
            ok "Service '$svc' is healthy."
            return 0
        fi
        if [[ "$st" == "exited" || "$st" == "dead" ]]; then
            err "Service '$svc' exited unexpectedly (status: $st)."
            dc logs --tail 25 "$svc" || true
            return 1
        fi
        sleep 3
        (( elapsed += 3 ))
    done
    err "Timed out waiting for '$svc' to become healthy (last state: $(get_container_health "$container"))."
    dc logs --tail 25 "$svc" || true
    return 1
}

wait_for_kafka_ready() {
    local timeout_sec="${1:-60}"
    local elapsed=0
    info "Checking Kafka broker readiness (kafka:9092)..."
    while (( elapsed < timeout_sec )); do
        if dc exec -T kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server kafka:9092 >/dev/null 2>&1; then
            ok "Kafka broker is accepting connections."
            return 0
        fi
        sleep 2
        (( elapsed += 2 ))
    done
    err "Kafka broker did not become ready within ${timeout_sec}s."
    dc logs --tail 30 kafka || true
    return 1
}

wait_for_mysql_ready() {
    local timeout_sec="${1:-60}"
    local elapsed=0
    info "Checking MySQL readiness (db:3306)..."
    while (( elapsed < timeout_sec )); do
        if dc exec -T db sh -c 'mysqladmin ping -h 127.0.0.1 -u root -p"$MYSQL_ROOT_PASSWORD" --silent' >/dev/null 2>&1; then
            ok "MySQL is ready."
            return 0
        fi
        sleep 2
        (( elapsed += 2 ))
    done
    err "MySQL did not become ready within ${timeout_sec}s."
    dc logs --tail 30 db || true
    return 1
}

ensure_kafka_topics() {
    (cd "$PROJECT_ROOT" && bash "$PROJECT_ROOT/scripts/create_topics.sh")
}

find_python() {
    if [[ -x "$PROJECT_ROOT/.venv/Scripts/python.exe" ]]; then
        echo "$PROJECT_ROOT/.venv/Scripts/python.exe"
    elif [[ -x "$PROJECT_ROOT/.venv/bin/python" ]]; then
        echo "$PROJECT_ROOT/.venv/bin/python"
    elif command -v python >/dev/null 2>&1; then
        echo "python"
    elif command -v python3 >/dev/null 2>&1; then
        echo "python3"
    else
        return 1
    fi
}

# ------------------------------------------------------------------------------
# 1. Project Infrastructure
# ------------------------------------------------------------------------------
cmd_validate() {
    header "Validate Environment & Docker Compose"
    require_env || return 1
    require_docker || return 1
    if dc config --quiet; then
        ok "docker-compose.yml syntax and .env interpolation are valid."
    else
        err "docker-compose.yml validation failed."
        return 1
    fi
    if [[ -f "$PROJECT_ROOT/data/raw/churn_raw.csv" ]]; then
        ok "Dataset present: data/raw/churn_raw.csv"
    else
        warn "Dataset missing: data/raw/churn_raw.csv (required only for Producer replay)."
    fi
    return 0
}

cmd_start() {
    header "Orchestrated Project Startup"
    require_env || return 1
    require_docker || return 1

    info "Step 1/5: Starting all 7 Docker services (preserving existing volumes)..."
    if ! dc up -d; then
        err "Failed to start Docker Compose services."
        return 1
    fi

    info "Step 2/5: Waiting for Kafka and MySQL health checks..."
    wait_for_kafka_ready 90 || return 1
    wait_for_mysql_ready 90 || return 1

    info "Step 3/5: Ensuring Kafka topics exist (churn.raw, churn.clean, churn.dlq)..."
    if ! (cd "$PROJECT_ROOT" && bash "$PROJECT_ROOT/scripts/create_topics.sh"); then
        err "Failed to create or verify Kafka topics."
        return 1
    fi

    info "Step 4/5: Verifying MySQL schema..."
    local table_count
    table_count="$(mysql_count_tables 2>/dev/null || echo 0)"
    if [[ "$table_count" -lt 10 ]]; then
        warn "Found $table_count tables in '$DB_NAME' (expected 10). Running scripts/init_db.sh..."
        (cd "$PROJECT_ROOT" && bash "$PROJECT_ROOT/scripts/init_db.sh") || return 1
    else
        ok "MySQL schema already initialized ($table_count tables found in '$DB_NAME')."
    fi

    info "Step 5/5: Checking Spark & NiFi containers..."
    is_service_running spark-master && ok "spark-master is running (UI: http://localhost:8080)" || warn "spark-master not running."
    is_service_running spark-worker && ok "spark-worker is running (UI: http://localhost:8081)" || warn "spark-worker not running."
    if is_service_running nifi; then
        ok "nifi container is running (UI: https://localhost:8443/nifi)."
        warn "NiFi flow state requires manual verification in UI (first startup takes 2-4 minutes)."
    fi

    ok "Infrastructure startup sequence complete."
    info "Next steps: Verify NiFi flow -> './manage.sh spark submit' -> './manage.sh producer run'"
}

cmd_stop() {
    header "Safe Project Stop (Preserves Volumes & Data)"
    require_docker || return 1
    producer_stop_quiet
    info "Stopping Docker Compose containers without removing volumes..."
    dc stop
    ok "All services stopped safely. Persistent volumes were NOT modified."
}

cmd_down() {
    header "Safe Container Removal (Preserves Named Volumes)"
    require_docker || return 1
    producer_stop_quiet
    info "Removing containers and network (docker compose down, WITHOUT -v)..."
    dc down
    ok "Containers removed. All 7 persistent named volumes are preserved."
}

cmd_restart() {
    header "Safe Project Restart"
    cmd_stop || return 1
    cmd_start || return 1
}

cmd_status() {
    header "Project Container & Process Status"
    require_docker || return 1
    require_env 2>/dev/null || true
    dc ps || return 1
    printf "\n"
    spark_status_brief
    producer_status_brief
}

cmd_logs() {
    require_docker || return 1
    local svc="${1:-}"
    if [[ -n "$svc" ]]; then
        dc logs --tail 80 "$svc"
    else
        dc logs --tail 40
    fi
}

cmd_stats() {
    header "Docker Container Resource Usage"
    require_docker || return 1
    docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.NetIO}}" \
        kafka kafka-ui nifi spark-master spark-worker db grafana 2>/dev/null || docker stats --no-stream
}

# ------------------------------------------------------------------------------
# 2. Kafka Management
# ------------------------------------------------------------------------------
cmd_kafka() {
    local sub="${1:-help}"
    shift || true
    case "$sub" in
        health)
            require_docker || return 1
            is_service_running kafka || { err "Kafka container is not running."; return 1; }
            wait_for_kafka_ready 15
            ;;
        start)
            require_docker || return 1
            require_env || return 1
            dc up -d kafka kafka-ui || return 1
            wait_for_kafka_ready 90 || return 1
            ensure_kafka_topics
            ;;
        stop)
            require_docker || return 1
            dc stop kafka kafka-ui
            ok "Kafka and Kafka UI stopped."
            ;;
        create-topics)
            require_docker || return 1
            wait_for_kafka_ready 30 || return 1
            (cd "$PROJECT_ROOT" && bash "$PROJECT_ROOT/scripts/create_topics.sh")
            ;;
        topics)
            require_docker || return 1
            wait_for_kafka_ready 15 || return 1
            header "Kafka Topics"
            dc exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
            ;;
        describe)
            require_docker || return 1
            wait_for_kafka_ready 15 || return 1
            local target="${1:-}"
            local topics=()
            if [[ -n "$target" ]]; then
                topics=("$target")
            else
                topics=("$TOPIC_RAW" "$TOPIC_CLEAN" "$TOPIC_DLQ")
            fi
            for t in "${topics[@]}"; do
                header "Topic: $t"
                dc exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic "$t" || true
                dc exec -T kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka:9092 --entity-type topics --entity-name "$t" --describe || true
            done
            ;;
        consume)
            require_docker || return 1
            wait_for_kafka_ready 15 || return 1
            local alias_name="${1:-}"
            local max_msgs="${2:-5}"
            local topic_name=""
            case "$alias_name" in
                raw|churn.raw)     topic_name="$TOPIC_RAW" ;;
                clean|churn.clean) topic_name="$TOPIC_CLEAN" ;;
                dlq|churn.dlq)     topic_name="$TOPIC_DLQ" ;;
                *)
                    err "Specify topic: raw | clean | dlq (got: '${alias_name:-none}')"
                    return 1
                    ;;
            esac
            info "Reading up to $max_msgs message(s) from '$topic_name' (from beginning, 5s timeout)..."
            dc exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
                --bootstrap-server kafka:9092 \
                --topic "$topic_name" \
                --from-beginning \
                --max-messages "$max_msgs" \
                --timeout-ms 5000 \
                --property print.key=true \
                --property key.separator=" | " || true
            ;;
        logs)
            require_docker || return 1
            dc logs --tail 80 kafka
            ;;
        *)
            err "Unknown kafka subcommand: $sub"
            echo "Usage: ./manage.sh kafka {health|start|stop|create-topics|topics|describe [topic]|consume <raw|clean|dlq> [n]|logs}"
            return 1
            ;;
    esac
}

# ------------------------------------------------------------------------------
# 3. NiFi Management
# ------------------------------------------------------------------------------
cmd_nifi() {
    local sub="${1:-status}"
    shift || true
    case "$sub" in
        start)
            require_docker || return 1
            require_env || return 1
            dc up -d nifi || return 1
            wait_for_kafka_ready 90 || return 1
            ensure_kafka_topics || return 1
            ok "NiFi container started. Kafka topics are ready. NiFi JVM initialization typically takes 2-4 minutes."
            ;;
        stop)
            require_docker || return 1
            dc stop nifi
            ok "NiFi stopped (flow configuration preserved in churn_nifi_conf volume)."
            ;;
        restart)
            require_docker || return 1
            dc restart nifi
            ok "NiFi restarted."
            ;;
        status)
            require_docker || return 1
            require_env 2>/dev/null || true
            header "Apache NiFi Status"
            if ! is_service_running nifi; then
                err "NiFi container is NOT running."
                return 1
            fi
            ok "NiFi container is running (state: $(get_container_health nifi))."
            if command -v curl >/dev/null 2>&1; then
                local code
                code="$(curl -sk -o /dev/null -w "%{http_code}" https://localhost:8443/nifi/ 2>/dev/null || echo "000")"
                if [[ "$code" == "200" || "$code" == "302" ]]; then
                    ok "NiFi HTTPS UI reachable at https://localhost:8443/nifi (HTTP $code)."
                else
                    warn "NiFi HTTPS UI returned HTTP $code (may still be booting)."
                fi
            else
                warn "curl not found; cannot probe https://localhost:8443/nifi automatically."
            fi
            cat <<EOF

[MANUAL VERIFICATION REQUIRED]
  1. Open https://localhost:8443/nifi (accept self-signed TLS warning).
  2. Log in with NIFI_USERNAME ($NIFI_USERNAME) and NIFI_PASSWORD from .env.
  3. Confirm process group from 'nifi/churn_etl_pg.json' (23 processors) is present.
  4. Verify all processors are RUNNING (green play icon) and check queue sizes:
     ConsumeKafka_2_6 -> ExtractText -> formatting ReplaceText -> rule1..rule4 ->
     rule5_6_consistency -> publish_clean (churn.clean) / build_dlq_json -> publish_dlq (churn.dlq).
EOF
            ;;
        url)
            require_env 2>/dev/null || true
            echo "NiFi UI:  https://localhost:8443/nifi"
            echo "Username: $NIFI_USERNAME (Password stored in .env -> NIFI_PASSWORD)"
            ;;
        logs)
            require_docker || return 1
            dc logs --tail 80 nifi
            ;;
        *)
            err "Unknown nifi subcommand: $sub"
            echo "Usage: ./manage.sh nifi {start|stop|restart|status|url|logs}"
            return 1
            ;;
    esac
}

# ------------------------------------------------------------------------------
# 4. Spark Management
# ------------------------------------------------------------------------------
spark_get_active_app_json() {
    if ! command -v curl >/dev/null 2>&1; then
        return 1
    fi
    curl -sf --max-time 3 http://localhost:8080/json/ 2>/dev/null
}

spark_find_active_app_id() {
    local py
    py="$(find_python 2>/dev/null)" || return 1
    local json_data
    json_data="$(spark_get_active_app_json)" || return 1
    "$py" -c "
import json, sys
try:
    d = json.loads(sys.stdin.read())
    for app in d.get('activeapps', []):
        if app.get('name') == '$SPARK_APP_NAME' or not '$SPARK_APP_NAME':
            print(app.get('id', ''))
            break
except Exception:
    pass
" <<< "$json_data"
}

spark_status_brief() {
    local app_id=""
    if is_service_running spark-master; then
        app_id="$(spark_find_active_app_id 2>/dev/null || true)"
        if [[ -n "$app_id" ]]; then
            ok "Spark Streaming App '$SPARK_APP_NAME' is RUNNING (App ID: $app_id)"
        else
            warn "Spark Master is running, but '$SPARK_APP_NAME' is NOT active."
        fi
    else
        warn "Spark Master container is not running."
    fi
}

cmd_spark() {
    local sub="${1:-status}"
    shift || true
    case "$sub" in
        start)
            require_docker || return 1
            require_env || return 1
            info "Starting Spark Master and Worker. Docker Compose will also start required Kafka and MySQL dependencies."
            dc up -d spark-master spark-worker || return 1
            wait_for_kafka_ready 90 || return 1
            wait_for_mysql_ready 90 || return 1
            ensure_kafka_topics || return 1
            ok "Spark cluster is started (Master: http://localhost:8080, Worker: http://localhost:8081)."
            ;;
        stop-cluster)
            require_docker || return 1
            dc stop spark-worker spark-master
            ok "Spark cluster containers stopped."
            ;;
        status)
            require_docker || return 1
            header "Apache Spark Status"
            is_service_running spark-master && ok "spark-master container running (UI: http://localhost:8080)" || err "spark-master container NOT running."
            is_service_running spark-worker && ok "spark-worker container running (UI: http://localhost:8081)" || err "spark-worker container NOT running."
            local py json_data
            if py="$(find_python 2>/dev/null)" && json_data="$(spark_get_active_app_json)"; then
                "$py" -c "
import json, sys
d = json.loads(sys.stdin.read())
print('Master Status:', d.get('status'), '| Workers Alive:', len(d.get('workers', [])), '| Cores:', d.get('cores'), '| Cores Used:', d.get('coresused'))
apps = d.get('activeapps', [])
print('Active Applications:', len(apps))
for a in apps:
    print(f\"  - ID: {a.get('id')} | Name: {a.get('name')} | State: {a.get('state')} | Cores: {a.get('cores')}\")
" <<< "$json_data"
            else
                warn "Could not query Spark Master JSON API at http://localhost:8080/json/."
            fi
            echo "Active Source Dir: Docker/spark/ (mounted at /opt/spark-apps:ro)"
            echo "Checkpoint Path:   $SPARK_CHECKPOINT_PATH (volume: churn_spark_checkpoints)"
            ;;
        submit)
            require_docker || return 1
            require_env || return 1

            # `spark submit` is self-contained: ensure Spark and its Kafka/MySQL
            # dependencies are up, but do not start unrelated services such as NiFi.
            info "Ensuring Spark Master, Worker, Kafka, and MySQL are running..."
            dc up -d db kafka spark-master spark-worker || return 1
            wait_for_kafka_ready 90 || return 1
            wait_for_mysql_ready 90 || return 1
            ensure_kafka_topics || return 1

            local existing_id
            existing_id="$(spark_find_active_app_id 2>/dev/null || true)"
            if [[ -n "$existing_id" ]]; then
                warn "Spark streaming job '$SPARK_APP_NAME' is already running (App ID: $existing_id). Skipping duplicate submission."
                return 0
            fi

            if [[ "${1:-}" == "--foreground" ]]; then
                info "Submitting Spark Streaming job in foreground (Ctrl+C to interrupt)..."
                (cd "$PROJECT_ROOT" && bash "$PROJECT_ROOT/scripts/submit_spark.sh")
                return $?
            fi

            ensure_state_dir
            info "Submitting Spark Streaming job in background (logs: $SPARK_SUBMIT_LOG_FILE)..."
            (
                cd "$PROJECT_ROOT" && nohup bash "$PROJECT_ROOT/scripts/submit_spark.sh" >"$SPARK_SUBMIT_LOG_FILE" 2>&1 &
                echo $! >"$SPARK_SUBMIT_PID_FILE"
            )
            local waited=0 new_id=""
            while (( waited < 30 )); do
                sleep 3
                (( waited += 3 ))
                new_id="$(spark_find_active_app_id 2>/dev/null || true)"
                if [[ -n "$new_id" ]]; then
                    echo "$new_id" >"$SPARK_APP_ID_FILE"
                    ok "Spark Streaming job submitted and active! Real App ID: $new_id"
                    info "Monitor at http://localhost:8080 or run './manage.sh spark logs'"
                    return 0
                fi
                local pid
                pid="$(cat "$SPARK_SUBMIT_PID_FILE" 2>/dev/null || true)"
                if [[ -n "$pid" ]] && ! kill -0 "$pid" 2>/dev/null; then
                    err "spark-submit process exited prematurely. Last log lines:"
                    tail -n 30 "$SPARK_SUBMIT_LOG_FILE" || true
                    return 1
                fi
            done
            warn "Submitted in background, but App ID not yet visible on http://localhost:8080/json/ (Ivy jar download may still be running). Check './manage.sh spark logs'."
            ;;
        stop)
            require_docker || return 1
            local app_id
            app_id="$(spark_find_active_app_id 2>/dev/null || true)"
            if [[ -z "$app_id" ]]; then
                warn "No active '$SPARK_APP_NAME' application found on Spark Master."
            else
                info "Stopping Spark application '$app_id' via Spark Master UI kill endpoint..."
                if command -v curl >/dev/null 2>&1; then
                    curl -sf -X POST "http://localhost:8080/app/kill/?id=${app_id}&terminate=true" >/dev/null || true
                fi
                sleep 2
            fi
            # Also stop local wrapper/driver processes inside container if present
            dc exec -T spark-master pkill -f "/opt/spark-apps/streaming_job.py" 2>/dev/null || true
            if [[ -f "$SPARK_SUBMIT_PID_FILE" ]]; then
                local spid
                spid="$(cat "$SPARK_SUBMIT_PID_FILE" 2>/dev/null || true)"
                if [[ -n "$spid" ]] && kill -0 "$spid" 2>/dev/null; then
                    kill "$spid" 2>/dev/null || true
                fi
                rm -f "$SPARK_SUBMIT_PID_FILE" "$SPARK_APP_ID_FILE"
            fi
            ok "Spark streaming application stop requested (checkpoints preserved)."
            ;;
        logs)
            if [[ -f "$SPARK_SUBMIT_LOG_FILE" ]]; then
                header "Spark Submit Driver Log ($SPARK_SUBMIT_LOG_FILE)"
                tail -n 60 "$SPARK_SUBMIT_LOG_FILE"
            fi
            require_docker || return 1
            header "Spark Master / Worker Container Logs"
            dc logs --tail 40 spark-master spark-worker
            ;;
        checkpoint)
            require_docker || return 1
            is_service_running spark-master || { err "spark-master is not running."; return 1; }
            header "Spark Checkpoint Inspection ($SPARK_CHECKPOINT_PATH)"
            dc exec -T spark-master ls -la "$SPARK_CHECKPOINT_PATH" 2>/dev/null || warn "Checkpoint directory not created yet (job has not started)."
            ;;
        golden-test)
            require_docker || return 1
            is_service_running spark-master || { err "spark-master is not running."; return 1; }
            header "Running Spark Golden Scoring Test (Docker/spark/test_golden.py)"
            dc exec -T spark-master /opt/spark/bin/spark-submit --master "local[1]" /opt/spark-apps/test_golden.py
            ;;
        *)
            err "Unknown spark subcommand: $sub"
            echo "Usage: ./manage.sh spark {start|stop-cluster|status|submit [--foreground]|stop|logs|checkpoint|golden-test}"
            return 1
            ;;
    esac
}

# ------------------------------------------------------------------------------
# 5. MySQL & DBeaver Management
# ------------------------------------------------------------------------------
mysql_exec_query() {
    local sql_query="$1"
    dc exec -T db sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -u"$MYSQL_USER" "$MYSQL_DATABASE" --table -e "$1"' -- "$sql_query"
}

mysql_count_tables() {
    dc exec -T db sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -N -B -u"$MYSQL_USER" "$MYSQL_DATABASE" -e "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_type = '\''BASE TABLE'\'';"'
}

mysql_count_views() {
    dc exec -T db sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -N -B -u"$MYSQL_USER" "$MYSQL_DATABASE" -e "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_type = '\''VIEW'\'';"'
}

detect_dbeaver() {
    if command -v dbeaver >/dev/null 2>&1; then
        command -v dbeaver
        return 0
    fi
    local candidates=(
        "/c/Program Files/DBeaver/dbeaver.exe"
        "/c/Program Files (x86)/DBeaver/dbeaver.exe"
    )
    if [[ -n "${LOCALAPPDATA:-}" ]]; then
        local win_local
        win_local="$(cygpath -u "$LOCALAPPDATA" 2>/dev/null || echo "$LOCALAPPDATA")"
        candidates+=("$win_local/DBeaver/dbeaver.exe")
    fi
    for c in "${candidates[@]}"; do
        if [[ -x "$c" || -f "$c" ]]; then
            echo "$c"
            return 0
        fi
    done
    return 1
}

cmd_mysql() {
    local sub="${1:-status}"
    shift || true
    case "$sub" in
        start)
            require_docker || return 1
            require_env || return 1
            dc up -d db
            wait_for_mysql_ready 60
            ;;
        stop)
            require_docker || return 1
            dc stop db
            ok "MySQL stopped safely (churn_mysql_data volume preserved)."
            ;;
        status)
            require_docker || return 1
            require_env 2>/dev/null || true
            header "MySQL Database Status"
            wait_for_mysql_ready 15 || return 1
            local tbls views
            tbls="$(mysql_count_tables 2>/dev/null || echo "?")"
            views="$(mysql_count_views 2>/dev/null || echo "?")"
            ok "Database '$DB_NAME' accessible on host port $DB_HOST_PORT (Tables: $tbls, Views: $views)."
            ;;
        init)
            require_docker || return 1
            require_env || return 1
            wait_for_mysql_ready 30 || return 1
            (cd "$PROJECT_ROOT" && bash "$PROJECT_ROOT/scripts/init_db.sh")
            ;;
        shell)
            require_docker || return 1
            require_env || return 1
            wait_for_mysql_ready 15 || return 1
            info "Opening interactive MySQL shell as '$DB_USER' on '$DB_NAME' (type 'exit' to quit)..."
            dc exec db sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -u"$MYSQL_USER" "$MYSQL_DATABASE"'
            ;;
        databases)
            require_docker || return 1
            wait_for_mysql_ready 15 || return 1
            mysql_exec_query "SHOW DATABASES;"
            ;;
        tables)
            require_docker || return 1
            wait_for_mysql_ready 15 || return 1
            header "Tables in $DB_NAME"
            mysql_exec_query "SELECT table_name AS TableName, table_rows AS ApproxRows FROM information_schema.tables WHERE table_schema = DATABASE() AND table_type = 'BASE TABLE' ORDER BY table_name;"
            ;;
        views)
            require_docker || return 1
            wait_for_mysql_ready 15 || return 1
            header "Views in $DB_NAME"
            mysql_exec_query "SELECT table_name AS ViewName FROM information_schema.tables WHERE table_schema = DATABASE() AND table_type = 'VIEW' ORDER BY table_name;"
            ;;
        query)
            require_docker || return 1
            wait_for_mysql_ready 15 || return 1
            local qtype="${1:-summary}"
            case "$qtype" in
                summary)
                    header "Pipeline Quality & Risk Level Summary"
                    mysql_exec_query "SELECT * FROM v_pipeline_quality;"
                    mysql_exec_query "SELECT * FROM v_risk_level_summary ORDER BY FIELD(risk_level,'critical','high','medium','low');"
                    ;;
                at-risk)
                    header "Top 15 At-Risk Customers (v_customers_at_risk)"
                    mysql_exec_query "SELECT customer_id, risk_level, risk_score, contract, monthly_charge, customer_service_calls_1m, risk_reasons FROM v_customers_at_risk ORDER BY risk_score DESC LIMIT 15;"
                    ;;
                quality)
                    header "Pipeline Quality (v_pipeline_quality)"
                    mysql_exec_query "SELECT * FROM v_pipeline_quality;"
                    ;;
                dlq)
                    header "DLQ Errors Table (dlq_errors)"
                    mysql_exec_query "SELECT error_code, COUNT(*) AS cnt FROM dlq_errors GROUP BY error_code;"
                    ;;
                plans)
                    header "Plan Catalog (plan_catalog)"
                    mysql_exec_query "SELECT * FROM plan_catalog;"
                    ;;
                *)
                    err "Unknown query preset: $qtype"
                    echo "Available presets: summary | at-risk | quality | dlq | plans"
                    return 1
                    ;;
            esac
            ;;
        verify)
            require_docker || return 1
            require_env || return 1
            wait_for_mysql_ready 15 || return 1
            local py
            py="$(find_python)" || { err "Python is required for verify_pipeline.py"; return 1; }
            info "Running scripts/verify_pipeline.py..."
            (cd "$PROJECT_ROOT" && "$py" "scripts/verify_pipeline.py" "$@")
            ;;
        logs)
            require_docker || return 1
            dc logs --tail 80 db
            ;;
        connection-info)
            require_env 2>/dev/null || true
            local db_state="stopped"
            if require_docker >/dev/null 2>&1 && is_service_running db; then
                db_state="$(get_container_health db)"
            fi
            header "MySQL Connection Info (DBeaver / MySQL Workbench)"
            cat <<EOF
  Connection Type : MySQL (MySQL 8+)
  Host (from PC)  : 127.0.0.1 (or localhost)
  Port (from PC)  : $DB_HOST_PORT  (from .env DB_HOST_PORT, maps to container 3306)
  Database        : $DB_NAME  (from .env DB_NAME)
  Username        : $DB_USER  (from .env DB_USER)
  Password Source : .env -> DB_PASSWORD  (never printed here for security)
  Container State : $db_state
  Driver Note     : Enable 'allowPublicKeyRetrieval=true' & 'useSSL=false' in DBeaver Driver Properties for local dev.
EOF
            ;;
        dbeaver)
            require_env 2>/dev/null || true
            cmd_mysql connection-info
            printf "\n"
            local dbeaver_bin
            if dbeaver_bin="$(detect_dbeaver)"; then
                ok "DBeaver detected at: $dbeaver_bin"
                if require_docker >/dev/null 2>&1 && ! is_service_running db; then
                    warn "MySQL container 'db' is not running. Start it with './manage.sh mysql start' before connecting."
                fi
                info "Launching DBeaver in background..."
                "$dbeaver_bin" >/dev/null 2>&1 &
            else
                warn "DBeaver Community Edition was not found in standard installation paths."
                echo "  Download URL : https://dbeaver.io/download/"
                echo "  Guide        : docs/DBEAVER_DATABASE_GUIDE.md"
            fi
            ;;
        *)
            err "Unknown mysql subcommand: $sub"
            echo "Usage: ./manage.sh mysql {start|stop|status|init|shell|databases|tables|views|query [summary|at-risk|quality|dlq|plans]|verify|logs|connection-info|dbeaver}"
            return 1
            ;;
    esac
}

# ------------------------------------------------------------------------------
# 6. Producer Management
# ------------------------------------------------------------------------------
producer_is_running() {
    [[ -f "$PRODUCER_PID_FILE" ]] || return 1
    local pid
    pid="$(cat "$PRODUCER_PID_FILE" 2>/dev/null || true)"
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
        return 0
    fi
    # Clean up stale PID file when process is no longer alive
    rm -f "$PRODUCER_PID_FILE"
    return 1
}

producer_status_brief() {
    if producer_is_running; then
        ok "Managed Producer is RUNNING (PID: $(cat "$PRODUCER_PID_FILE"))"
    else
        info "Managed Producer is not running."
    fi
}

producer_stop_quiet() {
    if producer_is_running; then
        local pid
        pid="$(cat "$PRODUCER_PID_FILE")"
        info "Stopping managed Producer (PID: $pid)..."
        kill "$pid" 2>/dev/null || true
        sleep 1
        rm -f "$PRODUCER_PID_FILE"
        ok "Producer stopped."
    fi
}

cmd_producer() {
    local sub="${1:-status}"
    shift || true
    case "$sub" in
        run)
            local py
            py="$(find_python)" || { err "Python is required to run producer/producer.py."; return 1; }
            if [[ ! -f "$PROJECT_ROOT/data/raw/churn_raw.csv" ]]; then
                err "Dataset not found: $PROJECT_ROOT/data/raw/churn_raw.csv"
                err "See data/README.md for dataset placement instructions."
                return 1
            fi
            if ! "$py" -c "import kafka" >/dev/null 2>&1; then
                err "Python package 'kafka' (kafka-python) is not installed."
                err "Install dependencies with: pip install -r producer/requirements.txt"
                return 1
            fi
            require_docker || return 1
            info "Ensuring Kafka is running for the producer..."
            dc up -d kafka || return 1
            wait_for_kafka_ready 90 || return 1
            ensure_kafka_topics || return 1

            local bg=0
            local pass_args=()
            while [[ $# -gt 0 ]]; do
                case "$1" in
                    --background) bg=1 ;;
                    --rate)
                        [[ -n "${2:-}" ]] || { err "--rate requires a numeric value."; return 1; }
                        pass_args+=("--rate" "$2")
                        shift
                        ;;
                    --inject-errors)
                        pass_args+=("--inject-errors")
                        ;;
                    *)
                        err "Unsupported producer flag: $1"
                        echo "Supported flags (from producer/producer.py): --rate <N>, --inject-errors, --background"
                        return 1
                        ;;
                esac
                shift
            done

            if producer_is_running; then
                warn "A managed Producer is already running (PID: $(cat "$PRODUCER_PID_FILE")). Stop it first."
                return 1
            fi

            if (( bg == 1 )); then
                ensure_state_dir
                info "Starting Producer in background (logs: $PRODUCER_LOG_FILE)..."
                (
                    cd "$PROJECT_ROOT" && nohup "$py" "producer/producer.py" "${pass_args[@]}" >"$PRODUCER_LOG_FILE" 2>&1 &
                    echo $! >"$PRODUCER_PID_FILE"
                )
                ok "Producer started (PID: $(cat "$PRODUCER_PID_FILE"))."
            else
                info "Starting Producer in foreground (Ctrl+C to stop)..."
                (cd "$PROJECT_ROOT" && "$py" "producer/producer.py" "${pass_args[@]}")
            fi
            ;;
        status)
            header "Python Producer Status"
            producer_status_brief
            echo "Supported CLI flags in producer/producer.py: --rate <N> (default 10), --inject-errors"
            ;;
        stop)
            if producer_is_running; then
                producer_stop_quiet
            else
                warn "No managed background Producer process is running."
            fi
            ;;
        logs)
            if [[ -f "$PRODUCER_LOG_FILE" ]]; then
                tail -n 60 "$PRODUCER_LOG_FILE"
            else
                warn "No background Producer log found at $PRODUCER_LOG_FILE."
            fi
            ;;
        *)
            err "Unknown producer subcommand: $sub"
            echo "Usage: ./manage.sh producer {run [--rate N] [--inject-errors] [--background]|status|stop|logs}"
            return 1
            ;;
    esac
}

# ------------------------------------------------------------------------------
# 7. Grafana & Monitoring URLs
# ------------------------------------------------------------------------------
probe_http() {
    local url="$1"
    if ! command -v curl >/dev/null 2>&1; then
        echo "curl-missing"
        return 0
    fi
    local code
    code="$(curl -sk -o /dev/null -w "%{http_code}" --max-time 2 "$url" 2>/dev/null)"
    [[ -n "$code" ]] || code="000"
    echo "$code"
}

cmd_monitoring() {
    local sub="${1:-urls}"
    case "$sub" in
        start)
            require_docker || return 1
            require_env || return 1
            info "Starting MySQL and Grafana. The provisioned MySQL datasource and dashboard load automatically."
            dc up -d db grafana || return 1
            wait_for_mysql_ready 90 || return 1
            local elapsed=0 code="000"
            while (( elapsed < 90 )); do
                code="$(probe_http http://localhost:3000/api/health)"
                [[ "$code" == "200" ]] && break
                sleep 3
                (( elapsed += 3 ))
            done
            if [[ "$code" != "200" ]]; then
                err "Grafana did not become healthy within 90 seconds (HTTP $code)."
                dc logs --tail 40 grafana || true
                return 1
            fi
            ok "Grafana is ready at http://localhost:3000. Churn MySQL datasource and dashboard are provisioned automatically."
            ;;
        stop)
            require_docker || return 1
            dc stop grafana
            ok "Grafana stopped. MySQL and all persistent data remain untouched."
            ;;
        restart)
            require_docker || return 1
            dc restart grafana
            ok "Grafana restarted. Provisioned datasource and dashboard will be reloaded."
            ;;
        urls)
            require_env 2>/dev/null || true
            header "Web UIs & Monitoring Endpoints"
            local g_code k_code n_code sm_code sw_code
            g_code="$(probe_http http://localhost:3000/api/health)"
            k_code="$(probe_http http://localhost:8090)"
            n_code="$(probe_http https://localhost:8443/nifi/)"
            sm_code="$(probe_http http://localhost:8080)"
            sw_code="$(probe_http http://localhost:8081)"

            printf "  %-16s | %-28s | HTTP: %-5s | %s\n" "Grafana"        "http://localhost:3000"       "$g_code"  "Dashboard + Churn MySQL datasource provisioned automatically."
            printf "  %-16s | %-28s | HTTP: %-5s | %s\n" "Kafka UI"       "http://localhost:8090"       "$k_code"  "Browse churn.raw, churn.clean, churn.dlq."
            printf "  %-16s | %-28s | HTTP: %-5s | %s\n" "NiFi UI"        "https://localhost:8443/nifi" "$n_code"  "Login: $NIFI_USERNAME (.env). Verify flow separately."
            printf "  %-16s | %-28s | HTTP: %-5s | %s\n" "Spark Master"   "http://localhost:8080"       "$sm_code" "Spark Master status."
            printf "  %-16s | %-28s | HTTP: %-5s | %s\n" "Spark Worker"   "http://localhost:8081"       "$sw_code" "Spark Worker status."
            printf "\n"
            warn "HTTP status checks confirm reachability only; they do not prove that the pipeline is processing records."
            ;;
        *)
            err "Unknown monitoring subcommand: $sub"
            echo "Usage: ./manage.sh monitoring {start|stop|restart|urls}"
            return 1
            ;;
    esac
}

# ------------------------------------------------------------------------------
# 8. Diagnostics & Overall Health Check
# ------------------------------------------------------------------------------
cmd_health() {
    header "Comprehensive Pipeline Diagnostics & Health Check"
    local failures=0

    # 1. Docker & Compose
    if require_docker >/dev/null 2>&1; then
        ok "Docker Engine & Compose v2 available."
    else
        err "Docker Engine or Compose v2 unavailable."
        return 1
    fi

    # 2. .env & Compose file
    if require_env >/dev/null 2>&1 && dc config --quiet 2>/dev/null; then
        ok ".env and docker-compose.yml validated."
    else
        err ".env missing/incomplete or docker-compose.yml invalid."
        (( failures++ ))
    fi

    # 3. Dataset
    if [[ -f "$PROJECT_ROOT/data/raw/churn_raw.csv" ]]; then
        ok "Dataset file exists: data/raw/churn_raw.csv"
    else
        warn "Dataset missing: data/raw/churn_raw.csv"
    fi

    # 4. Container states
    local containers=(kafka kafka-ui nifi spark-master spark-worker db grafana)
    for c in "${containers[@]}"; do
        local st
        st="$(get_container_health "$c")"
        if [[ "$st" == "healthy" || "$st" == "running" ]]; then
            ok "Container '$c' state: $st"
        else
            err "Container '$c' state: $st"
            (( failures++ ))
        fi
    done

    # 5. Kafka broker & topics
    if is_service_running kafka && dc exec -T kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server kafka:9092 >/dev/null 2>&1; then
        ok "Kafka broker reachable at kafka:9092."
        local topic_list
        topic_list="$(dc exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list 2>/dev/null || true)"
        for t in "$TOPIC_RAW" "$TOPIC_CLEAN" "$TOPIC_DLQ"; do
            if grep -Fxq "$t" <<< "$topic_list"; then
                ok "Kafka topic present: $t"
            else
                err "Kafka topic missing: $t (run './manage.sh kafka create-topics')"
                (( failures++ ))
            fi
        done
    else
        err "Kafka broker not ready; skipping topic check."
        (( failures++ ))
    fi

    # 6. NiFi reachability
    local nifi_code
    nifi_code="$(probe_http https://localhost:8443/nifi/)"
    if [[ "$nifi_code" == "200" || "$nifi_code" == "302" ]]; then
        ok "NiFi HTTPS endpoint reachable (HTTP $nifi_code). [MANUAL VERIFICATION REQUIRED for flow state]"
    else
        warn "NiFi HTTPS endpoint returned HTTP $nifi_code."
    fi

    # 7. Spark cluster & app
    local app_id
    app_id="$(spark_find_active_app_id 2>/dev/null || true)"
    if [[ -n "$app_id" ]]; then
        ok "Spark Streaming App '$SPARK_APP_NAME' active (App ID: $app_id)."
    else
        warn "Spark Streaming App '$SPARK_APP_NAME' is NOT running (submit via './manage.sh spark submit')."
    fi

    # 8. MySQL connectivity & schema
    if is_service_running db && dc exec -T db sh -c 'mysqladmin ping -h 127.0.0.1 -u root -p"$MYSQL_ROOT_PASSWORD" --silent' >/dev/null 2>&1; then
        local tbls views
        tbls="$(mysql_count_tables 2>/dev/null || echo 0)"
        views="$(mysql_count_views 2>/dev/null || echo 0)"
        if [[ "$tbls" -ge 10 && "$views" -ge 5 ]]; then
            ok "MySQL reachable and schema initialized ($tbls tables, $views views in '$DB_NAME')."
        else
            err "MySQL reachable, but schema incomplete ($tbls tables, $views views; expected 10 tables, 5 views)."
            (( failures++ ))
        fi
    else
        err "MySQL is not reachable."
        (( failures++ ))
    fi

    # 9. Grafana reachability
    local graf_code
    graf_code="$(probe_http http://localhost:3000/api/health)"
    if [[ "$graf_code" == "200" ]]; then
        ok "Grafana API healthy (HTTP 200). [MANUAL VERIFICATION REQUIRED for dashboard panels]"
    else
        warn "Grafana API returned HTTP $graf_code."
    fi

    printf "\n"
    if (( failures > 0 )); then
        err "Health check finished with $failures failure(s)."
        return 1
    fi
    ok "Automated infrastructure health checks passed (see manual verification notes above)."
    return 0
}

# ------------------------------------------------------------------------------
# 9. Help & Interactive Menu
# ------------------------------------------------------------------------------
cmd_help() {
    cat <<'EOF'
Real-Time Customer Churn Analytics — manage.sh

USAGE:
  ./manage.sh                     Launch interactive management menu
  ./manage.sh <command> [args]    Run a direct CLI command

INFRASTRUCTURE & DIAGNOSTICS:
  start                           Start all 7 services, wait for health, verify topics & DB
  stop                            Stop all services safely (preserves all volumes)
  down                            Remove containers safely (WITHOUT -v, preserves volumes)
  restart                         Safe stop followed by start
  status                          Show container states, Spark app, and Producer status
  health                          Run individual component health & schema checks
  validate                        Validate .env and docker-compose.yml syntax
  logs [service]                  Show logs for all services or one service
  stats                           Show Docker container CPU/Memory usage

KAFKA:
  kafka health                    Verify Kafka broker readiness
  kafka start | stop              Start or stop Kafka & Kafka UI
  kafka create-topics             Create churn.raw, churn.clean, churn.dlq (idempotent)
  kafka topics                    List Kafka topics
  kafka describe [topic]          Describe topic partitions and retention.ms
  kafka consume <raw|clean|dlq> [n]  Read up to n messages (default 5)
  kafka logs                      Show Kafka logs

NIFI:
  nifi start | stop | restart     Manage NiFi container
  nifi status                     Check container/UI and show manual flow check steps
  nifi url                        Show NiFi HTTPS URL and username key
  nifi logs                       Show NiFi logs

SPARK:
  spark start | stop-cluster      Start or stop Spark Master & Worker (starts Kafka/MySQL dependencies)
  spark status                    Check cluster, active app ID, and paths
  spark submit [--foreground]     Auto-start dependencies, then submit streaming job (prevents duplicates)
  spark stop                      Stop active streaming app safely (keeps checkpoints)
  spark logs                      Show Spark driver and container logs
  spark checkpoint                Inspect /opt/spark-checkpoints/churn_streaming_v1
  spark golden-test               Run Docker/spark/test_golden.py

MYSQL & DBEAVER:
  mysql start | stop              Start or stop MySQL container
  mysql status                    Check MySQL health and table/view counts
  mysql init                      Run scripts/init_db.sh
  mysql shell                     Open interactive mysql CLI (no password exposed)
  mysql databases                 List databases
  mysql tables | views            List tables with counts or views in churn_db
  mysql query [preset]            Read-only query: summary | at-risk | quality | dlq | plans
  mysql verify [args]             Run scripts/verify_pipeline.py
  mysql connection-info           Show safe DBeaver/Workbench connection settings
  mysql dbeaver                   Show connection info and launch DBeaver if installed
  mysql logs                      Show MySQL logs

PRODUCER & MONITORING:
  producer run [--rate N] [--inject-errors] [--background]
  producer status | stop | logs   Manage background Producer process
  monitoring start|stop|restart  Manage Grafana + MySQL; dashboard is auto-provisioned
  monitoring urls                 Display and probe all 5 Web UIs

EXAMPLES:
  ./manage.sh start
  ./manage.sh spark submit
  ./manage.sh producer run --rate 100 --inject-errors
  ./manage.sh mysql query summary
  ./manage.sh mysql dbeaver
EOF
}

pause_prompt() {
    printf "\nPress Enter to continue..."
    read -r _
}

run_menu_action() {
    # Run command without aborting interactive loop on non-zero return
    "$@" || warn "Operation finished with non-zero exit code ($?)."
    pause_prompt
}

menu_infra() {
    while true; do
        header "1. Project Infrastructure"
        echo "  1) Start all services (orchestrated)"
        echo "  2) Stop all services safely (preserves volumes)"
        echo "  3) Restart all services"
        echo "  4) Show service status"
        echo "  5) Validate .env & docker-compose.yml"
        echo "  6) Show logs (all or one service)"
        echo "  7) Show container resource usage"
        echo "  0) Back to Main Menu"
        printf "Select option: "
        read -r ch
        case "$ch" in
            1) run_menu_action cmd_start ;;
            2) run_menu_action cmd_stop ;;
            3) run_menu_action cmd_restart ;;
            4) run_menu_action cmd_status ;;
            5) run_menu_action cmd_validate ;;
            6)
                printf "Service name (leave empty for all): "
                read -r svc
                run_menu_action cmd_logs "$svc"
                ;;
            7) run_menu_action cmd_stats ;;
            0) return 0 ;;
            *) warn "Invalid selection: $ch" ;;
        esac
    done
}

menu_kafka() {
    while true; do
        header "2. Kafka Management"
        echo "  1) Check Kafka broker health"
        echo "  2) Start Kafka & Kafka UI"
        echo "  3) Stop Kafka & Kafka UI"
        echo "  4) Create required topics (churn.raw, churn.clean, churn.dlq)"
        echo "  5) List existing topics"
        echo "  6) Describe topics & retention configs"
        echo "  7) Consume messages from churn.raw"
        echo "  8) Consume messages from churn.clean"
        echo "  9) Consume messages from churn.dlq"
        echo " 10) Display Kafka logs"
        echo "  0) Back to Main Menu"
        printf "Select option: "
        read -r ch
        case "$ch" in
            1)  run_menu_action cmd_kafka health ;;
            2)  run_menu_action cmd_kafka start ;;
            3)  run_menu_action cmd_kafka stop ;;
            4)  run_menu_action cmd_kafka create-topics ;;
            5)  run_menu_action cmd_kafka topics ;;
            6)  run_menu_action cmd_kafka describe ;;
            7)  run_menu_action cmd_kafka consume raw 5 ;;
            8)  run_menu_action cmd_kafka consume clean 5 ;;
            9)  run_menu_action cmd_kafka consume dlq 5 ;;
            10) run_menu_action cmd_kafka logs ;;
            0)  return 0 ;;
            *)  warn "Invalid selection: $ch" ;;
        esac
    done
}

menu_nifi() {
    while true; do
        header "3. NiFi Management"
        echo "  1) Start NiFi"
        echo "  2) Stop NiFi"
        echo "  3) Restart NiFi"
        echo "  4) Check NiFi status & flow verification guide"
        echo "  5) Show NiFi UI URL"
        echo "  6) Show NiFi logs"
        echo "  0) Back to Main Menu"
        printf "Select option: "
        read -r ch
        case "$ch" in
            1) run_menu_action cmd_nifi start ;;
            2) run_menu_action cmd_nifi stop ;;
            3) run_menu_action cmd_nifi restart ;;
            4) run_menu_action cmd_nifi status ;;
            5) run_menu_action cmd_nifi url ;;
            6) run_menu_action cmd_nifi logs ;;
            0) return 0 ;;
            *) warn "Invalid selection: $ch" ;;
        esac
    done
}

menu_spark() {
    while true; do
        header "4. Spark Management"
        echo "  1) Start Spark Master & Worker"
        echo "  2) Stop Spark cluster"
        echo "  3) Check Spark cluster & application status"
        echo "  4) Submit streaming application (background)"
        echo "  5) Stop streaming application safely"
        echo "  6) Show Spark logs"
        echo "  7) Inspect checkpoint directory"
        echo "  8) Run Golden Scoring Test"
        echo "  0) Back to Main Menu"
        printf "Select option: "
        read -r ch
        case "$ch" in
            1) run_menu_action cmd_spark start ;;
            2) run_menu_action cmd_spark stop-cluster ;;
            3) run_menu_action cmd_spark status ;;
            4) run_menu_action cmd_spark submit ;;
            5) run_menu_action cmd_spark stop ;;
            6) run_menu_action cmd_spark logs ;;
            7) run_menu_action cmd_spark checkpoint ;;
            8) run_menu_action cmd_spark golden-test ;;
            0) return 0 ;;
            *) warn "Invalid selection: $ch" ;;
        esac
    done
}

menu_mysql() {
    while true; do
        header "5. MySQL & DBeaver Management"
        echo "  1) Start MySQL"
        echo "  2) Stop MySQL safely"
        echo "  3) Check MySQL health"
        echo "  4) Open interactive MySQL shell"
        echo "  5) Show databases"
        echo "  6) Show tables & row counts"
        echo "  7) Show views"
        echo "  8) Run read-only diagnostic query (summary)"
        echo "  9) Run verify_pipeline.py invariants check"
        echo " 10) Show safe DBeaver / Workbench connection info"
        echo " 11) Launch DBeaver (or show download instructions)"
        echo " 12) Display MySQL logs"
        echo "  0) Back to Main Menu"
        printf "Select option: "
        read -r ch
        case "$ch" in
            1)  run_menu_action cmd_mysql start ;;
            2)  run_menu_action cmd_mysql stop ;;
            3)  run_menu_action cmd_mysql status ;;
            4)  run_menu_action cmd_mysql shell ;;
            5)  run_menu_action cmd_mysql databases ;;
            6)  run_menu_action cmd_mysql tables ;;
            7)  run_menu_action cmd_mysql views ;;
            8)  run_menu_action cmd_mysql query summary ;;
            9)  run_menu_action cmd_mysql verify ;;
            10) run_menu_action cmd_mysql connection-info ;;
            11) run_menu_action cmd_mysql dbeaver ;;
            12) run_menu_action cmd_mysql logs ;;
            0)  return 0 ;;
            *)  warn "Invalid selection: $ch" ;;
        esac
    done
}

menu_producer() {
    while true; do
        header "6. Producer Management"
        echo "  1) Run full dataset replay (foreground, choose rate)"
        echo "  2) Run full dataset replay (background, choose rate)"
        echo "  3) Check Producer status"
        echo "  4) Stop background Producer"
        echo "  5) Display background Producer logs"
        echo "  0) Back to Main Menu"
        printf "Select option: "
        read -r ch
        case "$ch" in
            1|2)
                printf "Replay rate rec/s (10, 100, 1000) [default 100]: "
                read -r rate
                rate="${rate:-100}"
                printf "Inject test errors (--inject-errors)? [y/N]: "
                read -r inj
                local args=(--rate "$rate")
                [[ "$inj" =~ ^[Yy]$ ]] && args+=(--inject-errors)
                [[ "$ch" == "2" ]] && args+=(--background)
                run_menu_action cmd_producer run "${args[@]}"
                ;;
            3) run_menu_action cmd_producer status ;;
            4) run_menu_action cmd_producer stop ;;
            5) run_menu_action cmd_producer logs ;;
            0) return 0 ;;
            *) warn "Invalid selection: $ch" ;;
        esac
    done
}

menu_monitoring() {
    while true; do
        header "7. Grafana & Monitoring"
        echo "  1) Start Grafana + MySQL (dashboard is provisioned automatically)"
        echo "  2) Stop Grafana"
        echo "  3) Restart Grafana"
        echo "  4) Show all monitoring URLs"
        echo "  0) Back to Main Menu"
        printf "Select option: "
        read -r ch
        case "$ch" in
            1) run_menu_action cmd_monitoring start ;;
            2) run_menu_action cmd_monitoring stop ;;
            3) run_menu_action cmd_monitoring restart ;;
            4) run_menu_action cmd_monitoring urls ;;
            0) return 0 ;;
            *) warn "Invalid selection: $ch" ;;
        esac
    done
}

interactive_menu() {
    INTERACTIVE_MODE=1
    load_env_safe 2>/dev/null || true
    while true; do
        header "Real-Time Customer Churn Analytics — Management Console"
        echo "  1) Project Infrastructure"
        echo "  2) Kafka Management"
        echo "  3) NiFi Management"
        echo "  4) Spark Management"
        echo "  5) MySQL & DBeaver Management"
        echo "  6) Producer Management"
        echo "  7) Grafana & Monitoring"
        echo "  8) Diagnostics & Health Checks"
        echo "  9) Help"
        echo "  0) Exit"
        printf "Select category [0-9]: "
        read -r choice || break
        case "$choice" in
            1) menu_infra ;;
            2) menu_kafka ;;
            3) menu_nifi ;;
            4) menu_spark ;;
            5) menu_mysql ;;
            6) menu_producer ;;
            7) menu_monitoring ;;
            8) run_menu_action cmd_health ;;
            9) run_menu_action cmd_help ;;
            0) info "Exiting."; exit 0 ;;
            *) warn "Invalid selection: '$choice'. Please enter 0-9." ;;
        esac
    done
}

# ------------------------------------------------------------------------------
# Main CLI Dispatcher
# ------------------------------------------------------------------------------
main() {
    if [[ $# -eq 0 ]]; then
        interactive_menu
        exit 0
    fi

    local cmd="$1"
    shift
    case "$cmd" in
        help|--help|-h) cmd_help ;;
        start)           cmd_start "$@" ;;
        stop)            cmd_stop "$@" ;;
        down)            cmd_down "$@" ;;
        restart)         cmd_restart "$@" ;;
        status)          cmd_status "$@" ;;
        logs)            cmd_logs "$@" ;;
        validate)        cmd_validate "$@" ;;
        stats)           cmd_stats "$@" ;;
        health)          cmd_health "$@" ;;
        kafka)           cmd_kafka "$@" ;;
        nifi)            cmd_nifi "$@" ;;
        spark)           cmd_spark "$@" ;;
        mysql)           cmd_mysql "$@" ;;
        producer)        cmd_producer "$@" ;;
        monitoring)      cmd_monitoring "$@" ;;
        *)
            err "Unknown command: '$cmd'"
            echo "Run './manage.sh help' to view all supported commands."
            exit 2
            ;;
    esac
}

main "$@"
