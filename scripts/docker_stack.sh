#!/usr/bin/env bash
# Single-host launcher for the harness.
#
# Uses `docker compose` when the Compose plugin is available (single source of
# truth: docker-compose.yml). Otherwise falls back to plain `docker run` with the
# same image, volumes, ports and environment defaults, so the stack still starts
# on Docker CLI installations that ship without Compose.
#
# Usage: scripts/docker_stack.sh {build|up|down|reset|ps|logs}
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
IMAGE="long-running-agent:local"
NET="long-running-agent-net"
DATA_VOL="long-running-agent-harness-data"
TEMPORAL_VOL="long-running-agent-temporal-data"
# Both images can be overridden to build/pull from a registry mirror.
PYTHON_IMAGE="${PYTHON_IMAGE:-python:3.13.5-slim-bookworm}"
TEMPORAL_IMAGE="${TEMPORAL_IMAGE:-temporalio/temporal:1.32.2}"
TEMPORAL_NAME="la-temporal"
API_NAME="la-api"
WORKER_NAME="la-worker"

have_compose() { docker compose version >/dev/null 2>&1; }

# Defaults mirror the `x-app` environment in docker-compose.yml.
app_env() {
    printf '%s\n' \
        -e "TEMPORAL_HOST=temporal:7233" \
        -e "TEMPORAL_NAMESPACE=${TEMPORAL_NAMESPACE:-default}" \
        -e "TEMPORAL_TASK_QUEUE=${TEMPORAL_TASK_QUEUE:-research-agent}" \
        -e "SCHEDULER_WORKFLOW_ID=${SCHEDULER_WORKFLOW_ID:-scheduler-literature}" \
        -e "HARNESS_DATA_DIR=/app/data" \
        -e "HARNESS_API_HOST=0.0.0.0" \
        -e "HARNESS_FORCE_MOCK=${HARNESS_FORCE_MOCK:-1}" \
        -e "SEARCH_PROVIDER=${SEARCH_PROVIDER:-mock}" \
        -e "LLM_PROVIDER=${LLM_PROVIDER:-mock}" \
        -e "LLM_API_KEY=${LLM_API_KEY:-}" \
        -e "LLM_MODEL=${LLM_MODEL:-deepseek-chat}" \
        -e "LLM_BASE_URL=${LLM_BASE_URL:-https://api.deepseek.com}" \
        -e "MAX_CONCURRENCY=${MAX_CONCURRENCY:-4}" \
        -e "MAX_PER_USER=${MAX_PER_USER:-2}" \
        -e "QUEUE_LIMIT=${QUEUE_LIMIT:-40}" \
        -e "MAX_STEPS=${MAX_STEPS:-40}" \
        -e "DEFAULT_DEADLINE_SECONDS=${DEFAULT_DEADLINE_SECONDS:-600}"
}

wait_temporal() {
    for _ in $(seq 1 60); do
        if docker exec "$TEMPORAL_NAME" temporal operator cluster health \
            --address 127.0.0.1:7233 >/dev/null 2>&1; then
            return 0
        fi
        sleep 1
    done
    echo "temporal did not become healthy; see: docker logs $TEMPORAL_NAME" >&2
    return 1
}

plain_build() {
    docker build --build-arg "PYTHON_IMAGE=$PYTHON_IMAGE" -t "$IMAGE" "$ROOT"
}

start_temporal() {
    docker network inspect "$NET" >/dev/null 2>&1 || docker network create "$NET" >/dev/null
    docker volume create "$TEMPORAL_VOL" >/dev/null
    docker rm -f "$TEMPORAL_NAME" >/dev/null 2>&1 || true
    docker run -d --name "$TEMPORAL_NAME" --network "$NET" --network-alias temporal \
        --restart unless-stopped \
        -p 7233:7233 -p 8233:8233 -v "$TEMPORAL_VOL":/data "$TEMPORAL_IMAGE" \
        server start-dev --ip 0.0.0.0 --port 7233 --ui-port 8233 --db-filename /data/temporal.db >/dev/null
    wait_temporal
}

plain_up() {
    plain_build
    docker rm -f "$API_NAME" "$WORKER_NAME" >/dev/null 2>&1 || true
    docker volume create "$DATA_VOL" >/dev/null
    start_temporal
    # shellcheck disable=SC2046  # word-split the generated -e flags
    docker run -d --name "$API_NAME" --network "$NET" --network-alias api \
        --restart unless-stopped -p 8000:8000 -v "$DATA_VOL":/app/data \
        $(app_env) "$IMAGE" python -m src.api_server >/dev/null
    # shellcheck disable=SC2046
    docker run -d --name "$WORKER_NAME" --network "$NET" --network-alias worker \
        --restart unless-stopped -v "$DATA_VOL":/app/data \
        $(app_env) "$IMAGE" python -m src.worker >/dev/null
    echo "stack up: API http://127.0.0.1:8000  Temporal UI http://127.0.0.1:8233"
}

plain_temporal() {
    start_temporal
    echo "temporal up: http://127.0.0.1:8233"
}

plain_down() {
    docker rm -f "$API_NAME" "$WORKER_NAME" "$TEMPORAL_NAME" >/dev/null 2>&1 || true
    echo "stack stopped (volumes kept; use 'reset' to delete state)"
}

plain_reset() {
    plain_down
    docker volume rm "$DATA_VOL" "$TEMPORAL_VOL" >/dev/null 2>&1 || true
    docker network rm "$NET" >/dev/null 2>&1 || true
    echo "volumes and network deleted"
}

plain_ps() { docker ps --filter "name=la-" --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"; }

plain_logs() {
    docker logs --tail=20 -f "$API_NAME" &
    docker logs --tail=20 -f "$WORKER_NAME" &
    docker logs --tail=20 -f "$TEMPORAL_NAME" &
    wait
}

cd "$ROOT"
case "${1:-up}" in
    build)
        if have_compose; then docker compose build; else plain_build; fi ;;
    up)
        if have_compose; then docker compose up -d --build; else plain_up; fi ;;
    down)
        if have_compose; then docker compose down; else plain_down; fi ;;
    reset)
        if have_compose; then docker compose down -v; else plain_reset; fi ;;
    ps)
        if have_compose; then docker compose ps; else plain_ps; fi ;;
    temporal)
        if have_compose; then docker compose up -d --wait temporal; else plain_temporal; fi ;;
    logs)
        if have_compose; then docker compose logs -f --tail=100; else plain_logs; fi ;;
    exp|test)
        # One-off container on the same network/volumes. `exp` (experiments and the
        # integration suite) starts its own API + worker and writes artifacts to the
        # host ./data and ./report; `test` runs pytest in the image.
        kind="$1"
        shift
        if [ "$kind" = "exp" ]; then
            if ! docker inspect -f '{{.State.Running}}' "$TEMPORAL_NAME" 2>/dev/null | grep -q true; then
                echo "start the stack first: make docker-up" >&2
                exit 1
            fi
            # Run as the host uid/gid so artifacts written into the bind mounts are
            # owned by the user, not by the image's uid 1000.
            exec docker run --rm --network "$NET" --user "$(id -u):$(id -g)" \
                -v "$ROOT/data:/app/data" -v "$ROOT/report:/app/report" \
                -e HARNESS_API_PORT=9000 $(app_env) \
                "$IMAGE" python -m "$@"
        fi
        exec docker run --rm $(app_env) "$IMAGE" python -m pytest "$@" ;;
    *)
        echo "usage: $0 {build|up|temporal|down|reset|ps|logs|exp <module>|test <pytest args>}" >&2
        exit 2 ;;
esac
