#!/bin/bash
# Muse API watchdog: restart the server and the vm-client (and the proxy
# shim if you route through one) whenever any of them dies. Run every
# 5 minutes via cron. Logs to watchdog.log (only when something happens).
#
# Variables (set in the cron or before calling):
#   RELAY_URL  wss://<your-worker>.workers.dev/__relay/connect (required for vm-client)
#   RELAY_PROXY http://127.0.0.1:18080  (set "" for direct internet)
#   MUSE_API_DIR   server/ folder (default: <repo>/server)
#   RELAY_DIR      relay/ folder (default: this script's folder)

set -u
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(dirname "$SCRIPT_DIR")"
MUSE_API_DIR="${MUSE_API_DIR:-$REPO_DIR/server}"
RELAY_DIR="${RELAY_DIR:-$SCRIPT_DIR}"
RELAY_URL="${RELAY_URL:-}"
RELAY_PROXY="${RELAY_PROXY:-http://127.0.0.1:18080}"
LOG="$RELAY_DIR/watchdog.log"

log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*" >> "$LOG"; }

# 1. Proxy shim (127.0.0.1:18080) — only if RELAY_PROXY sets it.
#    For direct internet, empty RELAY_PROXY and skip this section.
if [ -n "$RELAY_PROXY" ]; then
    if ! ss -tln 2>/dev/null | grep -q '127.0.0.1:18080'; then
        log "shim dead — restarting (needs proxy.py + HTTPS_PROXY env)"
        # Adapt this path to your local proxy, e.g.:
        # cd ~/proxy && setsid nohup python3 proxy.py > proxy-shim.log 2>&1 < /dev/null & disown
        log "shim: no auto-start command in this repo — start it manually"
    fi
fi

# 2. Muse API server (127.0.0.1:8787)
if ! curl -s -m 5 http://127.0.0.1:8787/health >/dev/null 2>&1; then
    log "muse-api dead — restarting"
    cd "$MUSE_API_DIR" || exit 1
    setsid nohup python3 server.py > server.log 2>&1 < /dev/null & disown
    sleep 3
    if curl -s -m 5 http://127.0.0.1:8787/health >/dev/null 2>&1; then
        log "muse-api back up"
    else
        log "muse-api FAILED to start (check server.log)"
    fi
fi

# 3. vm-client (WSS connection to the Worker)
if ! pgrep -f 'vm-client.py' >/dev/null 2>&1; then
    if [ -z "$RELAY_URL" ]; then
        log "vm-client dead — RELAY_URL not set, cannot restart"
    else
        log "vm-client dead — restarting"
        cd "$RELAY_DIR" || exit 1
        RELAY_URL="$RELAY_URL" RELAY_PROXY="$RELAY_PROXY" UPSTREAM='http://127.0.0.1:8787' \
            setsid nohup python3 vm-client.py > vm-client.log 2>&1 < /dev/null & disown
        sleep 5
        if pgrep -f 'vm-client.py' >/dev/null 2>&1; then
            log "vm-client back up"
        else
            log "vm-client FAILED to start (check vm-client.log)"
        fi
    fi
fi

# 4. Check the public relay status (occasionally; stay quiet when ok)
if [ -n "$RELAY_URL" ]; then
    PUBLIC_URL="${RELAY_URL#wss://}"
    PUBLIC_URL="https://${PUBLIC_URL%%/__relay/connect}"
    STATUS="$(curl -s -m 10 "$PUBLIC_URL/__relay/status" 2>/dev/null)"
    case "$STATUS" in
        *'"connected":true'*) ;;
        *) log "public relay status not connected: $STATUS" ;;
    esac
fi
