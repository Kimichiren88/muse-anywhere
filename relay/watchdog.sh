#!/bin/bash
# Watchdog Muse API: hidupkan semula server dan vm-client (dan shim proxy
# kalau anda laluinya) bila mana-mana mati. Dijalankan setiap 5 minit
# melalui cron. Log ke watchdog.log (hanya bila ada peristiwa).
#
# Pemboleh ubah (set dalam cron atau sebelum panggil):
#   RELAY_URL  wss://<worker-anda>.workers.dev/__relay/connect (wajib untuk vm-client)
#   RELAY_PROXY http://127.0.0.1:18080  (kosongkan "" kalau internet direct)
#   MUSE_API_DIR   folder server/ (lalai: <repo>/server)
#   RELAY_DIR      folder relay/ (lalai: folder skrip ini)

set -u
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(dirname "$SCRIPT_DIR")"
MUSE_API_DIR="${MUSE_API_DIR:-$REPO_DIR/server}"
RELAY_DIR="${RELAY_DIR:-$SCRIPT_DIR}"
RELAY_URL="${RELAY_URL:-}"
RELAY_PROXY="${RELAY_PROXY:-http://127.0.0.1:18080}"
LOG="$RELAY_DIR/watchdog.log"

log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*" >> "$LOG"; }

# 1. Shim proxy (127.0.0.1:18080) — hanya kalau RELAY_PROXY tetapkannya.
#    Kalau internet anda direct, kosongkan RELAY_PROXY dan langkau bahagian ini.
if [ -n "$RELAY_PROXY" ]; then
    if ! ss -tln 2>/dev/null | grep -q '127.0.0.1:18080'; then
        log "shim mati — hidupkan semula (perlukan proxy.py + env HTTPS_PROXY)"
        # Sesuaikan laluan ini dengan proxy tempatan anda, cth:
        # cd ~/proxy && setsid nohup python3 proxy.py > proxy-shim.log 2>&1 < /dev/null & disown
        log "shim: tiada arahan auto-start dalam repo ini — hidupkan manual"
    fi
fi

# 2. Server API Muse (127.0.0.1:8787)
if ! curl -s -m 5 http://127.0.0.1:8787/health >/dev/null 2>&1; then
    log "muse-api mati — hidupkan semula"
    cd "$MUSE_API_DIR" || exit 1
    setsid nohup python3 server.py > server.log 2>&1 < /dev/null & disown
    sleep 3
    if curl -s -m 5 http://127.0.0.1:8787/health >/dev/null 2>&1; then
        log "muse-api hidup semula"
    else
        log "muse-api GAGAL hidup (semak server.log)"
    fi
fi

# 3. vm-client (sambungan WSS ke Worker)
if ! pgrep -f 'vm-client.py' >/dev/null 2>&1; then
    if [ -z "$RELAY_URL" ]; then
        log "vm-client mati — RELAY_URL tidak diset, tidak dapat hidupkan semula"
    else
        log "vm-client mati — hidupkan semula"
        cd "$RELAY_DIR" || exit 1
        RELAY_URL="$RELAY_URL" RELAY_PROXY="$RELAY_PROXY" UPSTREAM='http://127.0.0.1:8787' \
            setsid nohup python3 vm-client.py > vm-client.log 2>&1 < /dev/null & disown
        sleep 5
        if pgrep -f 'vm-client.py' >/dev/null 2>&1; then
            log "vm-client hidup semula"
        else
            log "vm-client GAGAL hidup (semak vm-client.log)"
        fi
    fi
fi

# 4. Semak status relay awam (sekali-sekala, jangan bising kalau ok)
if [ -n "$RELAY_URL" ]; then
    PUBLIC_URL="${RELAY_URL#wss://}"
    PUBLIC_URL="https://${PUBLIC_URL%%/__relay/connect}"
    STATUS="$(curl -s -m 10 "$PUBLIC_URL/__relay/status" 2>/dev/null)"
    case "$STATUS" in
        *'"connected":true'*) ;;
        *) log "status relay awam tidak connected: $STATUS" ;;
    esac
fi
