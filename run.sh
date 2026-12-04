#!/bin/bash
# Mula server API Muse (127.0.0.1:8787).
# Pastikan server/.env sudah diisi (salin dari .env.example dahulu).
set -e
cd "$(dirname "${BASH_SOURCE[0]}")/server"
exec python3 server.py
