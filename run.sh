#!/bin/bash
# Mula server API Muse (127.0.0.1:8787).
# Make sure server/.env is filled in (copy from .env.example first).
set -e
cd "$(dirname "${BASH_SOURCE[0]}")/server"
exec python3 server.py
