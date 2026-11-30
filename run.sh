#!/usr/bin/env bash
# Starts the API from the project root using the .venv312 environment.
cd "$(dirname "$0")" || exit 1
export SYMBOL_SYNC_ENABLED="${SYMBOL_SYNC_ENABLED:-false}"
export OPTION_VOLUME_SYNC_ENABLED="${OPTION_VOLUME_SYNC_ENABLED:-false}"
exec ./.venv312/Scripts/python.exe -m uvicorn app.main:app --reload --port 8001 "$@"
