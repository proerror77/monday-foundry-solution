#!/usr/bin/env bash
# Workstation CLI environment helper for unified MDN Foundry (MondayV2 on http://127.0.0.1:4780).
# Usage:
#   source foundry_env.sh [operator|research|evaluator]
# Loads 0600 credential files from ~/.config/monday/ without ever printing secret values.
_monday_role="${1:-operator}"
_monday_cfg="${HOME}/.config/monday"

export FOUNDRY_URL="${FOUNDRY_URL:-http://127.0.0.1:4780}"
export FOUNDRY_ORG="${FOUNDRY_ORG:-monday}"
export FOUNDRY_ONTOLOGY="${FOUNDRY_ONTOLOGY:-MondayV2}"
export FOUNDRY_INVENTORY_SECRET_REF="${FOUNDRY_INVENTORY_SECRET_REF:-inventory-reader}"

case "$_monday_role" in
  operator)
    export FOUNDRY_TOKEN_FILE="${FOUNDRY_TOKEN_FILE:-${_monday_cfg}/foundry-operator.token}"
    if [[ -z "${FOUNDRY_INVENTORY_DATABASE_URL:-}" && -r "${_monday_cfg}/inventory-writer.dsn" ]]; then
      FOUNDRY_INVENTORY_DATABASE_URL="$(tr -d '\r\n' < "${_monday_cfg}/inventory-writer.dsn")"
      export FOUNDRY_INVENTORY_DATABASE_URL
    fi
    ;;
  research)
    export FOUNDRY_TOKEN_FILE="${_monday_cfg}/foundry-research.token"
    unset FOUNDRY_INVENTORY_DATABASE_URL
    ;;
  evaluator)
    export FOUNDRY_TOKEN_FILE="${_monday_cfg}/foundry-evaluator.token"
    unset FOUNDRY_INVENTORY_DATABASE_URL
    ;;
  *)
    echo "Unknown MondayV2 role: $_monday_role (expected: operator|research|evaluator)" >&2
    return 1 2>/dev/null || exit 1
    ;;
esac

unset _monday_role _monday_cfg
