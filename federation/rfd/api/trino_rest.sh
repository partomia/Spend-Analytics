#!/usr/bin/env bash
# Run SQL on federal-trino through Trino's REST API (client protocol: POST /v1/statement, then GET nextUri
# until it is gone). Shows that any HTTP client can read the federated data products, with the caller's
# own Ranger policies (masks, row filters) applied.
#
#   federation/rfd/api/trino_rest.sh manager "SELECT current_user"
#   federation/rfd/api/trino_rest.sh analyst "SELECT customer_id, email, credit_card FROM oracle.fed_demo.customer_profile WHERE customer_id IN (1, 51)"
#
# manager = TRINO_USER / TRINO_PASSWORD, analyst = FED_ANALYST_USER / FED_ANALYST_WORKLOAD_PASSWORD (from .env).
# The password goes to curl through a process substitution (-K), never on the command line; nothing secret is
# printed. Needs curl and jq. Run from anywhere: the script finds the repo's .env itself.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"
set -a; source "$ROOT/.env"; set +a

who="${1:?usage: trino_rest.sh manager|analyst \"SQL\"}"
sql="${2:?usage: trino_rest.sh manager|analyst \"SQL\"}"
case "$who" in
  manager) user="$TRINO_USER"; pass="$TRINO_PASSWORD" ;;
  analyst) user="$FED_ANALYST_USER"; pass="${FED_ANALYST_WORKLOAD_PASSWORD:-${FED_ANALYST_PASSWORD:-}}" ;;
  *) echo "first argument: manager or analyst" >&2; exit 2 ;;
esac

auth() { printf 'user = "%s:%s"\n' "$user" "$pass"; }

# 1. Submit: the answer is a query id and a nextUri (state QUEUED); rows come on the following calls.
resp=$(curl -sS -X POST "https://$TRINO_HOST:${TRINO_PORT:-443}/v1/statement" -K <(auth) \
  -H "X-Trino-User: $user" -H "X-Trino-Catalog: iceberg" -H "X-Trino-Schema: rsingh_spend_anl_fed" \
  -H "X-Trino-Source: rest-demo" --data-binary "$sql")
echo "query id: $(jq -r .id <<<"$resp")   user: $user"

# 2. Follow nextUri until it disappears; print the columns once, then every row as it arrives.
cols_done=0; rows=0
while :; do
  err=$(jq -r '.error.message // empty' <<<"$resp")
  [ -n "$err" ] && { echo "ERROR: $err"; exit 1; }
  if [ "$cols_done" = 0 ] && [ "$(jq 'has("columns")' <<<"$resp")" = true ]; then
    jq -r '[.columns[].name] | @tsv' <<<"$resp"; cols_done=1
  fi
  if [ "$(jq 'has("data")' <<<"$resp")" = true ]; then
    jq -r '.data[] | map(tostring) | @tsv' <<<"$resp"
    rows=$((rows + $(jq '.data | length' <<<"$resp")))
  fi
  next=$(jq -r '.nextUri // empty' <<<"$resp")
  [ -z "$next" ] && break
  resp=$(curl -sS "$next" -K <(auth) -H "X-Trino-User: $user")
done
jq -r --arg r "$rows" '"state: \(.stats.state)   rows: \($r)   elapsed: \(.stats.elapsedTimeMillis) ms   cpu: \(.stats.cpuTimeMillis) ms"' <<<"$resp"
