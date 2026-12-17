#!/usr/bin/env bash
# Walk through the data product API (dataproduct_api.py) with GET, PUT, POST and DELETE, as the manager and as
# the analyst, so the same URL returns clear data to one and masked, filtered data to the other.
#
#   federation/rfd/api/dataproduct_demo.sh               (gateway on http://127.0.0.1:8088)
#   API=https://<host> federation/rfd/api/dataproduct_demo.sh
#
# Logins come from .env through curl -K process substitution: never on the command line, never printed.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"
set -a; source "$ROOT/.env"; set +a
API="${API:-http://127.0.0.1:8088}"
APASS="${FED_ANALYST_WORKLOAD_PASSWORD:-${FED_ANALYST_PASSWORD:-}}"

mgr() { curl -sS -K <(printf 'user = "%s:%s"\n' "$TRINO_USER" "$TRINO_PASSWORD") "$@"; }
ana() { curl -sS -K <(printf 'user = "%s:%s"\n' "$FED_ANALYST_USER" "$APASS") "$@"; }
step() { printf '\n=== %s\n' "$*"; }

step "GET /v1/products (catalogue)"
mgr "$API/v1/products" | jq -r '.[] | "\(.name)\t\(.description)"'

step "GET /v1/customers/51 as manager ($TRINO_USER)"
mgr "$API/v1/customers/51" | jq -c '.customer'
step "GET /v1/customers/51 as analyst ($FED_ANALYST_USER)"
ana "$API/v1/customers/51" | jq -c '.customer'
step "GET /v1/customers/1 as analyst (not in the analyst's US row filter)"
ana -w ' HTTP %{http_code}\n' "$API/v1/customers/1"

step "GET /v1/products/customers-by-state/data?state=Maharashtra&limit=3 as manager, then analyst"
mgr "$API/v1/products/customers-by-state/data?state=Maharashtra&limit=3" | jq -r '.rows[] | @tsv'
ana "$API/v1/products/customers-by-state/data?state=Maharashtra&limit=3" | jq -r '.rows[] | @tsv'

step "PUT /v1/products/merchant-by-category as manager (define a new product)"
mgr -X PUT -H 'Content-Type: application/json' -w ' HTTP %{http_code}\n' "$API/v1/products/merchant-by-category" -d '{
  "description": "Online merchants of one category (MySQL)",
  "sql": "SELECT merchant_id, name, city, acquirer FROM mysql.fed_demo.merchant_master WHERE category = :category AND is_online = 1 ORDER BY merchant_id LIMIT :limit",
  "params": {"category": {"type": "varchar", "default": "DINING"}, "limit": {"type": "integer", "default": 5}}}'
step "GET it back, then run it as the analyst"
ana "$API/v1/products/merchant-by-category/data?category=TRAVEL&limit=3" | jq -r '.rows[] | @tsv'
step "PUT as analyst (not an API admin)"
ana -X PUT -H 'Content-Type: application/json' -w ' HTTP %{http_code}\n' "$API/v1/products/x" \
  -d '{"description":"x","sql":"SELECT 1"}'

step "POST /v1/queries (D3 zone-spend-tiers, asynchronous) as analyst, then GET until FINISHED"
loc=$(ana -X POST -H 'Content-Type: application/json' -D - -o /dev/null "$API/v1/queries" \
  -d '{"product": "zone-spend-tiers", "params": {"zone": "West"}}' | awk -F': ' 'tolower($1)=="location"{print $2}' | tr -d '\r')
echo "202 Accepted, Location: $loc"
while :; do
  r=$(ana "$API$loc"); s=$(jq -r .state <<<"$r"); echo "  state: $s"
  case "$s" in FINISHED|FAILED|CANCELED) break ;; esac; sleep 2
done
jq -r '(.columns | @tsv), (.rows[] | @tsv), "rows: \(.row_count)  trino elapsed: \(.elapsed_ms) ms  query: \(.trino_query_id)"' <<<"$r"

step "POST /v1/queries with SQL the analyst may not read (crm_interactions)"
loc=$(ana -X POST -H 'Content-Type: application/json' -D - -o /dev/null "$API/v1/queries" \
  -d '{"sql": "SELECT count(*) FROM mysql.fed_demo.crm_interactions"}' | awk -F': ' 'tolower($1)=="location"{print $2}' | tr -d '\r')
sleep 2; ana "$API$loc" | jq -c '{state, error}'
step "POST /v1/queries with a write (refused before Trino)"
ana -X POST -H 'Content-Type: application/json' -w ' HTTP %{http_code}\n' "$API/v1/queries" \
  -d '{"sql": "DELETE FROM mysql.fed_demo.merchant_master"}'

step "DELETE /v1/products/merchant-by-category as manager"
mgr -X DELETE -w 'HTTP %{http_code}\n' "$API/v1/products/merchant-by-category"
