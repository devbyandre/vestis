#!/usr/bin/env bash
# Export Vestis' portfolio data for an offline review/clean-up — READ-ONLY.
#
# Run on the homeserver (where the Coolify stack runs):
#     bash export_for_cleanup.sh            # auto-detects the Postgres container
#     bash export_for_cleanup.sh <container> # or name it explicitly
#
# Produces, in ./vestis-export-<timestamp>/ (and a .tar.gz of it):
#   full_backup.dump      complete pg_dump (custom format) — the restore point
#                         to keep BEFORE any clean-up writes happen
#   *.csv                 the tables needed to reconcile transactions
#
# Every query runs in a read-only transaction; nothing in the DB is changed.
set -euo pipefail

C="${1:-}"
if [ -z "$C" ]; then
  # Coolify names containers <service>-<uuid>; pick the postgres one.
  mapfile -t CANDIDATES < <(docker ps --format '{{.Names}} {{.Image}}' | awk '$2 ~ /postgres/ {print $1}')
  if [ "${#CANDIDATES[@]}" -ne 1 ]; then
    echo "Found ${#CANDIDATES[@]} postgres containers — pass the Vestis one explicitly:" >&2
    docker ps --format '  {{.Names}}  ({{.Image}})' | grep -i postgres >&2 || true
    exit 1
  fi
  C="${CANDIDATES[0]}"
fi

PGUSER=$(docker exec "$C" printenv POSTGRES_USER 2>/dev/null || echo stockapp)
PGDB=$(docker exec "$C" printenv POSTGRES_DB 2>/dev/null || echo "$PGUSER")
echo "Container: $C   database: $PGDB   user: $PGUSER"

# Sanity check that this really is the Vestis DB.
docker exec "$C" psql -U "$PGUSER" -d "$PGDB" -tAc "SELECT 1 FROM transactions LIMIT 1" >/dev/null \
  || { echo "No 'transactions' table in $PGDB on $C — wrong container?" >&2; exit 1; }

OUT="vestis-export-$(date +%Y%m%d-%H%M%S)"
mkdir -p "$OUT"

echo "1/2  Full backup (pg_dump)…"
docker exec "$C" pg_dump -U "$PGUSER" -d "$PGDB" -Fc > "$OUT/full_backup.dump"

q() {  # q <file> <sql>  — CSV export inside a read-only transaction
  docker exec -i -e PGOPTIONS='-c default_transaction_read_only=on' "$C" \
    psql -U "$PGUSER" -d "$PGDB" -v ON_ERROR_STOP=1 -q \
    -c "\\copy ($2) TO STDOUT WITH CSV HEADER" > "$OUT/$1"
  echo "     $1  ($(($(wc -l < "$OUT/$1") - 1)) rows)"
}

echo "2/2  Tables…"
q portfolios.csv          "SELECT * FROM portfolios ORDER BY id"
q securities.csv          "SELECT s.id, s.yahoo_ticker, s.isin, s.created_at,
                                  sc.shortname, sc.longname, sc.security_type, sc.exchange,
                                  sc.currency, sc.financialcurrency, sc.kpis_updated_at
                           FROM securities s LEFT JOIN securities_cache sc ON sc.security_id = s.id
                           ORDER BY s.id"
q transactions.csv        "SELECT t.*, s.yahoo_ticker, s.isin, p.name AS portfolio
                           FROM transactions t
                           LEFT JOIN securities s ON s.id = t.security_id
                           LEFT JOIN portfolios p ON p.id = t.portfolio_id
                           ORDER BY t.date, t.id"
q recurring_transactions.csv "SELECT * FROM recurring_transactions ORDER BY id"
q price_coverage.csv      "SELECT security_id, COUNT(*) AS n, MIN(date) AS first, MAX(date) AS last,
                                  (ARRAY_AGG(close ORDER BY date DESC))[1] AS last_close
                           FROM prices GROUP BY security_id ORDER BY security_id"
q holdings_latest.csv     "SELECT h.* FROM holdings_timeseries h
                           JOIN (SELECT portfolio_id, security_id, MAX(date) AS d
                                 FROM holdings_timeseries GROUP BY portfolio_id, security_id) m
                             ON m.portfolio_id = h.portfolio_id AND m.security_id = h.security_id AND m.d = h.date
                           ORDER BY h.portfolio_id, h.security_id"
q split_alerts.csv        "SELECT * FROM alerts WHERE alert_type = 'split_pending' ORDER BY id"
# Only exists once the price-sources migration has been deployed.
if docker exec "$C" psql -U "$PGUSER" -d "$PGDB" -tAc "SELECT to_regclass('security_sources')" | grep -q security_sources; then
  q security_sources.csv  "SELECT * FROM security_sources ORDER BY security_id"
fi

tar czf "$OUT.tar.gz" "$OUT"
echo
echo "Done: $OUT.tar.gz"
echo "Keep $OUT/full_backup.dump somewhere safe — it's the restore point for the clean-up."
echo "Restore (only if ever needed):"
echo "  docker exec -i $C pg_restore -U $PGUSER -d $PGDB --clean --if-exists < $OUT/full_backup.dump"
