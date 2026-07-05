#!/bin/sh
set -e
# Runs the PAYMENT migration set (/app/payment-migrations, merged in from
# vihi-payment-service) against the payment database (vihi_payment_db).
#
# The booking migration set still runs via the shared gitops /scripts/migrate.sh
# against /app/migrations + DB_*. This script is baked into the image so the
# deployment can add a SECOND migrate init container:
#   command: ["/bin/sh", "/app/scripts/migrate-payment.sh"]
# It reads PAYMENT_DB_* first and falls back to DB_* so either env style works.
# Logic (URL encoding, pgpass, dirty-state repair) mirrors gitops migrate.sh.

PDB_HOST="${PAYMENT_DB_HOST:-$DB_HOST}"
PDB_PORT="${PAYMENT_DB_PORT:-${DB_PORT:-5432}}"
PDB_NAME="${PAYMENT_DB_NAME:-${DB_NAME:-vihi_payment_db}}"
PDB_USER="${PAYMENT_DB_USER:-$DB_USER}"
PDB_PASSWORD="${PAYMENT_DB_PASSWORD:-$DB_PASSWORD}"
PDB_SSLMODE="${PAYMENT_DB_SSLMODE:-${DB_SSLMODE:-disable}}"
MIGRATIONS_DIR="${PAYMENT_MIGRATIONS_DIR:-/app/payment-migrations}"

echo "=== Running Payment Migrations ==="
echo "DEBUG: DB_HOST=$PDB_HOST DB_PORT=$PDB_PORT DB_NAME=$PDB_NAME DB_USER=$PDB_USER"
echo "DEBUG: Listing migration files..."
ls -la "$MIGRATIONS_DIR"

url_encode() {
  # Encode every byte so generated usernames with reserved URL characters
  # cannot break postgres URL parsing. Keep passwords out of the URL so
  # driver errors do not echo secret material back into pod logs.
  printf '%s' "$1" | od -An -tx1 -v | tr ' ' '\n' | awk 'NF { printf "%%%s", $1 }'
}
pgpass_escape() {
  printf '%s' "$1" | sed 's/\\/\\\\/g; s/:/\\:/g'
}

DB_USER_ESC=$(url_encode "$PDB_USER")
DATABASE_URL="postgres://${DB_USER_ESC}@${PDB_HOST}:${PDB_PORT}/${PDB_NAME}?sslmode=${PDB_SSLMODE}"
PGPASSFILE="$(mktemp)"
chmod 600 "$PGPASSFILE"
printf '%s:%s:%s:%s:%s\n' \
  "$(pgpass_escape "$PDB_HOST")" \
  "$(pgpass_escape "$PDB_PORT")" \
  "$(pgpass_escape "$PDB_NAME")" \
  "$(pgpass_escape "$PDB_USER")" \
  "$(pgpass_escape "$PDB_PASSWORD")" > "$PGPASSFILE"
export PGPASSFILE
export PGPASSWORD="$PDB_PASSWORD"
trap 'rm -f "$PGPASSFILE"' EXIT

echo "DEBUG: Running migrate up (output below)..."
set +e
/usr/local/bin/migrate -verbose -path "$MIGRATIONS_DIR" -database "$DATABASE_URL" up
EXIT=$?
set -e
if [ $EXIT -eq 0 ]; then
  echo "=== Payment migrations complete ==="
  exit 0
fi
echo "DEBUG: migrate exited with $EXIT; checking for dirty state..."
/usr/local/bin/migrate -path "$MIGRATIONS_DIR" -database "$DATABASE_URL" version 2>&1 || true
VER=$(/usr/local/bin/migrate -path "$MIGRATIONS_DIR" -database "$DATABASE_URL" version 2>&1 | sed -n 's/^\([0-9]*\).*/\1/p')
if [ -n "$VER" ] && [ "$VER" -ge 0 ]; then
  echo "DEBUG: Forcing version $VER to clear dirty state and retrying..."
  /usr/local/bin/migrate -path "$MIGRATIONS_DIR" -database "$DATABASE_URL" force "$VER"
  if /usr/local/bin/migrate -verbose -path "$MIGRATIONS_DIR" -database "$DATABASE_URL" up; then
    echo "=== Payment migrations complete (after dirty repair) ==="
    exit 0
  fi
fi
echo "ERROR: Payment migration failed"
exit 1
