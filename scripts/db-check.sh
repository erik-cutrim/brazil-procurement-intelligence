#!/usr/bin/env bash
# Verify PostgreSQL and pgvector inside the running postgres container.
# Uses the psql client shipped in the container; nothing is installed on the host.
set -euo pipefail

expected_pg_major="18"
expected_pgvector="0.8.6"

output="$(
  docker compose exec -T postgres sh -c 'psql -X -q -At -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' <<'SQL'
CREATE EXTENSION IF NOT EXISTS vector;
SELECT 'server_version=' || current_setting('server_version');
SELECT 'server_version_num=' || current_setting('server_version_num');
SELECT 'pgvector=' || extversion FROM pg_extension WHERE extname = 'vector';
SELECT 'l2_distance=' || ('[1,2,3]'::vector <-> '[1,2,4]'::vector);
SELECT 'select_1=' || 1;
SQL
)"
echo "${output}"

value() { sed -n "s/^$1=//p" <<<"${output}"; }

version_num="$(value server_version_num)"
if [[ "${version_num:0:2}" != "${expected_pg_major}" ]]; then
  echo "FAIL: expected PostgreSQL ${expected_pg_major}.x, got $(value server_version)" >&2
  exit 1
fi
if [[ "$(value pgvector)" != "${expected_pgvector}" ]]; then
  echo "FAIL: expected pgvector ${expected_pgvector}, got '$(value pgvector)'" >&2
  exit 1
fi
if [[ "$(value l2_distance)" != "1" || "$(value select_1)" != "1" ]]; then
  echo "FAIL: unexpected query results" >&2
  exit 1
fi
echo "Database checks passed"
