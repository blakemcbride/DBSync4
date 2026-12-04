# Shared helpers for the test scripts (sourced, not run).
#
# pg_start starts a throwaway PostgreSQL cluster in a new temporary directory.
# The server listens only on a Unix socket inside that directory, so it cannot
# clash with any other PostgreSQL server on the machine. It is stopped and
# deleted when the calling script exits.
#
# Needs initdb, pg_ctl, psql and pg_dump.  If they are not on PATH, set PG_BIN
# to the directory that holds them.

if [ -n "${PG_BIN:-}" ]; then
	PATH="$PG_BIN:$PATH"
fi
for tool in initdb pg_ctl psql pg_dump; do
	if ! command -v "$tool" >/dev/null 2>&1; then
		echo "$tool not found; set PG_BIN to the PostgreSQL bin directory" >&2
		exit 2
	fi
done

PG_PORT=55432
PG_WORK=

pg_start() {
	PG_WORK=$(mktemp -d "${TMPDIR:-/tmp}/dbsync-pg.XXXXXX") || exit 2
	trap pg_stop EXIT
	if ! initdb -D "$PG_WORK/data" -U postgres --auth=trust -E UTF8 --no-sync \
			>"$PG_WORK/initdb.log" 2>&1; then
		cat "$PG_WORK/initdb.log" >&2
		exit 2
	fi
	if ! pg_ctl -D "$PG_WORK/data" -l "$PG_WORK/server.log" -w -t 60 \
			-o "-p $PG_PORT -k $PG_WORK -c listen_addresses='' -c fsync=off" \
			start >/dev/null; then
		cat "$PG_WORK/server.log" >&2
		exit 2
	fi
	export PGHOST="$PG_WORK" PGPORT="$PG_PORT" PGUSER=postgres
}

pg_stop() {
	if [ -n "$PG_WORK" ] && [ -d "$PG_WORK" ]; then
		pg_ctl -D "$PG_WORK/data" -m immediate -w stop >/dev/null 2>&1
		rm -rf "${PG_WORK:?}"
	fi
	PG_WORK=
}

# pg_run DB FILE: run an SQL file in an existing database, stopping at the
# first error.  Errors go to stderr.
pg_run() {
	psql -X -q -v ON_ERROR_STOP=1 -d "$1" -f "$2" >/dev/null
}

# pg_load DB FILE: create database DB and run FILE in it.
pg_load() {
	psql -X -q -v ON_ERROR_STOP=1 -d postgres -c "CREATE DATABASE \"$1\"" >/dev/null &&
		pg_run "$1" "$2"
}

# pg_schema DB: write a schema-only dump of DB to stdout.  The fixed
# --restrict-key keeps dumps of the same schema identical from run to run.
pg_schema() {
	pg_dump --schema-only --restrict-key=dbsync -d "$1"
}
