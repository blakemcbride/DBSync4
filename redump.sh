#!/bin/bash
# Dumps a schema again with the installed pg_dump.
#
# DBSync4 compares dumps as text, so two dumps of the same schema made by
# different pg_dump versions differ wherever those versions write SQL
# differently.  When the old dump was made by an older pg_dump, run it through
# this script first, then compare its output with the new dump.
#
# Usage: ./redump.sh old-schema.sql [pg_dump option ...] > old-redumped.sql
#
# It starts a throwaway PostgreSQL cluster (Unix socket only, deleted on exit),
# creates the roles the dump names, loads the dump and writes
# "pg_dump --schema-only" of it to stdout.  Give the same pg_dump options that
# made the new dump, such as --no-owner or --no-privileges.
#
# Needs initdb, pg_ctl, psql and pg_dump of the version that made the new dump;
# set PG_BIN to their directory if they are not on PATH.  Extensions the dump
# uses must be installed.  Set TMPDIR to choose where the cluster goes.

set -u
if [ $# -lt 1 ] || [ "$1" = -h ] || [ "$1" = --help ]; then
	echo "usage: $0 old-schema.sql [pg_dump option ...] > old-redumped.sql" >&2
	exit 2
fi
if [ ! -r "$1" ]; then
	echo "redump: cannot read $1" >&2
	exit 2
fi
DUMP=$(realpath "$1")
shift
cd "$(dirname "$0")" || exit 2
. test/lib.sh

pg_start

# Every role the dump names: owners in the headers and in OWNER TO, grantees
# in GRANT and REVOKE, and roles in SET SESSION AUTHORIZATION and FOR ROLE.
awk '
	function role(r) {
		if (r == "" || toupper(r) ~ /^(PUBLIC|CURRENT_USER|SESSION_USER|CURRENT_ROLE)$/)
			return
		if (!(r in seen)) {
			seen[r] = 1
			printf "DO $$ BEGIN CREATE ROLE %s; EXCEPTION WHEN duplicate_object THEN NULL; END $$;\n", r
		}
	}
	function quote(s) {
		gsub(/"/, "\"\"", s)
		return "\"" s "\""
	}
	# The last occurrence of word w in s, or 0.
	function last(s, w,    i, p) {
		p = 0
		while ((i = index(substr(s, p + 1), w)) > 0)
			p += i
		return p
	}
	/^-- Name: .*; Owner: / {
		o = $0
		sub(/.*; Owner: /, "", o)
		sub(/; Tablespace: .*$/, "", o)
		if (o != "")
			role(quote(o))
		next
	}
	/^--/ { next }
	match($0, /OWNER TO .*;$/) { role(substr($0, RSTART + 9, RLENGTH - 10)) }
	match($0, /^SET SESSION AUTHORIZATION .*;$/) { r = substr($0, 27, length($0) - 27); gsub(/\047/, "\"", r); role(r) }
	match($0, /FOR ROLE [^ ]+ /) { role(substr($0, RSTART + 9, RLENGTH - 10)) }
	/^(ALTER DEFAULT PRIVILEGES .*)?(GRANT|REVOKE) / {
		g = $0
		sub(/ GRANTED BY [^;]*;$/, ";", g)
		sub(/ WITH GRANT OPTION;$/, ";", g)
		sub(/ (CASCADE|RESTRICT);$/, ";", g)
		p = last(g, " TO ")
		q = last(g, " FROM ")
		if (q > p) { p = q; n = 6 } else n = 4
		if (p == 0)
			next
		k = split(substr(g, p + n, length(g) - p - n), list, ", ")
		for (i = 1; i <= k; i++)
			role(list[i])
	}
' "$DUMP" >"$PG_WORK/roles.sql"

if ! psql -X -q -v ON_ERROR_STOP=1 -d postgres -f "$PG_WORK/roles.sql" >/dev/null; then
	echo "redump: could not create the roles the dump uses" >&2
	exit 1
fi
if ! pg_load redump "$DUMP"; then
	echo "redump: $DUMP does not load; see the error above" >&2
	exit 1
fi
pg_dump --schema-only "$@" -d redump
