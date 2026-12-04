#!/bin/bash
# Regenerates the fixture dumps that are made with the installed pg_dump:
#
#   booklion-pg18   booklion/old.sql and booklion/new.sql, loaded and dumped again
#   features        booklion/new.sql, dumped before and after features/changes.sql
#   alter-columns   alter-columns/setup.sql, dumped before and after
#                   alter-columns/changes.sql
#   objects         objects/setup.sql, dumped before and after objects/changes.sql
#   tables          tables/setup.sql, dumped before and after tables/changes.sql
#   depends         depends/setup.sql, dumped before and after depends/changes.sql
#   privileges      privileges/setup.sql, dumped before and after
#                   privileges/changes.sql, after privileges/roles.sql
#
# The booklion case itself is never regenerated: it holds real pg_dump 9.x files.
#
# Run this when a new PostgreSQL version changes pg_dump's output, then run
# "./test.sh --update" to record DBSync4's output for the new dumps.

set -u
cd "$(dirname "$0")/.." || exit 2
. test/lib.sh

FIX=test/fixtures/postgres

die() {
	echo "make-fixtures: $*" >&2
	exit 1
}

# dump DB FILE
dump() {
	pg_schema "$1" >"$2" || die "pg_dump of $1 failed"
}

pg_start

pg_load bl_old $FIX/booklion/old.sql || die "booklion/old.sql does not load"
dump bl_old $FIX/booklion-pg18/old.sql
pg_load bl_new $FIX/booklion/new.sql || die "booklion/new.sql does not load"
dump bl_new $FIX/booklion-pg18/new.sql

pg_load ft $FIX/booklion/new.sql || die "booklion/new.sql does not load"
dump ft $FIX/features/old.sql
pg_run ft $FIX/features/changes.sql || die "features/changes.sql failed"
dump ft $FIX/features/new.sql

pg_load ac $FIX/alter-columns/setup.sql || die "alter-columns/setup.sql failed"
dump ac $FIX/alter-columns/old.sql
pg_run ac $FIX/alter-columns/changes.sql || die "alter-columns/changes.sql failed"
dump ac $FIX/alter-columns/new.sql

pg_load ob $FIX/objects/setup.sql || die "objects/setup.sql failed"
dump ob $FIX/objects/old.sql
pg_run ob $FIX/objects/changes.sql || die "objects/changes.sql failed"
dump ob $FIX/objects/new.sql

pg_load tb $FIX/tables/setup.sql || die "tables/setup.sql failed"
dump tb $FIX/tables/old.sql
pg_run tb $FIX/tables/changes.sql || die "tables/changes.sql failed"
dump tb $FIX/tables/new.sql

pg_load dp $FIX/depends/setup.sql || die "depends/setup.sql failed"
dump dp $FIX/depends/old.sql
pg_run dp $FIX/depends/changes.sql || die "depends/changes.sql failed"
dump dp $FIX/depends/new.sql

pg_run postgres $FIX/privileges/roles.sql || die "privileges/roles.sql failed"
pg_load pv $FIX/privileges/setup.sql || die "privileges/setup.sql failed"
dump pv $FIX/privileges/old.sql
pg_run pv $FIX/privileges/changes.sql || die "privileges/changes.sql failed"
dump pv $FIX/privileges/new.sql

echo "Fixtures regenerated with $(pg_dump --version)."
