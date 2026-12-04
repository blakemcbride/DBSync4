#!/bin/bash
# Round-trip test: checks that the patch DBSync4 writes really turns the old
# schema into the new one.  For each fixture case it:
#
#   1. starts a throwaway PostgreSQL cluster (once, for all cases);
#   2. loads old.sql into one database and new.sql into another;
#   3. applies DBSync4's patch to the old database, stopping at the first error;
#   4. dumps both databases and compares the dumps.
#
# A case's "options" file holds words to pass to DBSync4, and its roles.sql, run
# before the dumps are loaded, creates the roles they use.
#
# A case passes when the dumps match.  The order of columns inside CREATE TABLE
# is ignored, because a patch can only add columns at the end.
#
# Usage: ./roundtrip.sh [case ...]   (default: every case under test/fixtures/postgres)
#
# Needs initdb, pg_ctl, psql and pg_dump; set PG_BIN to their directory if they
# are not on PATH.  Files for each case (patch, errors, both dumps and their
# diff) are left in test/out/roundtrip/<case>/.

set -u
cd "$(dirname "$0")" || exit 2
. test/lib.sh

FIX=test/fixtures/postgres
OUT=test/out/roundtrip

mkdir -p test/out
if ! ./build.sh >test/out/build.log 2>&1; then
	cat test/out/build.log
	echo "BUILD FAILED"
	exit 2
fi

# Makes dumps comparable: drops the version and \restrict lines and sorts the
# lines inside each CREATE TABLE (after removing their trailing commas).
normalize() {
	awk '
		/^\\(un)?restrict / || /^-- Dumped (from|by) / { next }
		intable && /^\)/ {
			fflush()
			cmd = "LC_ALL=C sort"
			for (i = 1; i <= n; i++) print lines[i] | cmd
			close(cmd)
			intable = 0
			print
			next
		}
		intable { sub(/,$/, ""); lines[++n] = $0; next }
		/^CREATE (UNLOGGED )?TABLE .*\($/ { intable = 1; n = 0 }
		{ print }
	'
}

if [ $# -gt 0 ]; then
	cases="$*"
else
	cases=$(ls $FIX)
fi

pg_start

pass=0
fail=0
n=0
for c in $cases; do
	d=$FIX/$c
	o=$OUT/$c
	n=$((n + 1))
	mkdir -p "$o"
	rm -f "${o:?}"/*

	# shellcheck disable=SC2046
	if ! timeout 120 java -jar build/DBSync4.jar $(cat "$d/options" 2>/dev/null) "$d/old.sql" "$d/new.sql" \
			>"$o/patch.sql" 2>"$o/patch.err"; then
		echo "FAIL $c: DBSync4 failed (see $o/patch.err)"
		fail=$((fail + 1))
		continue
	fi
	if [ -f "$d/roles.sql" ] && ! pg_run postgres "$d/roles.sql" 2>"$o/setup.err"; then
		echo "ERROR $c: roles.sql failed (see $o/setup.err)"
		fail=$((fail + 1))
		continue
	fi
	if ! pg_load "old$n" "$d/old.sql" 2>>"$o/setup.err" ||
			! pg_load "new$n" "$d/new.sql" 2>>"$o/setup.err"; then
		echo "ERROR $c: fixture does not load (see $o/setup.err)"
		fail=$((fail + 1))
		continue
	fi
	if ! pg_run "old$n" "$o/patch.sql" 2>"$o/apply.err"; then
		echo "FAIL $c: patch does not apply: $(grep -m1 ERROR "$o/apply.err")"
		fail=$((fail + 1))
		continue
	fi
	pg_schema "old$n" | normalize >"$o/patched.dump"
	pg_schema "new$n" | normalize >"$o/new.dump"
	if diff -u "$o/new.dump" "$o/patched.dump" >"$o/dump.diff"; then
		echo "PASS $c"
		pass=$((pass + 1))
	else
		echo "FAIL $c: patched schema differs from new.sql ($(grep -c '^[-+][^-+]' "$o/dump.diff") lines, see $o/dump.diff)"
		fail=$((fail + 1))
	fi
done

echo "$pass passed, $fail failed"
[ $fail -eq 0 ]
