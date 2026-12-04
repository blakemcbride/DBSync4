#!/bin/bash
# Builds DBSync4, runs the unit tests in test/java, then compares the tool's
# output for each fixture case with the output recorded in the case directory:
#
#   expected.sql   what DBSync4 writes to stdout
#   expected.err   what it writes to stderr, followed by "exit=<code>"
#
# A case may also have an "options" file, whose words are passed to DBSync4.
#
# The expected files record the tool's current behavior, right or wrong, so a
# failure here means the output changed.  Whether a patch is correct is checked
# by ./roundtrip.sh.
#
# Usage: ./test.sh [--update] [case ...]
#   --update   record the current output as the expected output
#   case       a directory name under test/fixtures/postgres (default: all)
#
# Unit tests are classes named *Test under test/java, run by
# test/java/dbsync/test/TestRunner.java.  Actual output and diffs are left in
# test/out/golden/<case>/.

set -u
cd "$(dirname "$0")" || exit 2

FIX=test/fixtures/postgres
OUT=test/out/golden

update=0
if [ "${1:-}" = "--update" ]; then
	update=1
	shift
fi

mkdir -p test/out
if ! ./build.sh >test/out/build.log 2>&1; then
	cat test/out/build.log
	echo "BUILD FAILED"
	exit 2
fi

unit_failed=0
rm -rf test/out/classes
if ! find src test/java -name '*.java' | xargs javac --release 17 -d test/out/classes >test/out/unit-build.log 2>&1; then
	cat test/out/unit-build.log
	echo "UNIT TEST BUILD FAILED"
	exit 2
fi
test_classes=$(cd test/java && find . -name '*Test.java' | sed 's|^\./||; s|\.java$||; s|/|.|g' | sort)
# shellcheck disable=SC2086
if ! timeout 120 java -cp test/out/classes dbsync.test.TestRunner $test_classes; then
	unit_failed=1
fi

if [ $# -gt 0 ]; then
	cases="$*"
else
	cases=$(ls $FIX)
fi

pass=0
fail=0
for c in $cases; do
	d=$FIX/$c
	o=$OUT/$c
	if [ ! -f "$d/old.sql" ] || [ ! -f "$d/new.sql" ]; then
		echo "ERROR $c: $d needs old.sql and new.sql"
		fail=$((fail + 1))
		continue
	fi
	mkdir -p "$o"
	# shellcheck disable=SC2046
	timeout 120 java -jar build/DBSync4.jar $(cat "$d/options" 2>/dev/null) "$d/old.sql" "$d/new.sql" \
		>"$o/actual.sql" 2>"$o/actual.err"
	echo "exit=$?" >>"$o/actual.err"

	if [ $update -eq 1 ]; then
		cp "$o/actual.sql" "$d/expected.sql"
		cp "$o/actual.err" "$d/expected.err"
		echo "UPDATED $c"
		continue
	fi

	{
		diff -u "$d/expected.sql" "$o/actual.sql"
		diff -u "$d/expected.err" "$o/actual.err"
	} >"$o/diff" 2>&1
	if [ -s "$o/diff" ]; then
		echo "FAIL $c (see $o/diff)"
		fail=$((fail + 1))
	else
		echo "PASS $c"
		pass=$((pass + 1))
	fi
done

[ $update -eq 1 ] && exit 0
echo "fixtures: $pass passed, $fail failed"
[ $fail -eq 0 ] && [ $unit_failed -eq 0 ]
