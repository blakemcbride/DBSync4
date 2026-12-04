# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

DBSync4 reads two PostgreSQL schema dumps (`pg_dump --schema-only`), an old one and a new one, and prints a SQL script that changes the old schema into the new one. It is plain Java 17 with no dependencies and no build tool.

The tool is being rebuilt by following `UpgradePlan.md`. Read the plan before changing the design. Milestones 1 and 2 are done. Changes to existing tables' columns are not handled yet (milestone 3); they come out as MANUAL comments.

## Build, run, test

```sh
./build.sh                                        # wipes build/, compiles src/ (--release 17), makes build/DBSync4.jar
java -jar build/DBSync4.jar old.sql new.sql > patch.sql   # optional --db postgres (the default)
./test.sh [case ...]                              # unit tests, then compare output with each case's expected files
./test.sh --update [case ...]                     # record the current output as expected
./roundtrip.sh [case ...]                         # check that the patch really produces the new schema
test/make-fixtures.sh                             # rebuild the fixtures that pg_dump generates
```

- **Unit tests** are classes named `*Test` under `test/java/`, mirroring the packages in `src/`. Each test is a `static void test...()` method. `test/java/dbsync/test/TestRunner.java` runs them, with checks from `Assert.java`; there is no JUnit. Running `./test.sh` with a fixture case name still runs all the unit tests.
- **Expected files** (the golden test) record what the tool does now, right or wrong, so a FAIL means the output changed. After an intended change, run `./test.sh --update` and review `git diff test/fixtures`.
- **`roundtrip.sh`** checks correctness. For each case, it:
  - loads `old.sql` into a throwaway cluster;
  - applies the patch, stopping at the first error;
  - dumps the result and compares it with a dump of `new.sql`, ignoring column order.
- **Round-trip status:** `objects` passes. The other four cases fail only because table columns change, which is milestone 3.
- **Requirements:** `initdb`, `pg_ctl`, `psql` and `pg_dump` must be on PATH, or `PG_BIN` must point to their directory.
  - The cluster (`test/lib.sh`) uses only a Unix socket in a temporary directory, with no TCP, and is deleted on exit.
  - Set `TMPDIR` to choose where that directory goes.
- **Output location:** everything the tests write goes under `test/out/`, which is gitignored.

## Fixtures

Each case in `test/fixtures/postgres/<case>/` has `old.sql`, `new.sql`, `expected.sql` (stdout) and `expected.err` (stderr, then `exit=N`).

- `booklion` holds real pg_dump 9.x files from the BookLion2 project. Never regenerate them.
- The other cases are made by `test/make-fixtures.sh` from their `setup.sql` (or `booklion/*.sql`) and `changes.sql`:
  - `booklion-pg18`
  - `features`
  - `alter-columns`
  - `objects`, which covers every kind of object except changes to table columns

  Edit the source `.sql` files, not the generated dumps. Then run `test/make-fixtures.sh` and `./test.sh --update`.
- Dumps are made with `--restrict-key=dbsync`, so the same schema always gives the same file.

## Architecture

**Shared code in `dbsync/`** knows no SQL dialect:

- **`Dialect`:** one per database. It provides a `DumpReader` and a `ScriptWriter`; `Main` registers them and picks one with `--db`.
- **`DumpReader`:** turns a file into a `Dump`, made of the settings and the `DumpEntry` list.
  - Each `DumpEntry` holds the kind, schema, name, the verbatim statements, the owner statements (kept apart), the `normalized` text and the position in the dump.
  - Files are read and written as ISO-8859-1, so every byte passes through unchanged (`DumpReader.CHARSET`).
- **`Differ`:** matches entries by `key()`, which is (kind, schema, name), and compares their `normalized` text. It returns `Change`s: ADD, DROP and REPLACE.

**PostgreSQL code in `dbsync/postgres/`:**

- **`PgLexer`:** tokenizes SQL the way psql does. It handles quoted identifiers, every string form, dollar quotes, nested comments, psql `\` commands, and psql's BEGIN/CASE/END counting for `BEGIN ATOMIC` bodies. `parse()` splits the text into statements, comments between statements, and psql commands.
- **`PgDumpReader`:**
  - Splits the dump at pg_dump's `-- Name: X; Type: T; Schema: S; Owner: O` headers. Each header and the statements after it make one entry.
  - Collects `SET` and `set_config` statements as settings, and keeps `ALTER ... OWNER TO` statements apart.
  - Builds the normalized text by joining the tokens with single spaces.
  - Rejects dumps that contain data or have no headers.
- **`PgSql`:** quotes identifiers, and reads names out of statements: the table an object belongs to, the table a foreign key references, constraint and column names, and a function's RETURNS clause.
- **`PgScriptWriter`:** turns changes into actions in three phases.
  1. **Drops:** in reverse order of the old dump.
  2. **Creates and changes:** in the order of the new dump. pg_dump's order already puts dependencies first.
  3. **DESTRUCTIVE drops:** tables, sequences, routines, types, schemas and extensions.

  How each change is written:
  - **New objects** are copied verbatim from the new dump.
  - **Changed objects:**
    - Functions use `CREATE OR REPLACE`, unless the RETURNS clause changed; then they are dropped and created again.
    - Sequences use `ALTER SEQUENCE`.
    - Defaults and comments are written again.
    - Anything with a known DROP form is dropped and created again.
    - Tables, types, schemas and extensions get MANUAL comments.
  - **Objects of a removed table** (its constraints, indexes, triggers, defaults and owned sequences) are not dropped separately.
  - **Comments** go with their object.
  - **Foreign keys** that did not change are dropped and created again only when a key they reference (a PK, a UNIQUE constraint or a unique index) is.
  - **ACLs and owners** are not managed. An object that is re-created gets the old dump's GRANTs back.

## Gotchas

- `DumpEntry.name` is pg_dump's tag, not SQL. Constraints, triggers, policies, rules and defaults are named `"table name"`, functions `"f(argtypes)"`, and comments and ACLs `"KIND target"`. When generating SQL, read names from the statement (`PgSql`) and quote them with `PgSql.quoteIdent`.
- Generated drops use `IF EXISTS`, and they are fully qualified, because modern dumps set `search_path` to `''`.
- The writer must never print anything to stdout except the patch.
