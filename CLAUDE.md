# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

DBSync4 reads two PostgreSQL schema dumps (`pg_dump --schema-only`), an old one and a new one, and prints a SQL script that changes the old schema into the new one. It is plain Java 17 with no dependencies and no build tool.

It was rebuilt by following `UpgradePlan.md`, whose five milestones are all done. The plan explains the design and lists the known limits and the open questions.

## Build, run, test

```sh
./build.sh                                        # wipes build/, compiles src/ (--release 17), makes build/DBSync4.jar
java -jar build/DBSync4.jar old.sql new.sql > patch.sql   # options: --privileges, --owners, --no-transaction, --db postgres, --version
./redump.sh old.sql [pg_dump option ...] > out.sql   # dump an old dump again with the installed pg_dump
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
- **Round-trip status:** all eight cases pass.
- **Case files:** a case's `options` file holds DBSync4 arguments (test.sh and roundtrip.sh pass them), and its `roles.sql` creates the cluster roles its dumps use, before they are loaded.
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
  - `tables`, which covers changes to table columns
  - `depends`, which covers objects that must be re-created because something they use changes, and enum values
  - `privileges`, which covers `--privileges` and `--owners` (it has `options` and `roles.sql`)

  Edit the source `.sql` files, not the generated dumps. Then run `test/make-fixtures.sh` and `./test.sh --update`.
- Dumps are made with `--restrict-key=dbsync`, so the same schema always gives the same file.

## Architecture

**Shared code in `dbsync/`** knows no SQL dialect:

- **`Version.VERSION`:** the release number, shown by `--version` and in every patch header. Changing it changes every expected file, so run `./test.sh --update` afterwards.
- **`Options`:** choices from the command line (`transaction`, `privileges`, `owners`), passed to the writer.
- **`Dump`:** the settings, the entries and the `producer` (the `-- Dumped by` version). `Main` warns on stderr when the two producers differ (`Dump.producerWarning`).
- **`Dialect`:** one per database. It provides a `DumpReader` and a `ScriptWriter`; `Main` registers them and picks one with `--db`.
- **`DumpReader`:** turns a file into a `Dump`, made of the settings and the `DumpEntry` list.
  - Each `DumpEntry` holds the kind, schema, name, the verbatim statements, the owner statements (kept apart), the `normalized` text and the position in the dump.
  - Files are read and written as ISO-8859-1, so every byte passes through unchanged (`DumpReader.CHARSET`).
- **`Differ`:** matches entries by `key()`, which is (kind, schema, name), and compares their `normalized` text. It returns `Change`s: ADD, DROP and REPLACE.
  - When both versions of an entry have a `TableDef` (`DumpEntry.table`), it compares them column by column instead (`TableDiff`), so column order alone is not a change.
  - `TableDef` and `ColumnDef` hold their parts as `Sql`: the text as written, plus a normalized form used for comparison.

**PostgreSQL code in `dbsync/postgres/`:**

- **`PgLexer`:** tokenizes SQL the way psql does. It handles quoted identifiers, every string form, dollar quotes, nested comments, psql `\` commands, and psql's BEGIN/CASE/END counting for `BEGIN ATOMIC` bodies. `parse()` splits the text into statements, comments between statements, and psql commands.
- **`PgDumpReader`:**
  - Splits the dump at pg_dump's `-- Name: X; Type: T; Schema: S; Owner: O` headers. Each header and the statements after it make one entry.
  - Collects `SET` and `set_config` statements as settings, and keeps `ALTER ... OWNER TO` statements apart.
  - Builds the normalized text by joining the tokens with single spaces.
  - Parses each table with `PgTableParser`. Every CHECK constraint inside a `CREATE TABLE` becomes a CHECK CONSTRAINT entry of its own, right after the table, with the table as its `parent`.
  - Renames constraints, triggers, policies, rules and defaults from pre-11 dumps to the current `"table name"`, and names DEFAULT ACL entries `"DEFAULT PRIVILEGES FOR TABLES of role"`, because pg_dump's tag leaves out the role.
  - Rejects dumps that contain data or have no headers.
- **`PgTableParser`:** reads pg_dump's `CREATE TABLE` into columns (type, collation, default, not-null, generated, other), table options and extra statements. It returns null for typed tables, `PARTITION OF` and foreign tables.
- **`PgSql`:** quotes identifiers, and reads names out of statements: the table an object belongs to, the table a foreign key references, constraint and column names, and a function's RETURNS clause.
- **`PgScriptWriter`:** turns changes into actions in four phases.
  0. **Enum values:** `ADD VALUE IF NOT EXISTS`, before `BEGIN`, because a value added inside a transaction cannot be used until it commits.
  1. **Drops:** in reverse order of the old dump.
  2. **Creates and changes:** in the order of the new dump. pg_dump's order already puts dependencies first.
  3. **DESTRUCTIVE drops:** columns, tables, sequences, routines, types, schemas and extensions.

  Phases 1–3 are wrapped in `BEGIN`/`COMMIT` unless `--no-transaction` is given.

  How each change is written:
  - **New objects** are copied verbatim from the new dump.
  - **Changed objects:**
    - Functions use `CREATE OR REPLACE`, unless the RETURNS clause changed; then they are dropped and created again.
    - Sequences use `ALTER SEQUENCE`.
    - Defaults and comments are written again.
    - Anything with a known DROP form is dropped and created again.
    - Tables are changed column by column with `ALTER TABLE`; removed columns are dropped in the DESTRUCTIVE section. A new serial or identity column is added together with its default or identity. Changes that a partition's parent already makes are not repeated for the partition.
    - Identity columns use `SET GENERATED` and `SET` for each option.
    - Table options, types, schemas and extensions get MANUAL comments.
  - **Objects of a removed table** (its constraints, indexes, triggers, defaults and owned sequences) are not dropped separately.
  - **Comments** go with their object.
  - **Foreign keys** that did not change are dropped and created again only when a key they reference (a PK, a UNIQUE constraint or a unique index) is.
  - **Objects that use what changes** (`usersToRecreate`): unchanged views, matviews, rules, policies, triggers, indexes, defaults and CHECKs that use a dropped or re-created table, view or routine, or a column whose type changes, are dropped and created again, transitively through views. Use is judged by identifier names, so false positives are possible and harmless.
  - **WARNINGs** mark statements that check existing rows: new constraints and unique indexes on existing tables, NOT NULL, and type changes.
  - **Privileges** (ACL and DEFAULT ACL entries) change only with `--privileges`: the old statements are undone, last first (`undoGrant`), then the new ones run. Default privileges change right after the schemas are created, so new objects get the new defaults. Without the option, a re-created object gets the old dump's GRANTs back.
  - **Owners** change only with `--owners`: new and re-created objects get their owner statements, and changed owners get `ALTER ... OWNER TO` (`changeOwners`).
  - **Header:** a WARNING when the pg_dump versions differ, and NOTEs when privileges or owners differ but their option was not given.

## Gotchas

- `DumpEntry.name` is pg_dump's tag, not SQL. Constraints, triggers, policies, rules and defaults are named `"table name"` with raw names (and a table name may contain spaces), functions `"f(argtypes)"`, and comments and ACLs `"KIND target"` with *quoted* identifiers, such as `COLUMN "Mixed Case"."Col A"`. When generating SQL, read names from the statement (`PgSql`) and quote them with `PgSql.quoteIdent`.
- A partition repeats its parent's columns, not-null constraints and CHECK constraints, and PostgreSQL applies a parent's changes to them. An inheritance child lists only its own columns.
- Generated drops use `IF EXISTS`, and they are fully qualified, because modern dumps set `search_path` to `''`.
- The writer must never print anything to stdout except the patch.
