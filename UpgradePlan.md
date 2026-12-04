# DBSync4 Upgrade Plan

The goal is a PostgreSQL-only tool that takes two `pg_dump --schema-only` files, an old one and a new one, and writes a patch script that changes the old schema into the new one. It should work for any schema that `pg_dump` can produce, not only for a limited set of features.

## 1. Evaluation

### What was tested (2026-12-03)

- **The BookLion2 dumps** (`old.sql` and `booklion.sql`, from pg_dump 9.x):
  - The tool ran without errors, but the patch it wrote was wrong (see the list of wrong results below).
- **The same schema, dumped by two pg_dump versions:**
  - BookLion2 `old.sql` was compared with a pg_dump 18.6 dump of the same schema.
  - The tool correctly found no changes. It did print warnings about the new `\restrict` and `\unrestrict` lines.
- **A feature probe on pg_dump 18.6.** I added commonly used features to the BookLion schema:
  - columns of type `boolean`, `numeric`, `uuid`, `jsonb` and `text[]`
  - a `text DEFAULT` column and an identity column
  - an enum type, a view, a plpgsql function and a trigger
  - a foreign key with `ON DELETE CASCADE`
  - a gin index and a partial index
  - a second schema
  
  The parser lost its place in the input. It wrote `CREATE TABLE` with columns named `"DEFAULT"`, `"NOT"`, `","` and `"numeric"`. It added `ALTER TABLE "author" ADD COLUMN "," ;`, then stopped with exit code 10 ("author_rct_chk names two different types of objects").

### Why it breaks

1. **The parser reads tokens by position.**
   - Each parse step expects the next token to be a particular word, such as `"("`, then a number, then `")"`, then `DEFAULT`, then `NOT`.
   - Any token it does not expect puts it out of step for the rest of the file. It does not report an error; it builds the wrong objects and keeps going.
   - This happens for every column type outside a list of 13, for a `text` column with a default, for `varchar` with no length, for `timestamp(3)`, and for foreign keys with `ON DELETE`, `ON UPDATE` or `DEFERRABLE`.
2. **The tokenizer loses information.**
   - It removes every `"` from the input, so quoted names can no longer be told apart from unquoted ones.
   - It drops `::type` casts.
   - It does not understand dollar-quoted text (`$$ ... $$`). Function bodies are therefore read as top-level statements.
3. **It recognizes very few kinds of object.**
   - **Recognized:** tables, b-tree indexes, PK, UNIQUE and CHECK constraints, simple foreign keys, and comments.
   - **Silently dropped:** sequences, column defaults that are set by a separate `ALTER TABLE` statement (which is how every serial column is dumped), identity and generated columns, views, materialized views, functions, triggers, enums and other types, extensions, schemas other than `public`, partitioned tables, policies, and `CHECK` constraints added by `ALTER TABLE`.
4. **It writes objects back from its own reduced model.** Anything the model has no field for is lost:
   - a gin index comes back as `USING btree`;
   - the `WHERE` clause of a partial index is dropped;
   - foreign-key actions are dropped;
   - a table `sch.t` comes out as `"sch.t"`.
5. **Changes to the pg_dump output format.**
   - pg_dump 10.3 and later qualify every name with its schema (`public.x`).
   - Newer versions flatten nested `OR` expressions. The 9.x and 18.6 BookLion dumps write the same CHECK constraints differently.
   - The 2025 releases added `\restrict` and `\unrestrict` lines.
   - The parser had to be patched for each of these changes, because it only accepts input written in one exact form.

### Wrong results on a real diff (BookLion2, old → new)

- The new table `login_user_h` was created without its sequence and without its `DEFAULT nextval(...)`, so inserts that omit `history_id` would fail.
- `ADD COLUMN ... NOT NULL` with no default was written for `login_user`. This fails on any table that already has rows, and the tool gave no warning.
- 42 foreign keys were dropped and added back, and none of them had changed.

### Why indexes and foreign keys are dropped and re-added

This comes from SQL Server. SQL Server will not run `ALTER COLUMN` while an index or constraint uses the column, so `table_diff_*` drops every index on a column that is being changed. That index might be a PK or UNIQUE constraint, and a PK or UNIQUE constraint cannot be dropped while foreign keys refer to it. So the tool dropped every foreign key at the start and re-created them all at the end. That also avoided ordering problems when tables are created or dropped.

**PostgreSQL does not need any of this.** `ALTER COLUMN ... TYPE` rebuilds the indexes and constraints that depend on the column by itself. The workaround also causes problems:
- **Foreign keys are never compared.** They only appear in the re-add section, which is why new foreign keys "only appear in the third section".
- **`-nfk` loses changes.** It omits every foreign-key change.
- **Indexes on unchanged tables are rebuilt.** `Index.isElement` matches only the column name, so changing `name` on one table rebuilds the `name` indexes on every table.

### Code structure

- **SQL is printed from the model classes.** They print straight to `System.out`, which makes the diff impossible to test or reorder.
- **The diff code is duplicated.** `table_diff_postgres` and `table_diff_microsoft` are copies of each other.
- **About 40% of the code will be dead.** The Microsoft, Oracle and `-tp` code is no longer wanted.
- **Names are looked up across the whole schema.** `Schema.find` searches by name alone, without regard to case, over every kind of object. Constraint names are unique only within one table, so two foreign keys with the same name on different tables get mixed up.
- **Equality depends on hacks.** Objects are compared with `Equals` methods that depend on side effects (`isDeleted`) and on rules written for one case (`list_fix_timestamp`).
- **There are no tests.**

**Conclusion:** the parser and the model need to be replaced, not repaired. Of the current code, only the idea of applying the changes in ordered passes is worth keeping.

## 2. Approach

1. **Support PostgreSQL only.** Delete the SQL Server and Oracle code and the `-tp` conversion.
2. **Split the dump into the objects pg_dump lists.**
   - Every plain-format dump marks each object with a header comment, `-- Name: X; Type: T; Schema: S; Owner: O`. This has been true since long before 9.x, and BookLion's 9.x dumps have it.
   - Split each dump at these headers into entries, keyed by `(Type, Schema, Name)`.
   - This gives us pg_dump's own identity for every object, without parsing the object's SQL. Constraint names, for example, come out as `"table constraint"` and function names as `"f(integer, text)"`.
3. **Reuse pg_dump's SQL as written.**
   - To create an object, or to re-create one that changed, copy its statements from the new dump unchanged.
   - Only tables need real parsing, because columns are changed with `ALTER TABLE`; that parsing is limited to the column list. Every other kind of object is compared as normalized text and replaced as a whole when it differs.
   - This is what makes the tool general: an object type it has never seen is still copied over correctly.
   - An object type with no known `DROP` form gets a `-- MANUAL:` comment instead of breaking the parse.
4. **Use pg_dump's order for dependencies.**
   - pg_dump writes objects so that each comes after what it depends on.
   - Emit creates in the order of the new dump, and emit drops in the reverse order of the old dump.
5. **Compare like with like.**
   - Both dumps must come from the same pg_dump version.
   - The tool reads `-- Dumped by pg_dump version` from each file and warns if they differ.
   - A helper script, `redump.sh`, loads an old dump file into a temporary cluster and dumps it again with the current pg_dump. That ends the problem of old dumps being in an older format.
6. **Compare every object; never reset them all.**
   - Remove the drop-all and re-add-all of foreign keys and indexes, and the `-nfk` flag.
   - Foreign keys, indexes and constraints are compared like any other object.
7. **Make the output safe to review.**
   - Wrap the script in `BEGIN` and `COMMIT`.
   - Put destructive statements in their own final section, marked `-- DESTRUCTIVE`.
   - Add `-- WARNING` comments where a statement may fail on existing data.
8. **Keep the database-specific code behind plug-in points.**
   - Each database gets a reader and a writer. Only the PostgreSQL ones are built now.
   - The diff engine in the middle does not depend on any database.
   - Adding MySQL or SQL Server later means writing one reader and one writer. The diff engine and the tests stay as they are.
   - Each database's objects are copied from its own dump. The tool does not translate a schema from one database to another (see section 6).

## 3. How each kind of object is handled

| pg_dump Type | Added | Removed | Changed |
|---|---|---|---|
| SCHEMA, EXTENSION | copy from dump | DROP (destructive) | ignore version-only changes |
| TYPE (enum) | copy from dump | DROP (destructive) | new values → `ALTER TYPE ... ADD VALUE`; values removed or reordered → MANUAL |
| TYPE / DOMAIN (other) | copy from dump | DROP | drop and re-create, with a warning |
| SEQUENCE, SEQUENCE OWNED BY | copy from dump | DROP | `ALTER SEQUENCE` for option changes; never reset the current value |
| TABLE | copy from dump | DROP (destructive) | column diff (below) |
| DEFAULT (separate `SET DEFAULT`) | `SET DEFAULT` | `DROP DEFAULT` | `SET DEFAULT` |
| CONSTRAINT, FK CONSTRAINT, CHECK CONSTRAINT | copy from dump | `DROP CONSTRAINT` | drop and add again |
| INDEX | copy from dump | `DROP INDEX` | drop and create again |
| VIEW, MATERIALIZED VIEW | copy from dump | DROP | drop and create again; also re-create views that use a table whose columns change |
| FUNCTION, PROCEDURE, AGGREGATE | copy from dump | `DROP FUNCTION f(args)` | `CREATE OR REPLACE` |
| TRIGGER, POLICY, RULE | copy from dump | `DROP ... ON table` | drop and create again |
| COMMENT | copy from dump | `COMMENT ... IS NULL` | copy from dump |
| ACL, owner | skipped unless `--privileges` / `--owners` is given | | |
| Any other type | copy from dump | MANUAL | MANUAL, with the old and new SQL |

**Column diff for tables.** Each column is parsed into name, type text, collation, default, nullability, identity and generated expression. Type text is everything up to the first `COLLATE`, `DEFAULT`, `NOT`, `NULL`, `GENERATED`, `CONSTRAINT` or `CHECK` keyword at the top level. CHECK constraints written inside `CREATE TABLE` become constraint entries, keyed by table and name. The column changes are:

- **New column:** `ADD COLUMN`. If it is `NOT NULL` with no default, add a WARNING.
- **Removed column:** `DROP COLUMN`. This is destructive. If a column of the same type was added to the same table, add a "possible rename" note.
- **Type change:** `ALTER COLUMN ... TYPE new USING col::new`, with a WARNING.
- **Nullability and defaults:** `SET` or `DROP NOT NULL`, and `SET` or `DROP DEFAULT`.
- **Identity and generated columns:** `ADD`, `SET` or `DROP` the identity. A changed generated expression means dropping and adding the column, with a WARNING.
- **Ignored:** differences in column order only.
- **Table options:** a difference in `UNLOGGED`, `PARTITION BY` or `INHERITS` gets a MANUAL comment.

**Output sections:**
1. A header comment, `BEGIN;` and `SET check_function_bodies = false;`.
2. Drops, in reverse order of the old dump. These cover triggers, foreign keys, views, indexes and constraints that were removed or changed, and views that must be dropped before a column type changes.
3. Creates and alters, in the order of the new dump.
4. The DESTRUCTIVE section: drop removed columns, tables, sequences, functions, types and schemas.
5. `COMMIT;`.

## 4. Code structure

Use Java 17 or later, with no dependencies, and keep `build.sh`.

```
dbsync/                 code shared by all databases
  DumpEntry             record: kind, schema, name, statements, normalizedText,
                        position in the dump; tables also carry a TableDef
  TableDef, ColumnDef   tables and columns, held as text in the database's own SQL
  Change                one change: ADD, DROP or REPLACE of an entry, or a column change
  Differ                compares two List<DumpEntry> and returns List<Change>; never prints
  Dialect               interface: name(), reader(), writer()
  DumpReader            interface: List<DumpEntry> read(Path dump)
  ScriptWriter          interface: void write(List<Change>, Options, PrintStream)
  Main                  command line; picks the dialect from --db (default postgres)
dbsync/postgres/        the PostgreSQL code
  PgLexer               quoted identifiers; '...', E'...' and U&'...' strings;
                        dollar quotes; -- and nested /* */ comments; psql backslash lines
  PgDumpReader          splits the dump at the pg_dump headers into DumpEntry objects;
                        TableParser fills in each TableDef
  PgScriptWriter        the output sections, ALTER syntax, DROP forms,
                        BEGIN/COMMIT, and the WARNING, MANUAL and DESTRUCTIVE comments
  PgDialect
```

What belongs where:
- **`Differ`:**
  - matching entries by key;
  - deciding what is added, removed or changed by comparing normalized text;
  - the column diff (name, type text, default, nullability, identity, generated expression);
  - the "possible rename" hint.

  It does not need to know how any type or default is written.
- **The reader:** splitting the dump, identifying each object, normalizing text for comparison, parsing tables, and recording each entry's position for ordering.
- **The writer:**
  - all generated SQL and the order of the output sections;
  - whether the patch can run in one transaction;
  - which object types are dropped and re-created and which are altered in place, for example `CREATE OR REPLACE` or `ALTER TYPE ... ADD VALUE` (the table in section 3 is the PostgreSQL writer's rules);
  - what is MANUAL.
- **Object kinds:** `DumpEntry.kind` is a string set by the reader, such as pg_dump's `Type`. `Differ` treats it as part of the key and never interprets it.

Command line: `dbsync4 [--db postgres] [options] old.sql new.sql > patch.sql`. The options are `--privileges`, `--owners` and `--no-transaction`, plus `--no-drops` if you choose that in question 1 below.

What later readers and writers would need to handle (not built now):
- **MySQL:** `mysqldump --no-data` writes each table as one self-contained `CREATE TABLE`, with its indexes and foreign keys inside it, in alphabetical order.
  - The reader would split out indexes and foreign keys as separate entries.
  - The writer would order its statements by itself, or turn off `FOREIGN_KEY_CHECKS` while the patch runs.
  - MySQL cannot roll back schema changes, so there is no transaction wrapper.
- **SQL Server:** there is no standard dump format. You would first have to settle on one way of scripting the schema, such as `sqlpackage` or SMO scripting with fixed options.

## 5. Milestones

Each milestone builds and works.

1. **Safety net. (Done 2026-12-03.)**
   - Deleted the SQL Server, Oracle and `-tp` code, which took the source from 2,993 lines to 1,533. The PostgreSQL output is byte-for-byte the same as before, in both diff mode and single-schema mode.
   - Added four fixture cases in `test/fixtures/postgres/`:
     - `booklion` holds the real pg_dump 9.x pair.
     - `booklion-pg18` is the same pair dumped by pg_dump 18.6.
     - `features` is the feature-probe schema from section 1.
     - `alter-columns` changes column types, nullability and defaults, a CHECK constraint, a foreign-key action and an index, and drops a column and a table.
   - `test/make-fixtures.sh` rebuilds the generated cases from their source `.sql` files.
   - Added `test.sh`. It compares the tool's stdout, stderr and exit code with the expected files recorded for each case; `--update` records new ones. The expected files hold the original engine's output, right or wrong.
   - Added `roundtrip.sh` and its helper `test/lib.sh`, which:
     - start a throwaway `initdb` cluster that listens only on a Unix socket in a temporary directory;
     - load the old dump;
     - apply the patch with `ON_ERROR_STOP`;
     - dump the result again and compare it with a dump of the new schema, ignoring column order;
     - delete the cluster.
   
     This round trip is the main test of correctness.
   - **Baseline:** all four cases fail the round trip on the original engine.
     - `booklion` and `booklion-pg18`: the sequence and `SET DEFAULT` are missing.
     - `alter-columns`: the `ON DELETE CASCADE` is lost.
     - `features`: the parser loses its place and the tool exits with code 10.
   - Moved forward from milestone 5: `build/` and `test/out/` were added to `.gitignore`, and `build.sh` now stops on a compile error.
   - Moved to milestone 2: the built-in Java runner for unit tests. Nothing in the old code is worth unit-testing; the first unit tests will be for `PgLexer`.
2. **New reader and whole-object diff. (Done 2026-12-03.)**
   - Replaced the old engine completely; its classes were deleted. The new code is Java 17, built with `--release 17 -Xlint:all`, and has no warnings.
   - **Shared code** (`dbsync/`): `Dialect`, `DumpReader`, `ScriptWriter`, `Dump`, `DumpEntry`, `Change` and `Differ`. None of it contains PostgreSQL code.
   - **PostgreSQL code** (`dbsync/postgres/`):
     - `PgLexer` follows psql's own rules for splitting statements, including `BEGIN ATOMIC` bodies.
     - `PgDumpReader` splits the dump into entries by pg_dump's headers.
     - `PgSql` reads names out of statements and quotes identifiers.
     - `PgScriptWriter` writes the patch, following the rules in section 3.
   - **Unit tests:** `test.sh` now compiles the tests in `test/java/` and runs them with a built-in runner (`dbsync.test.TestRunner`, no JUnit). There are 24 tests: for the lexer, the reader, the `PgSql` helpers and `Differ`.
   - **Foreign keys and indexes** are now compared like any other object, and the drop-all and re-add-all reset is gone. An unchanged foreign key is dropped and created again only when a key it references (a PK, a UNIQUE constraint or a unique index) is.
   - **New fixture `objects`:** it adds, removes and changes every kind of object except table columns. It covers:
     - an extension, a schema, an enum and a domain;
     - indexes, including an expression index with a WHERE clause;
     - a unique constraint that an unchanged foreign key depends on;
     - a foreign-key action;
     - a removed table with a serial column;
     - sequences;
     - functions: a body change, a result-type change, and a `BEGIN ATOMIC` body;
     - a procedure, a trigger, a policy;
     - a view with a comment and a grant, a materialized view;
     - comments;
     - a partitioned table.
     
     It **passes the round trip.**
   - **The other four cases** now differ from the new schema only in the columns of existing tables, which are MANUAL until milestone 3.
     - `features` produces everything else correctly: the identity column, the enum, the view, the function, the trigger, the gin and partial indexes, the `ON DELETE CASCADE` foreign key and the second schema.
     - The BookLion patches stop applying at a comment on a column that the MANUAL table change has not added yet.
   - **Moved forward from later milestones:**
     - The three-section layout, including the DESTRUCTIVE section (from milestone 4), because drops have to be put in order anyway.
     - MANUAL comments, and WARNING comments for a function whose result type changes and for a re-created materialized view (from milestone 4).
     - The new command line, `dbsync4 [--db postgres] old.sql new.sql`, which replaces `-ip`/`-op`/`-nfk`. The single-schema mode was dropped. (From milestone 5.)
   - **Not done yet:**
     - `--privileges` and `--owners` (milestone 5). ACL entries and owner statements are skipped, except that an object that is re-created gets the old dump's GRANTs back.
     - Changes to existing enums, domains, types, schemas and extensions are MANUAL. Enum values are milestone 4.
3. **Table diff. (Done 2026-12-03.)**
   - **Shared model** (`dbsync/`): `TableDef`, `ColumnDef` and `Sql` (text as written plus a normalized form). `DumpEntry` gained `table` and `parent`, `Change` gained a `TableDiff`. `Differ` compares two parsed tables column by column, matched by name, so column order alone is not a change.
   - **`PgTableParser`** reads pg_dump's `CREATE TABLE`. For each column it records:
     - the type and collation;
     - the default, including a multi-line `CASE`;
     - `[CONSTRAINT n] NOT NULL [NO INHERIT]`;
     - a `GENERATED` clause;
     - anything else.
     
     It also records the table options and the extra statements in the entry (STATISTICS, STORAGE, COMPRESSION). Typed tables, `PARTITION OF` and foreign tables are not read; a change to one is MANUAL.
   - **CHECK constraints** written inside `CREATE TABLE` become CHECK CONSTRAINT entries, with the table as their parent. A new table creates them itself; on an existing table they are added, dropped or re-created like any constraint, with their comments.
   - **Old dumps:** constraints, triggers, policies, rules and defaults from pg_dump before PostgreSQL 11 get the current name, `"table name"`. This fixed the BookLion defaults, which were all named `history_id`.
   - **Column changes**, in the CREATE section at the table's place:
     - `ADD COLUMN`. A new identity column is added with its identity, and a new serial column with its default (its new sequence is created first), so that existing rows get values. NOT NULL with no default gets a WARNING.
     - `TYPE ... USING col::type`, with a WARNING. A changed default is dropped first.
     - `SET`/`DROP DEFAULT`, and `SET`/`DROP NOT NULL`, with a WARNING on SET. A named or NO INHERIT not-null uses PostgreSQL 18's `ADD CONSTRAINT ... NOT NULL`.
     - Generated columns: `SET EXPRESSION` (PostgreSQL 17 or later) or `DROP EXPRESSION`; a change between generated and ordinary drops and adds the column, with a WARNING.
     - Extra statements that were added or changed are copied. Ones that were removed are MANUAL.
     - Table options (UNLOGGED, INHERITS, PARTITION BY, WITH) are MANUAL.
   - **Removed columns** are dropped in the DESTRUCTIVE section; comments on them are not dropped separately. If an added column has exactly the same definition, a NOTE suggests `RENAME COLUMN`.
   - **Identity changes** use `SET GENERATED` and `SET` for each sequence option, so the sequence keeps its current value.
   - **Partitions:** changes that the parent's change already makes on its partitions (columns, types, CHECK constraints) are not repeated for the partition.
   - **New fixture `tables`:** it covers all of the above, including a partitioned and an inheritance parent, a column reordering and a rename.
   - **Tests:** all six cases pass the round trip. The `tables` patch was also applied to tables with rows: the new serial and identity columns got values, and the column with a WARNING failed as expected. There are 40 unit tests.
   - **Not done** (left for milestone 4):
     - Views that use a column whose type changes still make `ALTER COLUMN TYPE` fail; the WARNING says so.
     - New constraints on tables with rows have no WARNING yet.
4. **Ordering and safety. (Done 2026-12-03.)**
   - **Objects that use what changes** are dropped first and created again afterwards, with their comments and grants, because PostgreSQL refuses the change otherwise:
     - for a column whose type, collation or generated expression changes: views, materialized views, rules, policies and triggers that use it;
     - for a table, view or routine that is dropped or re-created: those, plus indexes, defaults and CHECK constraints that use it;
     - in turn, objects that use a re-created view, for example a view on a view, a materialized view's index, or a view's INSTEAD OF trigger;
     - a column default inside `CREATE TABLE` that calls a re-created routine is dropped and set again.
     
     Use is judged by the names an object's SQL contains, so an object may be re-created that did not need to be; that is safe. Routines with SQL-standard bodies and generated columns that use a re-created routine are not handled; the WARNING says so.
   - **Enum values:** new values are added with `ALTER TYPE ... ADD VALUE IF NOT EXISTS ... BEFORE/AFTER`, in a section before the transaction. A value added inside a transaction cannot be used until it commits, and the patch may use it. Removed or reordered values are MANUAL.
   - **Transaction:** everything else is wrapped in `BEGIN` and `COMMIT`; `--no-transaction` leaves them out. The header says to apply the patch with `psql -v ON_ERROR_STOP=1`.
   - **DESTRUCTIVE section:** active, as recommended in question 1, which has no answer yet.
   - **WARNINGs:** a new or changed PK, UNIQUE, EXCLUDE, CHECK or foreign-key constraint, or unique index, on an existing table gets a WARNING that it checks the existing rows (not for `NOT VALID`).
   - **New fixture `depends`:** it covers:
     - a column type change used by a view, a view on that view, a materialized view with an index, an INSTEAD OF trigger, a policy and an `UPDATE OF` trigger;
     - a changed view with an unchanged view on it;
     - a function whose result type changes, used by a view and a column default;
     - enum values that the same patch uses.
     
     All seven cases pass the round trip; there are 44 unit tests.
5. **Finish. (Done 2026-12-03.)**
   - **Version check:** when the two dumps' `-- Dumped by pg_dump version` lines differ, or only one dump has one, DBSync4 warns on stderr and in the patch header, and points to `redump.sh`.
   - **`redump.sh`** starts a throwaway cluster, creates the roles the dump names, loads the dump and writes `pg_dump --schema-only` of it; extra arguments go to pg_dump. Re-dumping `booklion/old.sql` gives exactly `booklion-pg18/old.sql`.
   - **`--privileges`:** a changed ACL or DEFAULT ACL entry is undone statement by statement, last first (GRANT becomes REVOKE and the other way round), and then the new statements are applied. Forms that cannot be undone, such as `SET SESSION AUTHORIZATION`, are MANUAL. Default privileges are changed right after the schemas are created, so the objects the patch creates get the new defaults. Privileges of a removed object go with it; a re-created object gets the new dump's grants instead of the old ones. Default privileges are named with their role, because pg_dump names them only by kind.
   - **`--owners`:** new and re-created objects get their owner right after they are created, and objects whose owner changed get `ALTER ... OWNER TO`.
   - Without the options, the header has a NOTE when privileges differ, or when owners differ or a new object's owner is not the one role that owns the old schema.
   - **New fixture `privileges`** (run with both options, from its `options` file; its `roles.sql` creates the roles first) covers table, column, sequence, function, type and schema privileges, default privileges for two roles, a re-created view, a removed table, new objects and changed owners.
   - The 9.x header form `Owner: x; Tablespace: ` is read correctly.
   - Removed `src/META-INF/MANIFEST.MF`; `MANIFEST.MF` keeps only the Main-Class.

     All eight cases pass the round trip, and the seven older ones also pass with `--privileges --owners`; there are 51 unit tests.

## 6. Known limits (stated in the README, not solved)

- **Renames** cannot be detected from dumps. They come out as a drop plus an add, with a hint.
- **Data migrations** are out of scope: backfills and value conversions beyond `USING col::type`.
- **These need hand edits:**
  - removing or reordering enum values
  - changing a table's partitioning
  - re-filling a materialized view after it is re-created
- **Comparing dumps from different pg_dump versions** is only supported through `redump.sh`.
- **Roles** are not created or dropped; `--privileges` and `--owners` need them to exist.
- **Privileges and an owner change on the same object:** the old grants are undone after the owner changes, so grants that name the old owner may come out wrong.
- **Translating between databases** (for example a PostgreSQL schema to SQL Server) is not supported. The old single-file `-om`/`-oo` modes did this. It would need a shared type and expression model, which would be a separate feature.

## 7. Questions for you

1. **Destructive statements:** should the tool write them active, or commented out by default (with a flag to enable them)?
   - I recommend writing them active, in the marked final section, because you review every patch anyway. Milestone 4 does this for now.
2. **Test fixtures:** the BookLion2 schema dumps are now copied into `test/fixtures/postgres/` as part of milestone 1. Remove them before committing if they should not be in this public repository.
3. **Existing tools:** do you want to look at these before investing in the rewrite? Several already do this job:
   - migra, whose original is archived; a maintained fork, MigraDiff, can diff dump files;
   - Stripe's pg-schema-diff;
   - pgquarrel.
   
   None of them would keep your current workflow and Java tooling exactly as it is. This plan assumes you keep DBSync4.
