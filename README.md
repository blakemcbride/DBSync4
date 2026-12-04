# DBSync4 - SQL Database Schema Sync Utility

DBSync4 compares two schemas and writes a SQL script that changes the first into the second.

Say you have a production system and a development system, each with its own database. At
deployment both schemas are the same. As development goes on, you change the development
database. When you are ready to deploy, you need a script that brings production up to date.
DBSync4 writes that script from schema dumps of the two databases.

It supports PostgreSQL. DBSync4 is the fourth generation of the utility, which has been used in
production for more than ten years; releases are numbered separately (`--version` prints the
number, and each patch records it in its header). Support for Microsoft SQL Server, unused for more than ten
years, has been removed; the code keeps each database behind its own reader and writer, so others
can be added.

## Use

Build it with `./build.sh` (Java 17 or later; no other dependencies). Then:

```
pg_dump --schema-only -d proddb > old.sql
pg_dump --schema-only -d devdb  > new.sql
java -jar build/DBSync4.jar old.sql new.sql > patch.sql
# review patch.sql
psql -v ON_ERROR_STOP=1 -d proddb -f patch.sql
```

Options:

| Option | Effect |
|---|---|
| `--privileges` | also change privileges: `GRANT`, `REVOKE` and `ALTER DEFAULT PRIVILEGES` |
| `--owners` | also change owners, and give new objects the owner they have in the new dump |
| `--no-transaction` | do not wrap the patch in `BEGIN` and `COMMIT` |
| `--db postgres` | the database the dumps come from (the default, and the only one for now) |
| `--version` | print the version |

Without `--privileges` and `--owners`, privileges and owners are left as they are, and new
objects belong to the user who applies the patch; the patch header says when they differ.
Roles are never created or dropped.

### Dumps from different pg_dump versions

DBSync4 compares the SQL that pg_dump writes, so both dumps must come from the same pg_dump
version; otherwise every difference in how the versions write SQL shows up as a change. DBSync4
warns when the versions differ. To bring an old dump file up to date, run it through
`redump.sh`, which loads it into a throwaway PostgreSQL cluster and dumps it again with the
installed pg_dump:

```
./redump.sh old-from-pg12.sql > old.sql
```

Give it the same pg_dump options you used for the other dump, such as `--no-owner`.

## The patch

The patch has these sections:

1. New enum values, which run first, outside the transaction, so that the patch can use them
2. Drop objects that were removed, or that must be dropped and created again
3. Create new objects and change existing ones
4. DESTRUCTIVE: drop removed columns, tables, sequences, routines, types, schemas and extensions

Sections 2 to 4 are wrapped in `BEGIN` and `COMMIT`, so the patch is applied completely or not
at all.

- New objects are created with the new dump's own SQL, so any kind of object pg_dump writes is
  handled.
- Existing tables are changed column by column with `ALTER TABLE`; column order is ignored.
- Views, triggers, policies, indexes and similar objects that use something that changes are
  dropped and created again around the change.
- Indexes and foreign keys are touched only when they change, or when a key they depend on is
  re-created.
- Statements that can fail on existing data, such as a new `NOT NULL` column without a default,
  a new unique constraint or a change of column type, get a `-- WARNING:` comment.
- Anything DBSync4 cannot do itself is written as a `-- MANUAL:` comment with the old and new
  definitions.

## Limits

- Renames cannot be seen in dumps: they come out as a drop and an add, with a hint.
- Data migrations are out of scope.
- Removing or reordering enum values, and changing a table's options (such as `UNLOGGED`,
  storage parameters or partitioning), need hand edits (MANUAL).
- A materialized view that is re-created is empty until it is refreshed.
- A routine with a SQL-standard body, or a generated column, that uses a function DBSync4 has to
  drop and create again makes the drop fail (the WARNING says so).

## Tests

- `./test.sh` runs the unit tests, then compares the tool's output for each case in
  `test/fixtures/postgres/` with the recorded output.
- `./roundtrip.sh` applies each case's patch to a throwaway PostgreSQL cluster and checks that
  the result dumps the same as the new schema.

`roundtrip.sh` and `redump.sh` need `initdb`, `pg_ctl`, `psql` and `pg_dump` on `PATH`, or
`PG_BIN` set to their directory.

## See also

[Stack360](https://github.com/blakemcbride/Stack360-Backend) contains code that updates schemas
automatically when production systems are updated.

Home for this project is [https://github.com/blakemcbride/DBSync4](https://github.com/blakemcbride/DBSync4)
