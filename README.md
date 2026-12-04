# DBSync4 - SQL Database Schema Sync Utility

This utility is designed to synchronize the schema between two SQL databases.
It does this by reading in the schema for two databases, discovering the differences,
and creating a script to update one database schema to be the same as the other.

Here is an example of how it is used.  Let's say you have a production system and
a development system - each with their own database.  At the point of deployment 
both schemas are the same.  Then, as you develop the system further, you make schema 
changes to the development database.  When you're ready to deploy you need a script to 
update the production system to be the same as your development system.  DBSync 4 
creates the needed SQL update script by reading the schema of both and generating
the SQL update script.

## More Details

The reason DBSync is called DBSync4 is that it is the fourth version of this utility.

It supports PostgreSQL only.  Support for Microsoft SQL Server, which went unused for more than
ten years, has been removed.  It has been used in a production environment for more than ten years.

The tool is being reworked to handle any schema that `pg_dump` produces; see
[UpgradePlan.md](UpgradePlan.md).

Run ```build.sh``` to build (Java 17 or later).  Make both dumps with `pg_dump --schema-only`,
using the same pg_dump version, then:

```
java -jar build/DBSync4.jar [--no-transaction] old-schema.sql new-schema.sql > patch.sql
psql -v ON_ERROR_STOP=1 -d mydb -f patch.sql
```

The script it generates has these sections:

1. New enum values, which run first, outside the transaction
2. Drop objects that were removed, or that must be dropped and created again
3. Create new objects and change existing ones
4. DESTRUCTIVE: drop removed columns, tables, sequences, functions, types, schemas and extensions

Sections 2 to 4 are wrapped in `BEGIN` and `COMMIT`, so the patch is applied completely or not at
all; `--no-transaction` leaves them out.  Views, triggers, policies and similar objects that use
something that changes are dropped and created again around the change.

New objects are created with the new dump's own SQL, so any kind of object pg_dump writes is
handled.  Existing tables are changed column by column with `ALTER TABLE`.  Indexes and foreign keys
are only touched when they change.  Statements that can fail on existing data, such as adding a
`NOT NULL` column with no default or changing a column's type, get a `-- WARNING:` comment.
Anything DBSync4 cannot do itself is written as a `-- MANUAL:` comment that shows the old and new
definitions.

Run ```test.sh``` to check the output against recorded results, and ```roundtrip.sh``` to apply
each test patch to a throwaway PostgreSQL cluster and confirm that it produces the new schema.

You may want to take a look at [Stack360](https://github.com/blakemcbride/Stack360-Backend)
It contains code to perform automatic schema updates when production systems are updated.

Home for this project is [https://github.com/blakemcbride/DBSync4](https://github.com/blakemcbride/DBSync4)

