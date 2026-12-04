package dbsync.postgres;

import dbsync.Dialect;
import dbsync.DumpReader;
import dbsync.ScriptWriter;

/** PostgreSQL: reads plain-format pg_dump --schema-only files and writes PostgreSQL patches. */
public final class PgDialect implements Dialect {

	@Override
	public String name() {
		return "postgres";
	}

	@Override
	public DumpReader reader() {
		return new PgDumpReader();
	}

	@Override
	public ScriptWriter writer() {
		return new PgScriptWriter();
	}

	@Override
	public String sameVersionHint() {
		return "run redump.sh on the older dump to dump it again with the current pg_dump";
	}
}
