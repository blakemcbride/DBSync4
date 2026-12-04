package dbsync;

/** Everything that is specific to one database: how to read its dumps and how to write its patches. */
public interface Dialect {

	/** The name used with --db, such as "postgres". */
	String name();

	DumpReader reader();

	ScriptWriter writer();
}
