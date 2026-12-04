package dbsync;

/**
 * One difference between two dumps.
 *
 * @param type     what happened to the object
 * @param oldEntry the object in the old dump, or null for ADD
 * @param newEntry the object in the new dump, or null for DROP
 * @param table    for a REPLACE of a table whose versions could both be parsed, how
 *                 its columns and options changed; otherwise null
 */
public record Change(Type type, DumpEntry oldEntry, DumpEntry newEntry, TableDiff table) {

	public enum Type {
		/** The object is only in the new dump. */
		ADD,
		/** The object is only in the old dump. */
		DROP,
		/** The object is in both dumps with different definitions. */
		REPLACE
	}

	public static Change add(DumpEntry newEntry) {
		return new Change(Type.ADD, null, newEntry, null);
	}

	public static Change drop(DumpEntry oldEntry) {
		return new Change(Type.DROP, oldEntry, null, null);
	}

	public static Change replace(DumpEntry oldEntry, DumpEntry newEntry) {
		return new Change(Type.REPLACE, oldEntry, newEntry, null);
	}

	public static Change replace(DumpEntry oldEntry, DumpEntry newEntry, TableDiff table) {
		return new Change(Type.REPLACE, oldEntry, newEntry, table);
	}

	/** The new entry if there is one, otherwise the old one. */
	public DumpEntry entry() {
		return newEntry != null ? newEntry : oldEntry;
	}
}
