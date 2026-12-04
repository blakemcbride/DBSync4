package dbsync;

import java.util.List;

/**
 * One object in a schema dump, such as a table, an index or a comment.
 *
 * @param kind            the kind of object, as the dump names it (for pg_dump, its "Type",
 *                        such as "TABLE" or "FK CONSTRAINT"); the diff treats it as part of the key
 * @param schema          the schema the object is in, or "-" when it has none
 * @param name            the object's name as the dump gives it (for pg_dump, for example
 *                        "author", "book book_pkey" or "f(integer, text)")
 * @param owner           the owning role, or "" if the dump does not say
 * @param statements      the SQL statements that create the object, exactly as written in the dump
 * @param ownerStatements statements that only set the owner; kept apart so that an owner
 *                        change alone does not count as a change
 * @param normalized      the statements in a form where only meaningful differences remain;
 *                        two entries are the same object definition when this text is equal
 * @param position        the entry's index in the dump, used to order the output
 * @param table           for a table the reader could parse, its columns and options;
 *                        otherwise null.  When both versions of a table have one, the
 *                        diff compares these instead of the normalized text.
 * @param parent          the key of the entry whose statements already create this
 *                        object, such as the table for a constraint written inside the
 *                        table definition; otherwise null
 */
public record DumpEntry(String kind, String schema, String name, String owner,
		List<String> statements, List<String> ownerStatements, String normalized, int position,
		TableDef table, String parent) {

	/** An entry that is not a parsed table and has no parent. */
	public DumpEntry(String kind, String schema, String name, String owner, List<String> statements,
			List<String> ownerStatements, String normalized, int position) {
		this(kind, schema, name, owner, statements, ownerStatements, normalized, position, null, null);
	}

	/** The same entry with another name. */
	public DumpEntry withName(String newName) {
		return new DumpEntry(kind, schema, newName, owner, statements, ownerStatements, normalized, position, table,
				parent);
	}

	/** The same entry with its table definition. */
	public DumpEntry withTable(TableDef newTable) {
		return new DumpEntry(kind, schema, name, owner, statements, ownerStatements, normalized, position, newTable,
				parent);
	}

	/** The text that identifies this object across two dumps. */
	public String key() {
		return key(kind, schema, name);
	}

	/** The key an entry with this kind, schema and name would have. */
	public static String key(String kind, String schema, String name) {
		return kind + '\u0001' + schema + '\u0001' + name;
	}

	/** True if the object is not in a schema. */
	public boolean schemaless() {
		return schema.isEmpty() || schema.equals("-");
	}
}
