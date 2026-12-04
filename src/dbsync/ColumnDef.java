package dbsync;

/**
 * One column of a table, in the database's own SQL.  Each part is null when the
 * column does not have it.
 *
 * @param name         the column name as a raw value (not quoted)
 * @param definition   everything after the name, as for ADD COLUMN
 * @param type         the data type
 * @param collation    the collation name
 * @param defaultValue the default expression, written in the column definition
 * @param notNull      the not-null clause, such as "NOT NULL"
 * @param generated    the GENERATED clause of a generated or identity column
 * @param other        anything else in the definition
 */
public record ColumnDef(String name, Sql definition, Sql type, Sql collation, Sql defaultValue, Sql notNull,
		Sql generated, Sql other) {

	/** True if any part of the definition differs.  The order of the parts does not matter. */
	public boolean differsFrom(ColumnDef o) {
		return !Sql.same(type, o.type) || !Sql.same(collation, o.collation)
				|| !Sql.same(defaultValue, o.defaultValue) || !Sql.same(notNull, o.notNull)
				|| !Sql.same(generated, o.generated) || !Sql.same(other, o.other);
	}
}
