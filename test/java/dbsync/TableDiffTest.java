package dbsync;

import static dbsync.test.Assert.check;
import static dbsync.test.Assert.equal;

import java.util.List;

class TableDiffTest {

	private static Sql sql(String s) {
		return s == null ? null : new Sql(s, s);
	}

	private static ColumnDef column(String name, String type, String notNull) {
		String def = type + (notNull == null ? "" : " " + notNull);
		return new ColumnDef(name, sql(def), sql(type), null, null, sql(notNull), null, null);
	}

	private static TableDef table(List<ColumnDef> columns, String... extras) {
		List<Sql> x = new java.util.ArrayList<>();
		for (String e : extras)
			x.add(sql(e));
		return new TableDef(columns, sql(""), x);
	}

	static void testColumnOrderIsNotADifference() {
		ColumnDef a = column("a", "integer", null);
		ColumnDef b = column("b", "text", "NOT NULL");
		check(TableDiff.of(table(List.of(a, b)), table(List.of(b, a))).isEmpty(), "same columns, other order");
	}

	static void testAddedDroppedAndChanged() {
		TableDiff d = TableDiff.of(
				table(List.of(column("a", "integer", null), column("b", "text", null), column("c", "date", null))),
				table(List.of(column("a", "bigint", null), column("c", "date", null), column("d", "text", null))));
		equal(1, d.added().size());
		equal("d", d.added().get(0).name());
		equal(1, d.dropped().size());
		equal("b", d.dropped().get(0).name());
		equal(1, d.changed().size());
		equal("integer", d.changed().get(0).oldColumn().type().text());
		equal("bigint", d.changed().get(0).newColumn().type().text());
		check(!d.optionsChanged(), "options are the same");
	}

	static void testExtraStatements() {
		List<ColumnDef> cols = List.of(column("a", "integer", null));
		TableDiff d = TableDiff.of(table(cols, "x1", "x2"), table(cols, "x2", "x3"));
		equal(List.of(sql("x3")), d.extrasAdded());
		equal(List.of(sql("x1")), d.extrasRemoved());
		check(TableDiff.of(table(cols, "x1", "x2"), table(cols, "x2", "x1")).isEmpty(), "order of extras");
	}

	static void testOptions() {
		List<ColumnDef> cols = List.of(column("a", "integer", null));
		TableDiff d = TableDiff.of(table(cols), new TableDef(cols, sql("UNLOGGED"), List.of()));
		check(d.optionsChanged(), "options changed");
		check(!d.isEmpty(), "a change of options is a difference");
	}
}
