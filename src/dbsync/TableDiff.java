package dbsync;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The differences between two versions of a table.  Columns are matched by name,
 * so a difference in column order alone is not a difference.
 *
 * @param added          columns only in the new table, in new order
 * @param dropped        columns only in the old table, in old order
 * @param changed        columns in both whose definitions differ, in new order
 * @param optionsChanged true if the table options differ
 * @param extrasAdded    extra statements only in the new table
 * @param extrasRemoved  extra statements only in the old table
 */
public record TableDiff(List<ColumnDef> added, List<ColumnDef> dropped, List<ColumnChange> changed,
		boolean optionsChanged, List<Sql> extrasAdded, List<Sql> extrasRemoved) {

	/** A column whose definition changed. */
	public record ColumnChange(ColumnDef oldColumn, ColumnDef newColumn) {
	}

	/** Compares two versions of a table. */
	public static TableDiff of(TableDef oldTable, TableDef newTable) {
		Map<String, ColumnDef> oldColumns = byName(oldTable.columns());
		Map<String, ColumnDef> newColumns = byName(newTable.columns());
		List<ColumnDef> added = new ArrayList<>();
		List<ColumnDef> dropped = new ArrayList<>();
		List<ColumnChange> changed = new ArrayList<>();
		for (ColumnDef o : oldTable.columns())
			if (!newColumns.containsKey(o.name()))
				dropped.add(o);
		for (ColumnDef n : newTable.columns()) {
			ColumnDef o = oldColumns.get(n.name());
			if (o == null)
				added.add(n);
			else if (o.differsFrom(n))
				changed.add(new ColumnChange(o, n));
		}
		return new TableDiff(List.copyOf(added), List.copyOf(dropped), List.copyOf(changed),
				!Sql.same(oldTable.options(), newTable.options()),
				missingFrom(newTable.extras(), oldTable.extras()), missingFrom(oldTable.extras(), newTable.extras()));
	}

	/** True if the tables are the same apart from column order. */
	public boolean isEmpty() {
		return added.isEmpty() && dropped.isEmpty() && changed.isEmpty() && !optionsChanged && extrasAdded.isEmpty()
				&& extrasRemoved.isEmpty();
	}

	private static Map<String, ColumnDef> byName(List<ColumnDef> columns) {
		Map<String, ColumnDef> map = new LinkedHashMap<>();
		for (ColumnDef c : columns)
			map.put(c.name(), c);
		return map;
	}

	/** The pieces of a that are not in b. */
	private static List<Sql> missingFrom(List<Sql> a, List<Sql> b) {
		List<Sql> out = new ArrayList<>();
		for (Sql x : a) {
			boolean found = false;
			for (Sql y : b)
				found |= Sql.same(x, y);
			if (!found)
				out.add(x);
		}
		return List.copyOf(out);
	}
}
