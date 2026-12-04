package dbsync;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Compares two dumps object by object.  It knows nothing about any database:
 * objects are matched by {@link DumpEntry#key()} and compared by
 * {@link DumpEntry#normalized()}, except that two versions of a table that the
 * reader parsed are compared column by column.
 */
public final class Differ {

	private Differ() {
	}

	/**
	 * Returns the differences: a DROP for each object only in the old dump (in old
	 * order), then an ADD or REPLACE for each new object that is new or changed (in
	 * new order).  Unchanged objects give nothing, and neither do tables whose
	 * columns differ only in order.
	 */
	public static List<Change> diff(Dump oldDump, Dump newDump) {
		Map<String, DumpEntry> oldByKey = index(oldDump.entries());
		Map<String, DumpEntry> newByKey = index(newDump.entries());
		List<Change> changes = new ArrayList<>();
		for (Map.Entry<String, DumpEntry> e : oldByKey.entrySet())
			if (!newByKey.containsKey(e.getKey()))
				changes.add(Change.drop(e.getValue()));
		for (Map.Entry<String, DumpEntry> e : newByKey.entrySet()) {
			DumpEntry oldEntry = oldByKey.get(e.getKey());
			DumpEntry newEntry = e.getValue();
			if (oldEntry == null)
				changes.add(Change.add(newEntry));
			else if (oldEntry.table() != null && newEntry.table() != null) {
				TableDiff table = TableDiff.of(oldEntry.table(), newEntry.table());
				if (!table.isEmpty())
					changes.add(Change.replace(oldEntry, newEntry, table));
			} else if (!oldEntry.normalized().equals(newEntry.normalized()))
				changes.add(Change.replace(oldEntry, newEntry));
		}
		return changes;
	}

	/**
	 * Maps each entry's key to the entry, in dump order.  If a key occurs more
	 * than once, the later ones get "#2", "#3" and so on added, so no entry is lost.
	 */
	public static Map<String, DumpEntry> index(List<DumpEntry> entries) {
		Map<String, DumpEntry> map = new LinkedHashMap<>();
		for (DumpEntry entry : entries) {
			String key = entry.key();
			for (int n = 2; map.containsKey(key); n++)
				key = entry.key() + "#" + n;
			map.put(key, entry);
		}
		return map;
	}
}
