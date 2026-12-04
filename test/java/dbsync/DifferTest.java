package dbsync;

import static dbsync.test.Assert.equal;

import java.util.List;
import java.util.Map;

class DifferTest {

	private static DumpEntry entry(String kind, String name, String sql, int position) {
		return new DumpEntry(kind, "public", name, "", List.of(sql), List.of(), sql, position);
	}

	private static Dump dump(DumpEntry... entries) {
		return new Dump("test", null, List.of(), List.of(entries));
	}

	static void testAddDropReplaceAndUnchanged() {
		Dump oldDump = dump(entry("TABLE", "a", "CREATE TABLE a ( x int ) ;", 0),
				entry("TABLE", "b", "CREATE TABLE b ( x int ) ;", 1),
				entry("INDEX", "i", "CREATE INDEX i ON a ( x ) ;", 2));
		Dump newDump = dump(entry("TABLE", "a", "CREATE TABLE a ( x int ) ;", 0),
				entry("INDEX", "i", "CREATE INDEX i ON a ( x DESC ) ;", 1),
				entry("VIEW", "v", "CREATE VIEW v AS SELECT 1 ;", 2));
		List<Change> changes = Differ.diff(oldDump, newDump);
		equal(3, changes.size());
		equal(Change.Type.DROP, changes.get(0).type());
		equal("b", changes.get(0).oldEntry().name());
		equal(Change.Type.REPLACE, changes.get(1).type());
		equal("i", changes.get(1).newEntry().name());
		equal(Change.Type.ADD, changes.get(2).type());
		equal("v", changes.get(2).newEntry().name());
	}

	static void testSameNameDifferentKindIsDifferentObject() {
		List<Change> changes = Differ.diff(dump(entry("TABLE", "x", "t", 0)), dump(entry("VIEW", "x", "v", 0)));
		equal(2, changes.size());
		equal(Change.Type.DROP, changes.get(0).type());
		equal(Change.Type.ADD, changes.get(1).type());
	}

	static void testDuplicateKeysAreKept() {
		Map<String, DumpEntry> index = Differ.index(List.of(entry("ACL", "x", "a", 0), entry("ACL", "x", "b", 1)));
		equal(2, index.size());
	}

	static void testIdenticalDumpsHaveNoChanges() {
		Dump d = dump(entry("TABLE", "a", "CREATE TABLE a ( ) ;", 0));
		equal(0, Differ.diff(d, d).size());
	}
}
