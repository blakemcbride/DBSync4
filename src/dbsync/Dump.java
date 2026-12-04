package dbsync;

import java.util.List;

/**
 * A schema dump read from a file.
 *
 * @param source   the file it was read from, as given on the command line
 * @param producer the program and version that wrote it (such as "pg_dump version 18.6"),
 *                 or null if the dump does not say
 * @param settings session settings from the dump (SET statements and the like), in order,
 *                 without repeats; a patch starts with the new dump's settings
 * @param entries  the objects in the dump, in the order they appear
 */
public record Dump(String source, String producer, List<String> settings, List<DumpEntry> entries) {

	/**
	 * A warning if two dumps may have been written by different versions of the
	 * dump program, whose differences in writing SQL would show up as changes;
	 * otherwise null.  It has no final period.
	 */
	public static String producerWarning(Dump oldDump, Dump newDump) {
		String x = oldDump.producer();
		String y = newDump.producer();
		if (x == null && y == null || x != null && x.equals(y))
			return null;
		if (x == null)
			return "the old dump does not say which version made it, and the new one was made by " + y;
		if (y == null)
			return "the new dump does not say which version made it, and the old one was made by " + x;
		return "the old dump was made by " + x + " and the new one by " + y;
	}
}
