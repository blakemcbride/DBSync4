package dbsync;

/**
 * A piece of SQL as written in the dump, and a normalized form of it in which
 * only meaningful differences remain.  Pieces are compared by the normalized form
 * and written out with the text.
 *
 * @param text       the SQL exactly as written
 * @param normalized the form used for comparison
 */
public record Sql(String text, String normalized) {

	/** True if both are null, or both have the same normalized form. */
	public static boolean same(Sql a, Sql b) {
		if (a == null || b == null)
			return a == b;
		return a.normalized.equals(b.normalized);
	}
}
