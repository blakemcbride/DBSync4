package dbsync;

/**
 * Choices from the command line that change how the patch is written.
 *
 * @param transaction wrap the patch in one transaction, so that it is applied
 *                    completely or not at all
 */
public record Options(boolean transaction) {

	/** The options used when none are given. */
	public static final Options DEFAULTS = new Options(true);
}
