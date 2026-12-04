package dbsync;

/**
 * Choices from the command line that change how the patch is written.
 *
 * @param transaction wrap the patch in one transaction, so that it is applied
 *                    completely or not at all
 * @param privileges  compare and change privileges (GRANT and REVOKE)
 * @param owners      compare and change the owners of objects, and set the owners
 *                    of new ones
 */
public record Options(boolean transaction, boolean privileges, boolean owners) {

	/** The options used when none are given. */
	public static final Options DEFAULTS = new Options(true, false, false);
}
