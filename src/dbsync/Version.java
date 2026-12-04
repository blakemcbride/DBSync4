package dbsync;

/** The version of DBSync4, shown by --version and in the header of every patch. */
public final class Version {

	/** Raise it for each release; then run ./test.sh --update, since every patch header shows it. */
	public static final String VERSION = "5.0";

	private Version() {
	}
}
