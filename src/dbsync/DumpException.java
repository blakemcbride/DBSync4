package dbsync;

/** A dump file that cannot be read: bad syntax, or not the kind of dump expected. */
public class DumpException extends Exception {

	private static final long serialVersionUID = 1L;

	public DumpException(String message) {
		super(message);
	}
}
