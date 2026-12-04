package dbsync.test;

import java.util.Objects;

/** Checks for unit tests.  Each throws AssertionError when the check fails. */
public final class Assert {

	private Assert() {
	}

	public static void equal(Object expected, Object actual) {
		if (!Objects.equals(expected, actual))
			throw new AssertionError("expected <" + expected + "> but got <" + actual + ">");
	}

	public static void check(boolean condition, String what) {
		if (!condition)
			throw new AssertionError(what);
	}

	/** Code for {@link #fails}. */
	public interface Code {
		void run() throws Exception;
	}

	/** Checks that the code throws the given type, and returns what it threw. */
	public static <T extends Throwable> T fails(Class<T> type, Code code) {
		try {
			code.run();
		} catch (Throwable t) {
			if (type.isInstance(t))
				return type.cast(t);
			throw new AssertionError("expected " + type.getSimpleName() + " but got " + t, t);
		}
		throw new AssertionError("expected " + type.getSimpleName() + ", but nothing was thrown");
	}
}
