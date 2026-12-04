package dbsync.test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.Comparator;

/**
 * A minimal unit-test runner, so the project needs no test library.  Each
 * argument names a test class; every static method in it whose name starts
 * with "test" and that takes no arguments is run.  A test fails if it throws.
 * Exits with 0 if all tests pass, 1 otherwise.
 */
public final class TestRunner {

	private TestRunner() {
	}

	public static void main(String[] args) throws ClassNotFoundException {
		int passed = 0;
		int failed = 0;
		for (String className : args) {
			Class<?> c = Class.forName(className);
			Method[] methods = c.getDeclaredMethods();
			Arrays.sort(methods, Comparator.comparing(Method::getName));
			for (Method m : methods) {
				if (!m.getName().startsWith("test") || !Modifier.isStatic(m.getModifiers())
						|| m.getParameterCount() != 0)
					continue;
				m.setAccessible(true);
				try {
					m.invoke(null);
					passed++;
				} catch (InvocationTargetException e) {
					failed++;
					Throwable t = e.getCause();
					System.out.println("FAIL " + c.getSimpleName() + "." + m.getName() + ": " + t);
					if (!(t instanceof AssertionError))
						t.printStackTrace(System.out);
				} catch (IllegalAccessException e) {
					failed++;
					System.out.println("FAIL " + c.getSimpleName() + "." + m.getName() + ": " + e);
				}
			}
		}
		System.out.println("unit tests: " + passed + " passed, " + failed + " failed");
		System.exit(failed == 0 ? 0 : 1);
	}
}
