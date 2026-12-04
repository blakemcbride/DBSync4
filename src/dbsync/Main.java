package dbsync;

import dbsync.postgres.PgDialect;

import java.io.BufferedOutputStream;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * DBSync4: compares two schema dumps and writes a patch script that turns the
 * old schema into the new one.
 *
 * @author Blake McBride
 */
public final class Main {

	private static final Map<String, Dialect> DIALECTS = new TreeMap<>();

	static {
		register(new PgDialect());
	}

	private static void register(Dialect d) {
		DIALECTS.put(d.name(), d);
	}

	private Main() {
	}

	public static void main(String[] args) {
		PrintStream out = new PrintStream(new BufferedOutputStream(new FileOutputStream(FileDescriptor.out)), false,
				DumpReader.CHARSET);
		int status = run(args, out, System.err);
		out.flush();
		System.exit(status);
	}

	/** Runs the program; returns the exit status (0 success, 1 output error, 2 bad input or usage). */
	static int run(String[] args, PrintStream out, PrintStream err) {
		String db = "postgres";
		boolean transaction = true;
		boolean privileges = false;
		boolean owners = false;
		List<String> files = new ArrayList<>();
		for (int i = 0; i < args.length; i++) {
			String a = args[i];
			if (a.equals("-h") || a.equals("--help")) {
				usage(out);
				return 0;
			} else if (a.equals("--version")) {
				out.println("DBSync4 " + Version.VERSION);
				return 0;
			} else if (a.equals("--db")) {
				if (++i == args.length)
					return usage(err);
				db = args[i];
			} else if (a.startsWith("--db="))
				db = a.substring("--db=".length());
			else if (a.equals("--no-transaction"))
				transaction = false;
			else if (a.equals("--privileges"))
				privileges = true;
			else if (a.equals("--owners"))
				owners = true;
			else if (a.startsWith("-") && a.length() > 1) {
				err.println("dbsync4: unknown option " + a);
				return usage(err);
			} else
				files.add(a);
		}
		if (files.size() != 2)
			return usage(err);
		Dialect dialect = DIALECTS.get(db);
		if (dialect == null) {
			err.println("dbsync4: unknown database \"" + db + "\"; known: " + String.join(", ", DIALECTS.keySet()));
			return 2;
		}
		try {
			DumpReader reader = dialect.reader();
			Dump oldDump = reader.read(Path.of(files.get(0)));
			Dump newDump = reader.read(Path.of(files.get(1)));
			String warning = Dump.producerWarning(oldDump, newDump);
			if (warning != null)
				err.println("dbsync4: warning: " + warning + ".  Differences between the versions show up as"
						+ " changes; " + dialect.sameVersionHint() + ".");
			dialect.writer().write(oldDump, newDump, Differ.diff(oldDump, newDump),
					new Options(transaction, privileges, owners), out);
			out.flush();
			return out.checkError() ? 1 : 0;
		} catch (IOException e) {
			err.println("dbsync4: cannot read " + e.getMessage());
			return 2;
		} catch (DumpException e) {
			err.println("dbsync4: " + e.getMessage());
			return 2;
		}
	}

	private static int usage(PrintStream s) {
		s.println("Usage: java -jar DBSync4.jar [--db " + String.join("|", DIALECTS.keySet())
				+ "] [options] old-schema.sql new-schema.sql > patch.sql");
		s.println();
		s.println("Compares two schema-only dumps (for PostgreSQL: pg_dump --schema-only, both made");
		s.println("by the same pg_dump version) and writes a script that changes the old schema into");
		s.println("the new one.");
		s.println();
		s.println("  --db NAME           the database the dumps come from (default: postgres)");
		s.println("  --privileges        compare and change privileges (GRANT and REVOKE)");
		s.println("  --owners            compare and change owners, and set the owners of new objects");
		s.println("  --no-transaction    do not wrap the patch in BEGIN and COMMIT");
		s.println("  --version           print the version and exit");
		return 2;
	}
}
