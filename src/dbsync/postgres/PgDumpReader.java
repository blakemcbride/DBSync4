package dbsync.postgres;

import dbsync.Dump;
import dbsync.DumpEntry;
import dbsync.DumpException;
import dbsync.DumpReader;
import dbsync.postgres.PgLexer.Piece;
import dbsync.postgres.PgLexer.Remark;
import dbsync.postgres.PgLexer.Statement;
import dbsync.postgres.PgLexer.Token;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Reads a plain-format pg_dump file.  pg_dump marks each object with a header
 * comment, "-- Name: X; Type: T; Schema: S; Owner: O", and the statements up to
 * the next header create that object.  Each header and its statements become one
 * {@link DumpEntry}.  SET statements and set_config calls are session settings,
 * not part of any object, and psql commands such as \restrict are skipped.
 *
 * <p>Tables are parsed into columns ({@link PgTableParser}), and each CHECK
 * constraint written inside a table definition becomes a CHECK CONSTRAINT entry
 * of its own, right after the table, with the table as its parent.  Entries are
 * numbered in this final order.
 */
public final class PgDumpReader implements DumpReader {

	private static final Pattern HEADER =
			Pattern.compile("^-- Name: (.*); Type: (.*); Schema: (.*); Owner: (.*?)(?:; Tablespace: .*)?$");
	private static final Pattern DATA_HEADER = Pattern.compile("(?m)^-- Data for Name: ");
	private static final Pattern PRODUCER = Pattern.compile("^-- Dumped by (pg_dump version .*)$");

	@Override
	public Dump read(Path file) throws IOException, DumpException {
		String source = file.toString();
		String text = Files.readString(file, CHARSET);
		try {
			return read(source, text);
		} catch (DumpException e) {
			throw new DumpException(source + ": " + e.getMessage());
		}
	}

	/** Reads dump text; source is only used in the result. */
	public static Dump read(String source, String text) throws DumpException {
		// Checked first: table data (COPY ... FROM stdin) is not SQL and would not lex.
		if (DATA_HEADER.matcher(text).find())
			throw new DumpException("the dump contains table data; make it with pg_dump --schema-only");
		String producer = null;
		Set<String> settings = new LinkedHashSet<>();
		List<Builder> builders = new ArrayList<>();
		Builder cur = null;
		for (Piece piece : PgLexer.parse(text)) {
			if (piece instanceof Remark r) {
				Matcher m = HEADER.matcher(r.text());
				if (m.matches()) {
					cur = new Builder(m.group(2), m.group(3), m.group(1), m.group(4));
					builders.add(cur);
				} else if (producer == null) {
					Matcher p = PRODUCER.matcher(r.text());
					if (p.matches())
						producer = p.group(1);
				}
			} else if (piece instanceof Statement s) {
				if (isSetting(s))
					settings.add(s.text());
				else if (cur == null)
					throw new DumpException("line " + s.line()
							+ ": statement before the first \"-- Name:\" header; is this a pg_dump file?");
				else if (isOwnerStatement(s))
					cur.ownerStatements.add(s.text());
				else
					cur.add(s);
			}
		}
		List<DumpEntry> entries = new ArrayList<>();
		for (Builder b : builders) {
			DumpEntry e = canonicalName(b.build(entries.size()));
			PgTableParser.Parsed table = e.kind().equals("TABLE") ? PgTableParser.parse(e.statements()) : null;
			if (table == null) {
				entries.add(e);
				continue;
			}
			e = e.withTable(table.table());
			entries.add(e);
			for (PgTableParser.Check c : table.checks())
				entries.add(new DumpEntry("CHECK CONSTRAINT", e.schema(), e.name() + " " + c.name(), e.owner(),
						List.of(c.statement()), List.of(), PgSql.normalize(c.statement()), entries.size(), null,
						e.key()));
		}
		return new Dump(source, producer, List.copyOf(settings), List.copyOf(entries));
	}

	/** Kinds that pg_dump names "table name" (since PostgreSQL 11; older versions use only the name). */
	private static final Set<String> TABLE_PART_KINDS = Set.of("CONSTRAINT", "FK CONSTRAINT", "CHECK CONSTRAINT",
			"TRIGGER", "POLICY", "RULE", "DEFAULT");

	/**
	 * Gives an entry the name a current pg_dump would: older versions name
	 * constraints, triggers, policies, rules and defaults without their table, so
	 * the same name can occur on many tables.  Default privileges are named for
	 * their kind of object only, so the role they belong to is added:
	 * "DEFAULT PRIVILEGES FOR TABLES of alice".
	 */
	private static DumpEntry canonicalName(DumpEntry e) throws DumpException {
		if (e.kind().equals("DEFAULT ACL") && !e.owner().isEmpty() && !e.owner().equals("-"))
			return e.withName(e.name() + " of " + e.owner());
		if (!TABLE_PART_KINDS.contains(e.kind()))
			return e;
		PgSql.QName table = PgSql.owningTable(e);
		if (table == null || e.name().startsWith(table.name() + " "))
			return e;
		return e.withName(table.name() + " " + e.name());
	}

	/** SET ... or SELECT pg_catalog.set_config(...): a session setting. */
	private static boolean isSetting(Statement s) {
		List<Token> t = s.tokens();
		if (t.get(0).is("SET"))
			return true;
		return t.size() > 4 && t.get(0).is("SELECT") && t.get(1).is("pg_catalog") && t.get(2).isPunct(".")
				&& t.get(3).is("set_config");
	}

	/** ALTER ... OWNER TO role; */
	private static boolean isOwnerStatement(Statement s) {
		List<Token> t = s.tokens();
		int n = t.size();
		return n >= 5 && t.get(0).is("ALTER") && t.get(n - 4).is("OWNER") && t.get(n - 3).is("TO");
	}

	/** The statement with comments and layout removed: its tokens separated by single spaces. */
	static String normalize(Statement s) {
		return PgSql.normalize(s.tokens());
	}

	private static final class Builder {
		final String kind;
		final String schema;
		final String name;
		final String owner;
		final List<String> statements = new ArrayList<>();
		final List<String> ownerStatements = new ArrayList<>();
		final StringBuilder normalized = new StringBuilder();

		Builder(String kind, String schema, String name, String owner) {
			this.kind = kind;
			this.schema = schema;
			this.name = name;
			this.owner = owner;
		}

		void add(Statement s) {
			statements.add(s.text());
			if (normalized.length() > 0)
				normalized.append('\n');
			normalized.append(normalize(s));
		}

		DumpEntry build(int position) {
			return new DumpEntry(kind, schema, name, owner, List.copyOf(statements), List.copyOf(ownerStatements),
					normalized.toString(), position);
		}
	}
}
