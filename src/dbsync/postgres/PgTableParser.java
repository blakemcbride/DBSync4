package dbsync.postgres;

import dbsync.ColumnDef;
import dbsync.DumpException;
import dbsync.Sql;
import dbsync.TableDef;
import dbsync.postgres.PgLexer.Kind;
import dbsync.postgres.PgLexer.Token;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Reads the CREATE TABLE statement that pg_dump writes for a table into a
 * {@link TableDef}.  Only the forms pg_dump writes for ordinary tables are read:
 *
 * <pre>
 * CREATE [UNLOGGED] TABLE name (
 *     column type [COLLATE c] [DEFAULT expr] [[CONSTRAINT n] NOT NULL [NO INHERIT]] [GENERATED ...],
 *     ...
 *     CONSTRAINT name CHECK (...) [NO INHERIT],
 *     ...
 * ) [INHERITS (...)] [PARTITION BY ...] [USING method] [WITH (...)];
 * </pre>
 *
 * Other forms (typed tables, PARTITION OF, foreign tables) give null, and the
 * table is then compared as a whole.  CHECK constraints are returned apart, as
 * the ALTER TABLE statements pg_dump would write for them if they were dumped
 * separately.
 */
final class PgTableParser {

	/** A CHECK constraint written inside a table definition, with its name and an ALTER TABLE statement adding it. */
	record Check(String name, String statement) {
	}

	/** A parsed table and the CHECK constraints written inside it. */
	record Parsed(TableDef table, List<Check> checks) {
	}

	private static final Set<String> TABLE_PREFIX = Set.of("unlogged", "temp", "temporary", "global", "local");
	/** Words that start a constraint in a table definition; all are reserved, so a column name using one is quoted. */
	private static final Set<String> TABLE_CONSTRAINT = Set.of("constraint", "check", "primary", "unique", "foreign");
	/** Words that end a column's type. */
	private static final Set<String> TYPE_END = Set.of("collate", "compression", "storage", "default", "not", "null",
			"generated", "constraint", "check", "primary", "unique", "references");
	/** Words that end a default expression, outside parentheses and CASE. */
	private static final Set<String> DEFAULT_END = Set.of("collate", "not", "null", "generated", "constraint", "check",
			"primary", "unique", "references");

	private final String sql;
	private final List<Token> t;

	private PgTableParser(String sql) throws DumpException {
		this.sql = sql;
		this.t = PgLexer.tokens(sql);
	}

	/** Parses a table entry's statements, or returns null if the first one is not a CREATE TABLE this class reads. */
	static Parsed parse(List<String> statements) throws DumpException {
		if (statements.isEmpty())
			return null;
		Parsed p = new PgTableParser(statements.get(0)).table();
		if (p == null)
			return null;
		List<Sql> extras = new ArrayList<>();
		for (String st : statements.subList(1, statements.size()))
			extras.add(new Sql(st, PgSql.normalize(st)));
		TableDef table = new TableDef(p.table().columns(), p.table().options(), List.copyOf(extras));
		return new Parsed(table, p.checks());
	}

	private Parsed table() {
		int n = t.size();
		if (n > 0 && t.get(n - 1).isPunct(";"))
			n--;
		int k = 0;
		if (k >= n || !t.get(k).is("CREATE"))
			return null;
		k++;
		int prefixFrom = k;
		while (k < n && isWord(t.get(k), TABLE_PREFIX))
			k++;
		int prefixTo = k;
		if (k >= n || !t.get(k).is("TABLE"))
			return null;
		k++;
		if (k + 2 < n && t.get(k).is("IF") && t.get(k + 1).is("NOT") && t.get(k + 2).is("EXISTS"))
			k += 3;
		int nameFrom = k;
		k = nameEnd(k, n);
		if (k == nameFrom || k >= n || !t.get(k).isPunct("("))
			return null;
		int close = closing(k, n);
		if (close < 0)
			return null;
		String tableName = text(nameFrom, k);

		List<ColumnDef> columns = new ArrayList<>();
		List<Check> checks = new ArrayList<>();
		List<int[]> optionParts = new ArrayList<>();
		if (prefixTo > prefixFrom)
			optionParts.add(new int[] {prefixFrom, prefixTo});
		for (int[] el : elements(k + 1, close)) {
			int a = el[0];
			int b = el[1];
			Token first = t.get(a);
			if (isWord(first, TABLE_CONSTRAINT)) {
				if (first.is("CONSTRAINT") && a + 2 < b && t.get(a + 1).isIdent() && t.get(a + 2).is("CHECK"))
					checks.add(new Check(PgSql.identValue(t.get(a + 1)), "ALTER TABLE " + tableName
							+ "\n    ADD CONSTRAINT " + t.get(a + 1).text() + " " + text(a + 2, b) + ";"));
				else
					optionParts.add(el);
			} else {
				ColumnDef c = column(a, b);
				if (c == null)
					return null;
				columns.add(c);
			}
		}
		if (n > close + 1)
			optionParts.add(new int[] {close + 1, n});

		StringBuilder text = new StringBuilder();
		StringBuilder normalized = new StringBuilder();
		for (int[] part : optionParts) {
			if (text.length() > 0) {
				text.append('\n');
				normalized.append(" | ");
			}
			text.append(text(part[0], part[1]));
			normalized.append(normalized(part[0], part[1]));
		}
		Sql options = new Sql(text.toString(), normalized.toString());
		return new Parsed(new TableDef(List.copyOf(columns), options, List.of()), List.copyOf(checks));
	}

	/** Reads one column definition from tokens a (the name) to b. */
	private ColumnDef column(int a, int b) {
		Token first = t.get(a);
		if (!first.isIdent())
			return null;
		String name = PgSql.identValue(first);
		int typeFrom = a + 1;
		int i = typeFrom;
		int depth = 0;
		for (; i < b; i++) {
			Token x = t.get(i);
			if (x.isPunct("("))
				depth++;
			else if (x.isPunct(")"))
				depth--;
			else if (depth == 0 && i > typeFrom && isWord(x, TYPE_END) && !t.get(i - 1).isPunct("."))
				break;
		}
		if (i == typeFrom)
			return null;
		Sql type = sql(typeFrom, i);
		Sql collation = null;
		Sql defaultValue = null;
		Sql notNull = null;
		Sql generated = null;
		List<int[]> other = new ArrayList<>();
		while (i < b) {
			Token x = t.get(i);
			int j;
			if (x.is("COLLATE")) {
				j = nameEnd(i + 1, b);
				collation = sql(i + 1, j);
			} else if (x.is("DEFAULT")) {
				j = defaultEnd(i + 1, b);
				defaultValue = sql(i + 1, j);
			} else if ((j = notNullEnd(i, b)) > i) {
				notNull = sql(i, j);
			} else if (x.is("NULL")) {
				j = i + 1;
			} else if (x.is("GENERATED")) {
				j = generatedEnd(i, b);
				generated = sql(i, j);
			} else {
				j = x.isPunct("(") ? closingOrEnd(i, b) + 1 : i + 1;
				other.add(new int[] {i, j});
			}
			if (j <= i)
				return null;
			i = j;
		}
		Sql otherSql = null;
		if (!other.isEmpty()) {
			StringBuilder text = new StringBuilder();
			StringBuilder normalized = new StringBuilder();
			for (int[] o : other) {
				if (text.length() > 0) {
					text.append(' ');
					normalized.append(' ');
				}
				text.append(text(o[0], o[1]));
				normalized.append(normalized(o[0], o[1]));
			}
			otherSql = new Sql(text.toString(), normalized.toString());
		}
		Sql definition = sql(a + 1, b);
		return new ColumnDef(name, definition, type, collation, defaultValue, notNull, generated, otherSql);
	}

	/** The end of a default expression starting at from: the first word that starts another clause. */
	private int defaultEnd(int from, int b) {
		int depth = 0;
		int cases = 0;
		for (int j = from; j < b; j++) {
			Token x = t.get(j);
			if (x.isPunct("("))
				depth++;
			else if (x.isPunct(")"))
				depth--;
			else if (x.is("CASE"))
				cases++;
			else if (x.is("END") && cases > 0)
				cases--;
			else if (j > from && depth == 0 && cases == 0 && isWord(x, DEFAULT_END)
					&& !t.get(j - 1).isPunct("::") && !t.get(j - 1).isPunct("."))
				return j;
		}
		return b;
	}

	/** If [CONSTRAINT name] NOT NULL [NO INHERIT] starts at i, its end; otherwise -1. */
	private int notNullEnd(int i, int b) {
		int j;
		if (i + 3 < b && t.get(i).is("CONSTRAINT") && t.get(i + 1).isIdent() && t.get(i + 2).is("NOT")
				&& t.get(i + 3).is("NULL"))
			j = i + 4;
		else if (i + 1 < b && t.get(i).is("NOT") && t.get(i + 1).is("NULL"))
			j = i + 2;
		else
			return -1;
		if (j + 1 < b && t.get(j).is("NO") && t.get(j + 1).is("INHERIT"))
			j += 2;
		return j;
	}

	/** The end of GENERATED {ALWAYS | BY DEFAULT} AS {IDENTITY [(...)] | (expr) [STORED | VIRTUAL]}. */
	private int generatedEnd(int i, int b) {
		int j = i + 1;
		if (j < b && t.get(j).is("ALWAYS"))
			j++;
		else if (j + 1 < b && t.get(j).is("BY") && t.get(j + 1).is("DEFAULT"))
			j += 2;
		if (j < b && t.get(j).is("AS"))
			j++;
		if (j < b && t.get(j).is("IDENTITY"))
			j++;
		if (j < b && t.get(j).isPunct("("))
			j = closingOrEnd(j, b) + 1;
		if (j < b && (t.get(j).is("STORED") || t.get(j).is("VIRTUAL")))
			j++;
		return Math.min(j, b);
	}

	/** The end of a possibly qualified name starting at k. */
	private int nameEnd(int k, int b) {
		if (k >= b || !t.get(k).isIdent())
			return k;
		k++;
		while (k + 1 < b && t.get(k).isPunct(".") && t.get(k + 1).isIdent())
			k += 2;
		return k;
	}

	/** The index of the ")" that closes the "(" at open, or -1. */
	private int closing(int open, int b) {
		int depth = 0;
		for (int k = open; k < b; k++) {
			if (t.get(k).isPunct("("))
				depth++;
			else if (t.get(k).isPunct(")") && --depth == 0)
				return k;
		}
		return -1;
	}

	private int closingOrEnd(int open, int b) {
		int c = closing(open, b);
		return c < 0 ? b - 1 : c;
	}

	/** The comma-separated elements between from and to, as {start, end} index pairs. */
	private List<int[]> elements(int from, int to) {
		List<int[]> out = new ArrayList<>();
		int depth = 0;
		int start = from;
		for (int k = from; k < to; k++) {
			Token x = t.get(k);
			if (x.isPunct("("))
				depth++;
			else if (x.isPunct(")"))
				depth--;
			else if (depth == 0 && x.isPunct(",")) {
				if (k > start)
					out.add(new int[] {start, k});
				start = k + 1;
			}
		}
		if (to > start)
			out.add(new int[] {start, to});
		return out;
	}

	private Sql sql(int from, int to) {
		return new Sql(text(from, to), normalized(from, to));
	}

	private String text(int from, int to) {
		return sql.substring(t.get(from).start(), t.get(to - 1).end());
	}

	private String normalized(int from, int to) {
		return PgSql.normalize(t.subList(from, to));
	}

	private static boolean isWord(Token x, Set<String> words) {
		return x.kind() == Kind.WORD && words.contains(x.text().toLowerCase(Locale.ROOT));
	}
}
