package dbsync.postgres;

import dbsync.DumpEntry;
import dbsync.DumpException;
import dbsync.postgres.PgLexer.Kind;
import dbsync.postgres.PgLexer.Token;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/** Helpers for reading names out of pg_dump statements and writing them back as SQL. */
final class PgSql {

	private PgSql() {
	}

	/** A schema-qualified name, both parts as raw (unquoted) values. */
	record QName(String schema, String name) {

		/** The name as SQL, quoted where needed: schema.name, or just name if there is no schema. */
		String sql() {
			return qualify(schema, name);
		}
	}

	/**
	 * Keywords that must be quoted when used as identifiers: PostgreSQL's
	 * reserved, column-name and type/function-name keywords.  pg_dump quotes
	 * these too.
	 */
	private static final Set<String> KEYWORDS = Set.of(
			"all", "analyse", "analyze", "and", "any", "array", "as", "asc", "asymmetric", "both", "case",
			"cast", "check", "collate", "column", "constraint", "create", "current_catalog", "current_date",
			"current_role", "current_time", "current_timestamp", "current_user", "default", "deferrable", "desc",
			"distinct", "do", "else", "end", "except", "false", "fetch", "for", "foreign", "from", "grant",
			"group", "having", "in", "initially", "intersect", "into", "lateral", "leading", "limit",
			"localtime", "localtimestamp", "not", "null", "offset", "on", "only", "or", "order", "placing",
			"primary", "references", "returning", "select", "session_user", "some", "symmetric", "system_user",
			"table", "then", "to", "trailing", "true", "union", "unique", "user", "using", "variadic", "when",
			"where", "window", "with",
			"authorization", "binary", "collation", "concurrently", "cross", "current_schema", "freeze", "full",
			"ilike", "inner", "is", "isnull", "join", "left", "like", "natural", "notnull", "outer", "overlaps",
			"right", "similar", "tablesample", "verbose",
			"between", "bigint", "bit", "boolean", "char", "character", "coalesce", "dec", "decimal", "exists",
			"extract", "float", "greatest", "grouping", "inout", "int", "integer", "interval", "json",
			"json_array", "json_arrayagg", "json_exists", "json_object", "json_objectagg", "json_query",
			"json_scalar", "json_serialize", "json_table", "json_value", "least", "merge_action", "national",
			"nchar", "none", "normalize", "nullif", "numeric", "out", "overlay", "position", "precision", "real",
			"row", "setof", "smallint", "substring", "time", "timestamp", "treat", "trim", "values", "varchar",
			"xmlattributes", "xmlconcat", "xmlelement", "xmlexists", "xmlforest", "xmlnamespaces", "xmlparse",
			"xmlpi", "xmlroot", "xmlserialize", "xmltable");

	/** Quotes an identifier if it needs quoting, as pg_dump does. */
	static String quoteIdent(String raw) {
		if (raw.matches("[a-z_][a-z0-9_$]*") && !KEYWORDS.contains(raw))
			return raw;
		return '"' + raw.replace("\"", "\"\"") + '"';
	}

	/** schema.name with both parts quoted where needed; just the name if the schema is "-" or empty. */
	static String qualify(String schema, String name) {
		if (schema == null || schema.isEmpty() || schema.equals("-"))
			return quoteIdent(name);
		return quoteIdent(schema) + "." + quoteIdent(name);
	}

	/** Tokens with comments and layout removed: their texts separated by single spaces. */
	static String normalize(List<Token> tokens) {
		StringBuilder sb = new StringBuilder();
		for (Token t : tokens) {
			if (sb.length() > 0)
				sb.append(' ');
			sb.append(t.text());
		}
		return sb.toString();
	}

	/** SQL text with comments and layout removed. */
	static String normalize(String sql) throws DumpException {
		return normalize(PgLexer.tokens(sql));
	}

	/** The raw value of an identifier token: quotes removed, or folded to lower case if unquoted. */
	static String identValue(Token t) {
		if (t.kind() == Kind.QUOTED_IDENT) {
			String text = t.text();
			int open = text.indexOf('"');
			return text.substring(open + 1, text.length() - 1).replace("\"\"", "\"");
		}
		return t.text().toLowerCase(Locale.ROOT);
	}

	/** A cursor over the tokens of one statement, for reading the few things the writer needs. */
	static final class Cursor {

		private final List<Token> tokens;
		private int pos;

		Cursor(String statement) throws DumpException {
			tokens = PgLexer.tokens(statement);
		}

		/** Steps past the given words if they come next, ignoring case; otherwise stays put. */
		boolean words(String... words) {
			if (pos + words.length > tokens.size())
				return false;
			for (int k = 0; k < words.length; k++)
				if (!tokens.get(pos + k).is(words[k]))
					return false;
			pos += words.length;
			return true;
		}

		/** Steps past one identifier and returns its raw value, or returns null. */
		String ident() {
			if (pos < tokens.size() && tokens.get(pos).isIdent())
				return identValue(tokens.get(pos++));
			return null;
		}

		/** Steps past a dotted name (a, a.b or a.b.c) and returns its parts, or returns null. */
		List<String> dotted() {
			String first = ident();
			if (first == null)
				return null;
			List<String> parts = new ArrayList<>();
			parts.add(first);
			while (pos + 1 < tokens.size() && tokens.get(pos).isPunct(".") && tokens.get(pos + 1).isIdent()) {
				pos++;
				parts.add(ident());
			}
			return parts;
		}

		/** Steps past a possibly qualified name; an unqualified one gets defaultSchema. */
		QName qname(String defaultSchema) {
			List<String> parts = dotted();
			return parts == null ? null : toQName(parts, defaultSchema);
		}

		/**
		 * Moves to just past the next occurrence of the word outside parentheses.
		 * Returns false, without moving, if there is none.
		 */
		boolean skipPast(String word) {
			int depth = 0;
			for (int k = pos; k < tokens.size(); k++) {
				Token t = tokens.get(k);
				if (t.isPunct("("))
					depth++;
				else if (t.isPunct(")"))
					depth--;
				else if (depth == 0 && t.is(word)) {
					pos = k + 1;
					return true;
				}
			}
			return false;
		}

		/** The offset in the statement of the last occurrence of the word outside parentheses, or -1. */
		int lastWordStart(String word) {
			int depth = 0;
			int found = -1;
			for (Token t : tokens) {
				if (t.isPunct("("))
					depth++;
				else if (t.isPunct(")"))
					depth--;
				else if (depth == 0 && t.is(word))
					found = t.start();
			}
			return found;
		}

		List<Token> tokens() {
			return tokens;
		}
	}

	/** Turns the parts of a dotted name into a QName: the last part is the name, the one before it the schema. */
	static QName toQName(List<String> parts, String defaultSchema) {
		int n = parts.size();
		return new QName(n >= 2 ? parts.get(n - 2) : defaultSchema, parts.get(n - 1));
	}

	/** The first statement of an entry, or null if it has none. */
	static String firstStatement(DumpEntry e) {
		return e.statements().isEmpty() ? null : e.statements().get(0);
	}

	/** True if the entry is the identity of a column: pg_dump writes it as an ALTER TABLE in a SEQUENCE entry. */
	static boolean isIdentity(DumpEntry e) throws DumpException {
		String st = firstStatement(e);
		return e.kind().equals("SEQUENCE") && st != null && new Cursor(st).words("ALTER", "TABLE");
	}

	/** Reads ALTER TABLE [IF EXISTS] [ONLY] name, returning the table, or null. */
	private static QName alterTableTarget(Cursor c, String schema) {
		if (!c.words("ALTER", "TABLE"))
			return null;
		c.words("IF", "EXISTS");
		c.words("ONLY");
		return c.qname(schema);
	}

	/**
	 * The table (or view) an object belongs to, read from its statement, or null
	 * if it does not belong to one.  When that table is dropped, the object goes
	 * with it.
	 */
	static QName owningTable(DumpEntry e) throws DumpException {
		String st = firstStatement(e);
		if (st == null)
			return null;
		Cursor c = new Cursor(st);
		String schema = e.schema();
		switch (e.kind()) {
			case "CONSTRAINT", "FK CONSTRAINT", "CHECK CONSTRAINT", "DEFAULT", "ROW SECURITY", "TABLE ATTACH":
				return alterTableTarget(c, schema);
			case "SEQUENCE":
				return alterTableTarget(c, schema);
			case "INDEX":
				if (!c.words("CREATE"))
					return null;
				c.words("UNIQUE");
				if (!c.words("INDEX"))
					return null;
				c.words("CONCURRENTLY");
				c.words("IF", "NOT", "EXISTS");
				if (c.ident() == null || !c.words("ON"))
					return null;
				c.words("ONLY");
				return c.qname(schema);
			case "TRIGGER", "POLICY":
				return c.skipPast("ON") ? c.qname(schema) : null;
			case "RULE":
				return c.skipPast("TO") ? c.qname(schema) : null;
			case "SEQUENCE OWNED BY": {
				if (!c.skipPast("BY"))
					return null;
				List<String> parts = c.dotted();
				if (parts == null || parts.size() < 2)
					return null;
				return toQName(parts.subList(0, parts.size() - 1), schema);
			}
			default:
				return null;
		}
	}

	/** For a SEQUENCE OWNED BY entry, the sequence; otherwise null. */
	static QName ownedSequence(DumpEntry e) throws DumpException {
		String st = firstStatement(e);
		if (!e.kind().equals("SEQUENCE OWNED BY") || st == null)
			return null;
		Cursor c = new Cursor(st);
		return c.words("ALTER", "SEQUENCE") ? c.qname(e.schema()) : null;
	}

	/** For a foreign key, the table it references; otherwise null. */
	static QName referencedTable(DumpEntry e) throws DumpException {
		String st = firstStatement(e);
		if (!e.kind().equals("FK CONSTRAINT") || st == null)
			return null;
		Cursor c = new Cursor(st);
		return c.skipPast("REFERENCES") ? c.qname(e.schema()) : null;
	}

	/** True for an INDEX entry that creates a unique index. */
	static boolean isUniqueIndex(DumpEntry e) throws DumpException {
		String st = firstStatement(e);
		return e.kind().equals("INDEX") && st != null && new Cursor(st).words("CREATE", "UNIQUE");
	}

	/** For ALTER TABLE ... ADD CONSTRAINT name, the constraint name; otherwise null. */
	static String constraintName(DumpEntry e) throws DumpException {
		String st = firstStatement(e);
		if (st == null)
			return null;
		Cursor c = new Cursor(st);
		if (alterTableTarget(c, e.schema()) == null || !c.words("ADD", "CONSTRAINT"))
			return null;
		return c.ident();
	}

	/** For ALTER TABLE ... ALTER COLUMN name ..., the column name; otherwise null. */
	static String alteredColumn(DumpEntry e) throws DumpException {
		String st = firstStatement(e);
		return st == null ? null : alteredColumn(st, e.schema());
	}

	/** For the statement ALTER TABLE ... ALTER COLUMN name ..., the column name; otherwise null. */
	static String alteredColumn(String statement, String schema) throws DumpException {
		Cursor c = new Cursor(statement);
		if (alterTableTarget(c, schema) == null || !c.words("ALTER"))
			return null;
		c.words("COLUMN");
		return c.ident();
	}

	/** For a SEQUENCE OWNED BY entry, the column that owns the sequence; otherwise null. */
	static String ownedByColumn(DumpEntry e) throws DumpException {
		String st = firstStatement(e);
		if (!e.kind().equals("SEQUENCE OWNED BY") || st == null)
			return null;
		Cursor c = new Cursor(st);
		if (!c.skipPast("BY"))
			return null;
		List<String> parts = c.dotted();
		return parts == null || parts.size() < 2 ? null : parts.get(parts.size() - 1);
	}

	/**
	 * The text of a statement from the first occurrence of the word outside
	 * parentheses (or from just after it) to the end, without the final ";".
	 * Returns null if the word does not occur or nothing follows it.
	 */
	static String clause(String statement, String word, boolean after) throws DumpException {
		List<Token> t = PgLexer.tokens(statement);
		int end = t.size();
		if (end > 0 && t.get(end - 1).isPunct(";"))
			end--;
		int depth = 0;
		for (int k = 0; k < end; k++) {
			Token x = t.get(k);
			if (x.isPunct("("))
				depth++;
			else if (x.isPunct(")"))
				depth--;
			else if (depth == 0 && x.is(word)) {
				int from = after ? k + 1 : k;
				return from < end ? statement.substring(t.get(from).start(), t.get(end - 1).end()) : null;
			}
		}
		return null;
	}

	/** For CREATE ... TRIGGER/POLICY/RULE name, the name; otherwise null. */
	static String createdName(DumpEntry e, String objectWord) throws DumpException {
		String st = firstStatement(e);
		if (st == null)
			return null;
		Cursor c = new Cursor(st);
		return c.skipPast(objectWord) ? c.ident() : null;
	}

	/**
	 * For a function or procedure, the text of its RETURNS clause (empty if none).
	 * Used to tell whether CREATE OR REPLACE can change it in place.
	 */
	static String returnsClause(DumpEntry e) throws DumpException {
		String st = firstStatement(e);
		if (st == null)
			return "";
		List<Token> t = new Cursor(st).tokens();
		int k = 0;
		while (k < t.size() && !t.get(k).isPunct("("))
			k++;
		int depth = 0;
		for (; k < t.size(); k++) {
			if (t.get(k).isPunct("("))
				depth++;
			else if (t.get(k).isPunct(")") && --depth == 0)
				break;
		}
		k++;
		if (k >= t.size() || !t.get(k).is("RETURNS"))
			return "";
		Set<String> stop = Set.of("language", "as", "immutable", "stable", "volatile", "strict", "called",
				"security", "parallel", "cost", "rows", "support", "set", "window", "leakproof", "not",
				"transform", "begin", "return", "external");
		StringBuilder sb = new StringBuilder();
		depth = 0;
		for (k++; k < t.size(); k++) {
			Token tok = t.get(k);
			if (tok.isPunct("("))
				depth++;
			else if (tok.isPunct(")"))
				depth--;
			else if (depth == 0 && (tok.isPunct(";")
					|| (tok.kind() == Kind.WORD && stop.contains(tok.text().toLowerCase(Locale.ROOT)))))
				break;
			sb.append(tok.text()).append(' ');
		}
		return sb.toString().trim();
	}
}
