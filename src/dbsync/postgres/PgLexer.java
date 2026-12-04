package dbsync.postgres;

import dbsync.DumpException;

import java.util.ArrayList;
import java.util.List;

/**
 * Splits PostgreSQL SQL text into tokens and statements, the way psql does when
 * it runs a pg_dump file.  It handles quoted identifiers, every string literal
 * form ('', E'', B'', X'', N'', U&''), dollar quoting, nested comments, psql
 * backslash commands, and SQL-standard function bodies (BEGIN ATOMIC ... END),
 * so a statement is never split in the wrong place.  Tokens keep their exact
 * source text.
 */
public final class PgLexer {

	public enum Kind {
		WORD, QUOTED_IDENT, STRING, DOLLAR_STRING, NUMBER, OPERATOR, PUNCT, COMMENT, META
	}

	/** A token, with its exact text and its offsets and line in the source. */
	public record Token(Kind kind, String text, int start, int end, int line) {

		/** True if this is the unquoted word w, ignoring case. */
		public boolean is(String w) {
			return kind == Kind.WORD && text.equalsIgnoreCase(w);
		}

		public boolean isPunct(String p) {
			return kind == Kind.PUNCT && text.equals(p);
		}

		public boolean isIdent() {
			return kind == Kind.WORD || kind == Kind.QUOTED_IDENT;
		}
	}

	/** What {@link #parse} finds at the top level of the text. */
	public sealed interface Piece permits Statement, Remark, Meta {
	}

	/** A statement: its exact text, ending with ';', and its tokens without comments. */
	public record Statement(String text, List<Token> tokens, int line) implements Piece {
	}

	/** A "--" or block comment between statements. */
	public record Remark(String text, int line) implements Piece {
	}

	/** A psql backslash command, such as \restrict or \connect. */
	public record Meta(String text, int line) implements Piece {
	}

	private static final String OPERATOR_CHARS = "+-*/<>=~!@#%^&|`?";

	private PgLexer() {
	}

	/** Splits text into tokens, including comments and psql commands. */
	public static List<Token> tokenize(String s) throws DumpException {
		List<Token> out = new ArrayList<>();
		int n = s.length();
		int i = 0;
		int line = 1;
		while (i < n) {
			char c = s.charAt(i);
			if (c == '\n') {
				line++;
				i++;
				continue;
			}
			if (Character.isWhitespace(c)) {
				i++;
				continue;
			}
			int start = i;
			Kind kind;
			if (s.startsWith("--", i)) {
				i = endOfLine(s, i);
				kind = Kind.COMMENT;
			} else if (s.startsWith("/*", i)) {
				i = endOfBlockComment(s, i, line);
				kind = Kind.COMMENT;
			} else if (c == '\\') {
				i = endOfLine(s, i);
				kind = Kind.META;
			} else if (c == '\'') {
				i = endOfQuoted(s, i, '\'', false, line);
				kind = Kind.STRING;
			} else if (c == '"') {
				i = endOfQuoted(s, i, '"', false, line);
				kind = Kind.QUOTED_IDENT;
			} else if (c == '$' && dollarTag(s, i) != null) {
				String tag = dollarTag(s, i);
				int close = s.indexOf(tag, i + tag.length());
				if (close < 0)
					throw error(line, "unterminated dollar-quoted string " + tag);
				i = close + tag.length();
				kind = Kind.DOLLAR_STRING;
			} else if (isIdentStart(c)) {
				char next = i + 1 < n ? s.charAt(i + 1) : 0;
				char next2 = i + 2 < n ? s.charAt(i + 2) : 0;
				if ((c == 'E' || c == 'e') && next == '\'') {
					i = endOfQuoted(s, i + 1, '\'', true, line);
					kind = Kind.STRING;
				} else if ("BbXxNn".indexOf(c) >= 0 && next == '\'') {
					i = endOfQuoted(s, i + 1, '\'', false, line);
					kind = Kind.STRING;
				} else if ((c == 'U' || c == 'u') && next == '&' && (next2 == '\'' || next2 == '"')) {
					i = endOfQuoted(s, i + 2, next2, false, line);
					kind = next2 == '\'' ? Kind.STRING : Kind.QUOTED_IDENT;
				} else {
					while (i < n && isIdentPart(s.charAt(i)))
						i++;
					kind = Kind.WORD;
				}
			} else if (Character.isDigit(c) || (c == '.' && i + 1 < n && Character.isDigit(s.charAt(i + 1)))) {
				i = endOfNumber(s, i);
				kind = Kind.NUMBER;
			} else if (c == '$') {
				// a positional parameter such as $1
				i++;
				while (i < n && Character.isDigit(s.charAt(i)))
					i++;
				kind = Kind.PUNCT;
			} else if ("()[],;.:".indexOf(c) >= 0) {
				i++;
				if (c == ':' && i < n && s.charAt(i) == ':')
					i++;
				kind = Kind.PUNCT;
			} else if (OPERATOR_CHARS.indexOf(c) >= 0) {
				i++;
				while (i < n && OPERATOR_CHARS.indexOf(s.charAt(i)) >= 0
						&& !s.startsWith("--", i) && !s.startsWith("/*", i))
					i++;
				kind = Kind.OPERATOR;
			} else {
				i++;
				kind = Kind.OPERATOR;
			}
			out.add(new Token(kind, s.substring(start, i), start, i, line));
			for (int k = start; k < i; k++)
				if (s.charAt(k) == '\n')
					line++;
		}
		return out;
	}

	/** Tokens of a piece of SQL, without comments and psql commands. */
	public static List<Token> tokens(String s) throws DumpException {
		List<Token> out = new ArrayList<>();
		for (Token t : tokenize(s))
			if (t.kind() != Kind.COMMENT && t.kind() != Kind.META)
				out.add(t);
		return out;
	}

	/**
	 * Splits text into statements, comments between statements, and psql
	 * commands.  A ';' ends a statement only outside parentheses and, in
	 * CREATE FUNCTION and CREATE PROCEDURE, outside BEGIN ... END; this is the
	 * rule psql itself uses.  Comments inside a statement are dropped.
	 */
	public static List<Piece> parse(String s) throws DumpException {
		List<Piece> out = new ArrayList<>();
		List<Token> cur = new ArrayList<>();
		int parenDepth = 0;
		int beginDepth = 0;
		boolean routine = false;
		for (Token t : tokenize(s)) {
			if (t.kind() == Kind.COMMENT) {
				if (cur.isEmpty())
					out.add(new Remark(t.text(), t.line()));
				continue;
			}
			if (t.kind() == Kind.META) {
				if (!cur.isEmpty())
					throw error(t.line(), "psql command inside a statement: " + t.text());
				out.add(new Meta(t.text(), t.line()));
				continue;
			}
			cur.add(t);
			if (!routine && cur.size() <= 4)
				routine = startsRoutine(cur);
			if (t.isPunct("("))
				parenDepth++;
			else if (t.isPunct(")")) {
				if (parenDepth > 0)
					parenDepth--;
			} else if (t.kind() == Kind.WORD && routine && parenDepth == 0) {
				if (t.is("begin"))
					beginDepth++;
				else if (t.is("case") && beginDepth >= 1)
					beginDepth++;
				else if (t.is("end") && beginDepth > 0)
					beginDepth--;
			} else if (t.isPunct(";") && parenDepth == 0 && beginDepth == 0) {
				out.add(new Statement(s.substring(cur.get(0).start(), t.end()), List.copyOf(cur), cur.get(0).line()));
				cur.clear();
				routine = false;
			}
		}
		if (!cur.isEmpty())
			throw error(cur.get(0).line(), "statement does not end with ';'");
		return out;
	}

	/** True if the tokens begin CREATE [OR REPLACE] FUNCTION or PROCEDURE. */
	private static boolean startsRoutine(List<Token> t) {
		if (t.size() < 2 || !t.get(0).is("create"))
			return false;
		if (t.get(1).is("function") || t.get(1).is("procedure"))
			return true;
		return t.size() >= 4 && t.get(1).is("or") && t.get(2).is("replace")
				&& (t.get(3).is("function") || t.get(3).is("procedure"));
	}

	private static int endOfLine(String s, int i) {
		int nl = s.indexOf('\n', i);
		return nl < 0 ? s.length() : nl;
	}

	private static int endOfBlockComment(String s, int i, int line) throws DumpException {
		int depth = 0;
		int n = s.length();
		while (i < n) {
			if (s.startsWith("/*", i)) {
				depth++;
				i += 2;
			} else if (s.startsWith("*/", i)) {
				depth--;
				i += 2;
				if (depth == 0)
					return i;
			} else
				i++;
		}
		throw error(line, "unterminated /* comment");
	}

	/**
	 * Returns the offset just past a string or quoted identifier that starts at
	 * i with the given quote.  A doubled quote stands for one quote; with
	 * backslashEscapes, a backslash escapes the next character.
	 */
	private static int endOfQuoted(String s, int i, char quote, boolean backslashEscapes, int line)
			throws DumpException {
		int n = s.length();
		int j = i + 1;
		while (j < n) {
			char c = s.charAt(j);
			if (backslashEscapes && c == '\\')
				j += 2;
			else if (c == quote) {
				if (j + 1 < n && s.charAt(j + 1) == quote)
					j += 2;
				else
					return j + 1;
			} else
				j++;
		}
		throw error(line, quote == '"' ? "unterminated quoted identifier" : "unterminated string");
	}

	/** If a dollar quote such as $$ or $body$ starts at i, returns it; otherwise null. */
	static String dollarTag(String s, int i) {
		int n = s.length();
		int j = i + 1;
		if (j < n && s.charAt(j) == '$')
			return "$$";
		if (j >= n || !isIdentStart(s.charAt(j)))
			return null;
		while (j < n && isIdentPart(s.charAt(j)) && s.charAt(j) != '$')
			j++;
		return j < n && s.charAt(j) == '$' ? s.substring(i, j + 1) : null;
	}

	private static int endOfNumber(String s, int i) {
		int n = s.length();
		i++;
		while (i < n) {
			char c = s.charAt(i);
			if (Character.isLetterOrDigit(c) || c == '_' || (c == '.' && !s.startsWith("..", i)))
				i++;
			else if ((c == '+' || c == '-') && (s.charAt(i - 1) == 'e' || s.charAt(i - 1) == 'E'))
				i++;
			else
				break;
		}
		return i;
	}

	private static boolean isIdentStart(char c) {
		return Character.isLetter(c) || c == '_' || c >= 0x80;
	}

	private static boolean isIdentPart(char c) {
		return isIdentStart(c) || Character.isDigit(c) || c == '$';
	}

	private static DumpException error(int line, String message) {
		return new DumpException("line " + line + ": " + message);
	}
}
