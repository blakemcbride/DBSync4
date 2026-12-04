package dbsync.postgres;

import static dbsync.test.Assert.check;
import static dbsync.test.Assert.equal;
import static dbsync.test.Assert.fails;

import dbsync.DumpException;
import dbsync.postgres.PgLexer.Kind;
import dbsync.postgres.PgLexer.Meta;
import dbsync.postgres.PgLexer.Piece;
import dbsync.postgres.PgLexer.Remark;
import dbsync.postgres.PgLexer.Statement;
import dbsync.postgres.PgLexer.Token;

import java.util.ArrayList;
import java.util.List;

class PgLexerTest {

	private static List<Kind> kinds(String sql) throws DumpException {
		List<Kind> out = new ArrayList<>();
		for (Token t : PgLexer.tokenize(sql))
			out.add(t.kind());
		return out;
	}

	private static List<String> texts(String sql) throws DumpException {
		List<String> out = new ArrayList<>();
		for (Token t : PgLexer.tokenize(sql))
			out.add(t.text());
		return out;
	}

	private static List<Statement> statements(String sql) throws DumpException {
		List<Statement> out = new ArrayList<>();
		for (Piece p : PgLexer.parse(sql))
			if (p instanceof Statement s)
				out.add(s);
		return out;
	}

	static void testQuotedIdentifiers() throws DumpException {
		equal(List.of("\"a\"\"b\"", "x", "U&\"d\\0061t\""), texts("\"a\"\"b\" x U&\"d\\0061t\""));
		equal(List.of(Kind.QUOTED_IDENT, Kind.WORD, Kind.QUOTED_IDENT), kinds("\"a\"\"b\" x U&\"d\\0061t\""));
	}

	static void testStringForms() throws DumpException {
		String sql = "'it''s' E'a\\'b' B'101' X'ff' N'n' U&'u' 'a;b'";
		equal(List.of("'it''s'", "E'a\\'b'", "B'101'", "X'ff'", "N'n'", "U&'u'", "'a;b'"), texts(sql));
		for (Kind k : kinds(sql))
			equal(Kind.STRING, k);
	}

	static void testDollarQuotes() throws DumpException {
		equal(List.of("$$ a; 'b $$", "$fn$ x $$ y $fn$", "$1", "a$b"), texts("$$ a; 'b $$ $fn$ x $$ y $fn$ $1 a$b"));
		equal(List.of(Kind.DOLLAR_STRING, Kind.DOLLAR_STRING, Kind.PUNCT, Kind.WORD),
				kinds("$$ a; 'b $$ $fn$ x $$ y $fn$ $1 a$b"));
	}

	static void testCommentsIncludingNested() throws DumpException {
		equal(List.of(Kind.COMMENT, Kind.COMMENT, Kind.WORD), kinds("-- c ;\n/* a /* nested */ b ; */ x"));
	}

	static void testNumbersAndOperators() throws DumpException {
		equal(List.of("1.5e-3", ".5", "10", "a", "::", "text", "||", "'b'", "<>", "c"),
				texts("1.5e-3 .5 10 a::text || 'b' <> c"));
		equal(List.of("x", "-", "1"), texts("x -1"));
		equal(List.of("a", "-", "b"), texts("a-b"));
	}

	static void testLineNumbers() throws DumpException {
		List<Token> t = PgLexer.tokenize("a\n'b\nc'\nd");
		equal(1, t.get(0).line());
		equal(2, t.get(1).line());
		equal(4, t.get(2).line());
	}

	static void testSemicolonsInsideStringsAndBodiesDoNotSplit() throws DumpException {
		List<Statement> s = statements(
				"CREATE FUNCTION f() RETURNS int AS $$ SELECT 1; SELECT 2; $$ LANGUAGE sql;\nSELECT 'x;y';");
		equal(2, s.size());
		check(s.get(0).text().endsWith("LANGUAGE sql;"), s.get(0).text());
		equal("SELECT 'x;y';", s.get(1).text());
	}

	static void testBeginAtomicBody() throws DumpException {
		List<Statement> s = statements("CREATE OR REPLACE FUNCTION f() RETURNS int LANGUAGE sql\n"
				+ "BEGIN ATOMIC\n SELECT 1;\n SELECT CASE WHEN true THEN 1 END;\nEND;\nSELECT 2;");
		equal(2, s.size());
		check(s.get(0).text().endsWith("END;\nEND;"), s.get(0).text());
		equal("SELECT 2;", s.get(1).text());
	}

	static void testBeginOutsideRoutinesIsJustAWord() throws DumpException {
		equal(2, statements("BEGIN; SELECT 1;").size());
		equal(2, statements("CREATE FUNCTION f(begin int) RETURNS int AS 'x' LANGUAGE sql; SELECT 1;").size());
	}

	static void testParenthesesHoldSemicolons() throws DumpException {
		List<Statement> s = statements(
				"CREATE RULE r AS ON INSERT TO t DO INSTEAD (INSERT INTO a VALUES (1); INSERT INTO b VALUES (2));\nSELECT 1;");
		equal(2, s.size());
	}

	static void testPiecesBetweenStatements() throws DumpException {
		List<Piece> p = PgLexer.parse("\\restrict abc\n-- Name: x\nSELECT 1 -- inside\n;\n\\unrestrict abc\n");
		equal(4, p.size());
		check(p.get(0) instanceof Meta, "first piece is the psql command");
		equal("-- Name: x", ((Remark) p.get(1)).text());
		Statement s = (Statement) p.get(2);
		equal("SELECT 1 -- inside\n;", s.text());
		equal(3, s.tokens().size());
		check(p.get(3) instanceof Meta, "last piece is the psql command");
	}

	static void testErrors() {
		check(fails(DumpException.class, () -> PgLexer.tokenize("x\n'abc")).getMessage().startsWith("line 2:"),
				"unterminated string reports its line");
		fails(DumpException.class, () -> PgLexer.tokenize("$x$ abc"));
		fails(DumpException.class, () -> PgLexer.tokenize("\"abc"));
		fails(DumpException.class, () -> PgLexer.tokenize("/* a /* b */"));
		fails(DumpException.class, () -> PgLexer.parse("SELECT 1"));
		fails(DumpException.class, () -> PgLexer.parse("SELECT 1\n\\restrict x\n;"));
	}
}
