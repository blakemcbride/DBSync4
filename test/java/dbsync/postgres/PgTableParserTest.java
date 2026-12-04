package dbsync.postgres;

import static dbsync.test.Assert.check;
import static dbsync.test.Assert.equal;

import dbsync.ColumnDef;
import dbsync.DumpException;
import dbsync.Sql;
import dbsync.postgres.PgTableParser.Parsed;

import java.util.List;

class PgTableParserTest {

	private static Parsed parse(String... statements) throws DumpException {
		return PgTableParser.parse(List.of(statements));
	}

	private static String text(Sql s) {
		return s == null ? null : s.text();
	}

	static void testColumnParts() throws DumpException {
		Parsed p = parse("""
				CREATE TABLE public.t (
				    id integer NOT NULL,
				    "Code" text COLLATE pg_catalog."C" DEFAULT 'x'::text NOT NULL,
				    d text DEFAULT\s
				CASE
				    WHEN true THEN NULL::text
				    ELSE 'x'::text
				END,
				    n timestamp(3) with time zone DEFAULT now(),
				    g integer GENERATED ALWAYS AS ((id * 2)) STORED,
				    v integer GENERATED ALWAYS AS ((id * 3)),
				    k integer CONSTRAINT t_k_not_null NOT NULL NO INHERIT,
				    a character varying(20)[]
				);""");
		List<ColumnDef> c = p.table().columns();
		equal(8, c.size());

		equal("id", c.get(0).name());
		equal("integer", text(c.get(0).type()));
		equal("NOT NULL", text(c.get(0).notNull()));
		equal("integer NOT NULL", text(c.get(0).definition()));

		equal("Code", c.get(1).name());
		equal("text", text(c.get(1).type()));
		equal("pg_catalog.\"C\"", text(c.get(1).collation()));
		equal("'x'::text", text(c.get(1).defaultValue()));
		equal("NOT NULL", text(c.get(1).notNull()));

		equal("CASE\n    WHEN true THEN NULL::text\n    ELSE 'x'::text\nEND", text(c.get(2).defaultValue()));
		equal(null, c.get(2).notNull());

		equal("timestamp(3) with time zone", text(c.get(3).type()));
		equal("now()", text(c.get(3).defaultValue()));

		equal("GENERATED ALWAYS AS ((id * 2)) STORED", text(c.get(4).generated()));
		equal("GENERATED ALWAYS AS ((id * 3))", text(c.get(5).generated()));
		equal("CONSTRAINT t_k_not_null NOT NULL NO INHERIT", text(c.get(6).notNull()));
		equal("character varying(20)[]", text(c.get(7).type()));
		for (ColumnDef col : c)
			equal(null, col.other());
	}

	static void testChecksBecomeStatements() throws DumpException {
		Parsed p = parse("CREATE TABLE public.t (\n    a integer,\n    CONSTRAINT \"A chk\" CHECK ((a > 0)) NO INHERIT\n);");
		equal(1, p.table().columns().size());
		equal(1, p.checks().size());
		equal("A chk", p.checks().get(0).name());
		equal("ALTER TABLE public.t\n    ADD CONSTRAINT \"A chk\" CHECK ((a > 0)) NO INHERIT;", p.checks().get(0).statement());
		equal("", p.table().options().normalized());
	}

	static void testOptionsAndExtras() throws DumpException {
		Parsed p = parse("CREATE UNLOGGED TABLE public.u (\n    a integer\n)\nWITH (fillfactor='70');",
				"ALTER TABLE ONLY public.u ALTER COLUMN a SET STATISTICS 500;");
		equal("UNLOGGED | WITH ( fillfactor = '70' )", p.table().options().normalized());
		equal(1, p.table().extras().size());
		equal("ALTER TABLE ONLY public.u ALTER COLUMN a SET STATISTICS 500;", p.table().extras().get(0).text());

		Parsed q = parse("CREATE TABLE public.p (\n    a integer\n)\nPARTITION BY RANGE (a);");
		equal("PARTITION BY RANGE ( a )", q.table().options().normalized());
		check(!q.table().options().normalized().equals(p.table().options().normalized()), "options differ");
	}

	static void testOtherFormsAreNotParsed() throws DumpException {
		equal(null, parse("CREATE TABLE public.c PARTITION OF public.p FOR VALUES IN (1);"));
		equal(null, parse("CREATE TABLE public.c OF public.some_type;"));
		equal(null, parse("CREATE FOREIGN TABLE public.f (\n    a integer\n)\nSERVER s;"));
		equal(null, PgTableParser.parse(List.of()));
	}

	static void testEmptyTable() throws DumpException {
		equal(0, parse("CREATE TABLE public.e (\n);").table().columns().size());
	}
}
