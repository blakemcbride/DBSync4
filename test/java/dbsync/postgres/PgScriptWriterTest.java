package dbsync.postgres;

import static dbsync.test.Assert.check;
import static dbsync.test.Assert.equal;

import dbsync.Differ;
import dbsync.Dump;
import dbsync.DumpEntry;
import dbsync.DumpException;
import dbsync.Options;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;

/** Writer rules that the fixture cases cannot show, because the patch must still be finished by hand. */
class PgScriptWriterTest {

	private static String entry(String kind, String name, String sql) {
		return "--\n-- Name: " + name + "; Type: " + kind + "; Schema: public; Owner: x\n--\n\n" + sql + "\n\n";
	}

	private static String patch(String oldText, String newText) throws DumpException {
		return patch(oldText, newText, Options.DEFAULTS);
	}

	private static String patch(String oldText, String newText, Options options) throws DumpException {
		Dump o = PgDumpReader.read("old", oldText);
		Dump n = PgDumpReader.read("new", newText);
		ByteArrayOutputStream bytes = new ByteArrayOutputStream();
		new PgScriptWriter().write(o, n, Differ.diff(o, n), options,
				new PrintStream(bytes, true, StandardCharsets.ISO_8859_1));
		return bytes.toString(StandardCharsets.ISO_8859_1);
	}

	private static String enumType(String labels) {
		return entry("TYPE", "e", "CREATE TYPE public.e AS ENUM (\n    " + labels + "\n);");
	}

	static void testTableOptionsAreManual() throws DumpException {
		String p = patch(entry("TABLE", "t", "CREATE TABLE public.t (\n    a integer\n);"),
				entry("TABLE", "t", "CREATE UNLOGGED TABLE public.t (\n    a integer\n);"));
		check(p.contains("-- MANUAL: the options of TABLE public.t changed"), p);
	}

	static void testRemovedExtraStatementIsManual() throws DumpException {
		String table = "CREATE TABLE public.t (\n    a text\n);";
		String p = patch(entry("TABLE", "t", table + "\nALTER TABLE ONLY public.t ALTER COLUMN a SET STORAGE EXTERNAL;"),
				entry("TABLE", "t", table));
		check(p.contains("-- MANUAL: the old dump has this statement"), p);
		check(p.contains("--     ALTER TABLE ONLY public.t ALTER COLUMN a SET STORAGE EXTERNAL;"), p);
	}

	static void testChangedExtraStatementIsCopied() throws DumpException {
		String table = "CREATE TABLE public.t (\n    a text\n);";
		String p = patch(entry("TABLE", "t", table + "\nALTER TABLE ONLY public.t ALTER COLUMN a SET STATISTICS 5;"),
				entry("TABLE", "t", table + "\nALTER TABLE ONLY public.t ALTER COLUMN a SET STATISTICS 9;"));
		check(p.contains("\nALTER TABLE ONLY public.t ALTER COLUMN a SET STATISTICS 9;"), p);
		check(!p.contains("MANUAL"), p);
	}

	static void testNamedNotNull() throws DumpException {
		String p = patch(entry("TABLE", "t", "CREATE TABLE public.t (\n    a integer\n);"),
				entry("TABLE", "t", "CREATE TABLE public.t (\n    a integer CONSTRAINT a_nn NOT NULL NO INHERIT\n);"));
		check(p.contains("ALTER TABLE public.t ADD CONSTRAINT a_nn NOT NULL a NO INHERIT;"), p);
	}

	static void testOldDumpNamesGetTheirTable() throws DumpException {
		// pg_dump before PostgreSQL 11 names a default by its column alone.
		String d = entry("DEFAULT", "id", "ALTER TABLE ONLY a ALTER COLUMN id SET DEFAULT 1;")
				+ entry("DEFAULT", "id", "ALTER TABLE ONLY b ALTER COLUMN id SET DEFAULT 2;");
		Dump dump = PgDumpReader.read("x", d);
		equal("a id", dump.entries().get(0).name());
		equal("b id", dump.entries().get(1).name());
	}

	static void testChecksAreEntriesOfTheirOwn() throws DumpException {
		Dump d = PgDumpReader.read("x", entry("TABLE", "t",
				"CREATE TABLE public.t (\n    a integer,\n    CONSTRAINT t_chk CHECK ((a > 0))\n);"));
		equal(2, d.entries().size());
		DumpEntry c = d.entries().get(1);
		equal("CHECK CONSTRAINT", c.kind());
		equal("t t_chk", c.name());
		equal(d.entries().get(0).key(), c.parent());
		equal(1, c.position());
		// A new table creates its CHECK constraints itself.
		String p = patch("", entry("TABLE", "t", "CREATE TABLE public.t (\n    a integer,\n    CONSTRAINT t_chk CHECK ((a > 0))\n);"));
		check(!p.contains("ADD CONSTRAINT"), p);
	}

	static void testIdentityOptions() throws DumpException {
		String id = "ALTER TABLE public.t ALTER COLUMN id ADD GENERATED %s AS IDENTITY (\n"
				+ "    SEQUENCE NAME public.t_id_seq\n    START WITH 1\n    INCREMENT BY %d\n    NO MINVALUE\n    CACHE 1\n);";
		String table = entry("TABLE", "t", "CREATE TABLE public.t (\n    id integer NOT NULL\n);");
		String p = patch(table + entry("SEQUENCE", "t_id_seq", String.format(id, "BY DEFAULT", 1)),
				table + entry("SEQUENCE", "t_id_seq", String.format(id, "ALWAYS", 5)));
		check(p.contains("ALTER TABLE public.t ALTER COLUMN id SET GENERATED ALWAYS\n    SET START WITH 1\n"
				+ "    SET INCREMENT BY 5\n    SET NO MINVALUE\n    SET CACHE 1;"), p);
	}

	static void testEnumValuesAreAddedBeforeTheTransaction() throws DumpException {
		String p = patch(enumType("'b',\n    'd'"), enumType("'a',\n    'b',\n    'c',\n    'd',\n    'e'"));
		check(p.contains("ALTER TYPE public.e ADD VALUE IF NOT EXISTS 'a' BEFORE 'b';\n"
				+ "ALTER TYPE public.e ADD VALUE IF NOT EXISTS 'c' AFTER 'b';\n"
				+ "ALTER TYPE public.e ADD VALUE IF NOT EXISTS 'e' AFTER 'd';"), p);
		check(!p.contains("BEGIN;"), "nothing else to put in a transaction");
		String q = patch(enumType("'b'") + entry("VIEW", "v", "CREATE VIEW public.v AS SELECT 1;"),
				enumType("'b',\n    'c'") + entry("VIEW", "v", "CREATE VIEW public.v AS SELECT 'c'::public.e;"));
		check(q.indexOf("ADD VALUE") < q.indexOf("BEGIN;") && q.indexOf("BEGIN;") < q.indexOf("CREATE VIEW"), q);
	}

	static void testRemovedOrReorderedEnumValuesAreManual() throws DumpException {
		check(patch(enumType("'a',\n    'b'"), enumType("'b',\n    'a'")).contains("-- MANUAL: TYPE public.e changed:"
				+ " enum values were removed or reordered"), "reordered");
		check(patch(enumType("'a',\n    'b'"), enumType("'a'")).contains("-- MANUAL:"), "removed");
	}

	static void testTransaction() throws DumpException {
		String a = entry("VIEW", "v", "CREATE VIEW public.v AS SELECT 1;");
		String b = entry("VIEW", "v", "CREATE VIEW public.v AS SELECT 2;");
		String p = patch(a, b);
		check(p.contains("\nBEGIN;\n") && p.trim().endsWith("COMMIT;"), p);
		String q = patch(a, b, new Options(false));
		check(!q.contains("BEGIN;") && !q.contains("COMMIT;"), q);
		check(!patch(a, a).contains("BEGIN;"), "no transaction when nothing changes");
	}

	static void testConstraintWarnings() throws DumpException {
		String table = entry("TABLE", "t", "CREATE TABLE public.t (\n    a integer\n);");
		String unique = entry("CONSTRAINT", "t t_a_key", "ALTER TABLE ONLY public.t\n    ADD CONSTRAINT t_a_key UNIQUE (a);");
		String check = entry("CHECK CONSTRAINT", "t t_chk",
				"ALTER TABLE public.t\n    ADD CONSTRAINT t_chk CHECK ((a > 0)) NOT VALID;");
		String p = patch(table, table + unique + check);
		check(p.contains("-- WARNING: this fails if existing rows have duplicate values."), p);
		check(!p.contains("do not pass the check"), "NOT VALID does not check existing rows");
		check(!patch("", table + unique).contains("WARNING"), "a new table has no rows");
	}
}
