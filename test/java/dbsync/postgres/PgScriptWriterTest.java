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
		String q = patch(a, b, new Options(false, false, false));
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

	private static final Options PRIVILEGES = new Options(true, true, false);
	private static final Options OWNERS = new Options(true, false, true);

	private static String acl(String target, String grants) {
		return entry("ACL", target, grants);
	}

	static void testPrivilegesChangeOnlyWithTheOption() throws DumpException {
		String table = entry("TABLE", "t", "CREATE TABLE public.t (\n    a integer\n);");
		String a = table + acl("TABLE t", "GRANT SELECT ON TABLE public.t TO alice;");
		String b = table + acl("TABLE t", "GRANT SELECT,INSERT ON TABLE public.t TO alice;");
		String p = patch(a, b);
		check(p.contains("-- NOTE: privileges (GRANT and REVOKE) differ and are not changed"), p);
		check(!p.contains("GRANT SELECT,INSERT"), p);
		String q = patch(a, b, PRIVILEGES);
		check(q.contains("-- Change privileges on TABLE t in schema public\n"
				+ "REVOKE SELECT ON TABLE public.t FROM alice;\nGRANT SELECT,INSERT ON TABLE public.t TO alice;"), q);
		check(!q.contains("NOTE"), q);
	}

	static void testUndoingGrants() throws DumpException {
		String f = entry("FUNCTION", "f()", "CREATE FUNCTION public.f() RETURNS integer\n    LANGUAGE sql\n    AS $$SELECT 1$$;");
		String p = patch(f + acl("FUNCTION f()", "REVOKE ALL ON FUNCTION public.f() FROM PUBLIC;\n"
				+ "GRANT ALL ON FUNCTION public.f() TO alice, \"Bob\" WITH GRANT OPTION;"), f, PRIVILEGES);
		check(p.contains("-- Reset privileges on FUNCTION f() in schema public\n"
				+ "REVOKE ALL ON FUNCTION public.f() FROM alice, \"Bob\";\n"
				+ "GRANT ALL ON FUNCTION public.f() TO PUBLIC;"), p);
		String d = "--\n-- Name: DEFAULT PRIVILEGES FOR TABLES; Type: DEFAULT ACL; Schema: public; Owner: alice\n--\n\n"
				+ "ALTER DEFAULT PRIVILEGES FOR ROLE alice IN SCHEMA public GRANT SELECT ON TABLES TO bob;\n\n";
		String q = patch(d, "", PRIVILEGES);
		check(q.contains("-- Reset DEFAULT PRIVILEGES FOR TABLES of alice in schema public\n"
				+ "ALTER DEFAULT PRIVILEGES FOR ROLE alice IN SCHEMA public REVOKE SELECT ON TABLES FROM bob;"), q);
		String r = patch(f + acl("FUNCTION f()", "SET SESSION AUTHORIZATION alice;\n"
				+ "GRANT ALL ON FUNCTION public.f() TO bob;\nRESET SESSION AUTHORIZATION;"), f, PRIVILEGES);
		check(r.contains("-- MANUAL: privileges on FUNCTION f() in schema public changed, and DBSync4 cannot undo"), r);
	}

	static void testPrivilegesOfARemovedObjectGoWithIt() throws DumpException {
		String table = entry("TABLE", "t", "CREATE TABLE public.t (\n    a integer\n);");
		String p = patch(table + acl("TABLE t", "GRANT SELECT ON TABLE public.t TO alice;"), "", PRIVILEGES);
		check(!p.contains("REVOKE"), p);
	}

	private static String owned(String owner) {
		return "--\n-- Name: t; Type: TABLE; Schema: public; Owner: " + owner + "\n--\n\n"
				+ "CREATE TABLE public.t (\n    a integer\n);\n\nALTER TABLE public.t OWNER TO " + owner + ";\n\n";
	}

	static void testOwnersChangeOnlyWithTheOption() throws DumpException {
		String p = patch(owned("alice"), owned("bob"));
		check(p.contains("-- NOTE: owners are not changed"), p);
		check(!p.contains("OWNER TO bob"), p);
		String q = patch(owned("alice"), owned("bob"), OWNERS);
		check(q.contains("-- Change the owner of TABLE public.t\nALTER TABLE public.t OWNER TO bob;"), q);
		check(!q.contains("NOTE"), q);
		String r = patch("", owned("bob"), OWNERS);
		check(r.contains("    a integer\n);\nALTER TABLE public.t OWNER TO bob;"), r);
	}

	static void testNoOwnerNoteWhenNewObjectsHaveTheUsualOwner() throws DumpException {
		String other = "--\n-- Name: u; Type: TABLE; Schema: public; Owner: alice\n--\n\n"
				+ "CREATE TABLE public.u (\n    a integer\n);\n\nALTER TABLE public.u OWNER TO alice;\n\n";
		check(!patch(other, other + owned("alice")).contains("NOTE"), "the one owner of the old schema");
		check(patch(other, other + owned("bob")).contains("NOTE: owners"), "another owner");
	}

	static void testVersionWarning() throws DumpException {
		String a = "--\n-- Dumped by pg_dump version 16.4\n--\n\n";
		String b = "--\n-- Dumped by pg_dump version 18.6\n--\n\n";
		String v = entry("VIEW", "v", "CREATE VIEW public.v AS SELECT 1;");
		check(patch(a + v, b + v).contains("-- WARNING: the old dump was made by pg_dump version 16.4 and the new one"
				+ " by pg_dump version 18.6."), "different versions");
		check(patch(v, b + v).contains("-- WARNING: the old dump does not say"), "one version");
		check(!patch(b + v, b + v).contains("WARNING"), "same version");
	}
}
