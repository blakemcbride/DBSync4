package dbsync.postgres;

import static dbsync.test.Assert.check;
import static dbsync.test.Assert.equal;
import static dbsync.test.Assert.fails;

import dbsync.Dump;
import dbsync.DumpEntry;
import dbsync.DumpException;

import java.util.List;

class PgDumpReaderTest {

	private static final String DUMP = """
			--
			-- PostgreSQL database dump
			--

			\\restrict key

			-- Dumped from database version 18.6
			-- Dumped by pg_dump version 18.6

			SET statement_timeout = 0;
			SELECT pg_catalog.set_config('search_path', '', false);

			--
			-- Name: author; Type: TABLE; Schema: public; Owner: postgres
			--

			CREATE TABLE public.author (
			    author_id bigint NOT NULL
			);


			ALTER TABLE public.author OWNER TO postgres;

			--
			-- Name: author author_pkey; Type: CONSTRAINT; Schema: public; Owner: postgres
			--

			ALTER TABLE ONLY public.author
			    ADD CONSTRAINT author_pkey PRIMARY KEY (author_id);

			SET default_tablespace = '';

			--
			-- PostgreSQL database dump complete
			--

			\\unrestrict key
			""";

	static void testEntriesSettingsAndProducer() throws DumpException {
		Dump d = PgDumpReader.read("x.sql", DUMP);
		equal("x.sql", d.source());
		equal("pg_dump version 18.6", d.producer());
		equal(List.of("SET statement_timeout = 0;", "SELECT pg_catalog.set_config('search_path', '', false);",
				"SET default_tablespace = '';"), d.settings());
		equal(2, d.entries().size());

		DumpEntry table = d.entries().get(0);
		equal("TABLE", table.kind());
		equal("public", table.schema());
		equal("author", table.name());
		equal("postgres", table.owner());
		equal(0, table.position());
		equal(List.of("CREATE TABLE public.author (\n    author_id bigint NOT NULL\n);"), table.statements());
		equal(List.of("ALTER TABLE public.author OWNER TO postgres;"), table.ownerStatements());
		equal("CREATE TABLE public . author ( author_id bigint NOT NULL ) ;", table.normalized());

		DumpEntry pk = d.entries().get(1);
		equal("CONSTRAINT", pk.kind());
		equal("author author_pkey", pk.name());
		equal(1, pk.position());
	}

	static void testLayoutAndCommentsDoNotMatter() throws DumpException {
		String a = "-- Name: v; Type: VIEW; Schema: public; Owner: x\nCREATE VIEW v AS SELECT 1;\n";
		String b = "-- Name: v; Type: VIEW; Schema: public; Owner: y\nCREATE  VIEW v\n  AS /* c */ SELECT 1 -- d\n;\n";
		equal(PgDumpReader.read("a", a).entries().get(0).normalized(),
				PgDumpReader.read("b", b).entries().get(0).normalized());
	}

	static void testNotAPgDump() {
		check(fails(DumpException.class, () -> PgDumpReader.read("x", "CREATE TABLE t (a int);\n")).getMessage()
				.contains("is this a pg_dump file"), "explains that the file is not a pg_dump file");
	}

	static void testDataIsRejected() {
		check(fails(DumpException.class, () -> PgDumpReader.read("x",
				"-- Data for Name: t; Type: TABLE DATA; Schema: public; Owner: x\nCOPY t FROM stdin;\n1\n\\.\n"))
				.getMessage().contains("--schema-only"), "asks for a schema-only dump");
	}

	static void testTablespaceIsNotPartOfTheOwner() throws DumpException {
		Dump d = PgDumpReader.read("x", "-- Name: t; Type: TABLE; Schema: public; Owner: bob; Tablespace: \n"
				+ "CREATE TABLE t (a int);\n");
		equal("bob", d.entries().get(0).owner());
	}
}
