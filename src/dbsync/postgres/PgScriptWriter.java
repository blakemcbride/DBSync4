package dbsync.postgres;

import dbsync.Change;
import dbsync.Dump;
import dbsync.DumpEntry;
import dbsync.DumpException;
import dbsync.Differ;
import dbsync.ScriptWriter;
import dbsync.postgres.PgSql.QName;

import java.io.PrintStream;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Writes a PostgreSQL patch script.  New objects are created with the new dump's
 * own statements; removed objects are dropped; changed objects are changed in
 * place where PostgreSQL allows it and otherwise dropped and created again.
 *
 * <p>The script has three sections:
 * <ol>
 * <li>Drops of objects that were removed or must be re-created, in reverse order
 *     of the old dump, so that an object is dropped before what it depends on.</li>
 * <li>Creates and changes, in the order of the new dump, which pg_dump arranges so
 *     that every object comes after what it depends on.</li>
 * <li>DESTRUCTIVE drops of removed tables, sequences, routines, types, schemas and
 *     extensions, in reverse order of the old dump.</li>
 * </ol>
 *
 * <p>Objects that belong to a removed table (its indexes, constraints, triggers,
 * owned sequences and so on) are not dropped separately; they go with the table.
 * Comments go with their object.  Privileges (ACL entries) and owners are not
 * changed, except that an object that is re-created gets the old dump's grants
 * back.  Changes the writer cannot make are written as MANUAL comments.
 */
public final class PgScriptWriter implements ScriptWriter {

	@Override
	public void write(Dump oldDump, Dump newDump, List<Change> changes, PrintStream out) {
		try {
			new Plan(oldDump, newDump, changes).write(out);
		} catch (DumpException e) {
			// The statements were already read once by PgDumpReader, so reading them again cannot fail.
			throw new IllegalStateException(e);
		}
	}

	private enum Phase {
		DROP("Drop objects that were removed or are re-created below"),
		CREATE("Create and change objects"),
		DESTRUCTIVE("DESTRUCTIVE: drop removed tables, sequences, routines, types, schemas and extensions");

		final String title;

		Phase(String title) {
			this.title = title;
		}
	}

	/** How a changed object is brought up to date. */
	private enum Mode {
		IN_PLACE, RECREATE, MANUAL
	}

	private record Action(Phase phase, int position, int order, String text) {
	}

	private static final Set<String> DESTRUCTIVE_KINDS = Set.of("TABLE", "FOREIGN TABLE", "SEQUENCE", "TYPE",
			"DOMAIN", "FUNCTION", "PROCEDURE", "AGGREGATE", "SCHEMA", "EXTENSION");
	private static final Set<String> ATTACHMENT_KINDS = Set.of("COMMENT", "SECURITY LABEL", "ACL");
	/** Kinds whose pg_dump name is "table name". */
	private static final Set<String> TABLE_PART_KINDS = Set.of("CONSTRAINT", "FK CONSTRAINT", "CHECK CONSTRAINT",
			"TRIGGER", "POLICY", "RULE", "DEFAULT");
	private static final Set<String> RELATION_KINDS = Set.of("TABLE", "VIEW", "MATERIALIZED VIEW", "FOREIGN TABLE");
	private static final Set<String> SIMPLE_DROP_KINDS = Set.of("TABLE", "VIEW", "MATERIALIZED VIEW",
			"FOREIGN TABLE", "INDEX", "TYPE", "DOMAIN", "COLLATION", "STATISTICS", "CONVERSION",
			"TEXT SEARCH CONFIGURATION", "TEXT SEARCH DICTIONARY", "TEXT SEARCH PARSER", "TEXT SEARCH TEMPLATE");
	private static final Set<String> SCHEMALESS_DROP_KINDS = Set.of("SCHEMA", "EXTENSION", "EVENT TRIGGER",
			"PUBLICATION", "SUBSCRIPTION", "SERVER", "FOREIGN DATA WRAPPER", "ACCESS METHOD");

	private static final class Plan {

		private final Dump oldDump;
		private final Dump newDump;
		private final List<Change> changes;
		private final Map<String, DumpEntry> oldByKey;
		private final Map<String, DumpEntry> newByKey;
		private final Set<String> removedKeys = new HashSet<>();
		private final Set<QName> removedRelations = new HashSet<>();
		private final Map<QName, QName> sequenceOwners = new HashMap<>();
		private final Map<Change, Mode> modes = new IdentityHashMap<>();
		private final Set<String> handledAttachments = new HashSet<>();
		private final List<Action> actions = new ArrayList<>();

		Plan(Dump oldDump, Dump newDump, List<Change> changes) throws DumpException {
			this.oldDump = oldDump;
			this.newDump = newDump;
			this.changes = changes;
			oldByKey = Differ.index(oldDump.entries());
			newByKey = Differ.index(newDump.entries());

			for (Change c : changes)
				if (c.type() == Change.Type.DROP) {
					DumpEntry o = c.oldEntry();
					removedKeys.add(o.key());
					if (RELATION_KINDS.contains(o.kind()))
						removedRelations.add(new QName(o.schema(), o.name()));
				}
			for (DumpEntry e : oldDump.entries()) {
				QName seq = PgSql.ownedSequence(e);
				if (seq == null && PgSql.isIdentity(e))
					seq = new QName(e.schema(), e.name());
				QName table = PgSql.owningTable(e);
				if (seq != null && table != null)
					sequenceOwners.put(seq, table);
			}
			for (Change c : changes)
				if (c.type() == Change.Type.REPLACE)
					modes.put(c, mode(c.oldEntry(), c.newEntry()));

			List<DumpEntry[]> keyDependents = foreignKeysToRecreate();

			// Comments and grants that go with an object that is dropped or re-created
			// are handled with that object, not on their own.
			for (Change c : changes) {
				if (c.type() == Change.Type.DROP)
					markAttachments(c.oldEntry(), oldDump);
				else if (modes.get(c) == Mode.RECREATE) {
					markAttachments(c.oldEntry(), oldDump);
					markAttachments(c.newEntry(), newDump);
				}
			}
			for (DumpEntry[] pair : keyDependents) {
				markAttachments(pair[0], oldDump);
				markAttachments(pair[1], newDump);
			}

			for (Change c : changes) {
				DumpEntry e = c.entry();
				if (e.kind().equals("ACL"))
					continue;
				if (ATTACHMENT_KINDS.contains(e.kind()) && handledAttachments.contains(e.key()))
					continue;
				switch (c.type()) {
					case ADD -> create(c.newEntry());
					case DROP -> drop(c.oldEntry());
					case REPLACE -> {
						switch (modes.get(c)) {
							case IN_PLACE -> changeInPlace(c.newEntry());
							case RECREATE -> recreate(c.oldEntry(), c.newEntry(), "changed; re-created below");
							case MANUAL -> manual(c.oldEntry(), c.newEntry(), manualReason(c.newEntry()));
						}
					}
				}
			}
			for (DumpEntry[] pair : keyDependents)
				recreate(pair[0], pair[1], "re-created below because a key it references is re-created");
		}

		/** Decides how a changed object is brought up to date. */
		private Mode mode(DumpEntry o, DumpEntry n) throws DumpException {
			switch (n.kind()) {
				case "TABLE", "FOREIGN TABLE", "TYPE", "DOMAIN", "SCHEMA", "EXTENSION", "ACL":
					return Mode.MANUAL;
				case "FUNCTION", "PROCEDURE":
					if (PgSql.returnsClause(o).equals(PgSql.returnsClause(n)))
						return inPlaceSql(n) != null ? Mode.IN_PLACE : Mode.MANUAL;
					return dropSql(o) != null ? Mode.RECREATE : Mode.MANUAL;
				case "SEQUENCE":
					return !PgSql.isIdentity(n) && inPlaceSql(n) != null ? Mode.IN_PLACE : Mode.MANUAL;
				case "DEFAULT", "SEQUENCE OWNED BY", "COMMENT", "SECURITY LABEL", "ROW SECURITY":
					return Mode.IN_PLACE;
				default:
					return dropSql(o) != null ? Mode.RECREATE : Mode.MANUAL;
			}
		}

		private static String manualReason(DumpEntry n) {
			return switch (n.kind()) {
				case "TABLE", "FOREIGN TABLE" -> "changing tables is not supported yet";
				case "SEQUENCE" -> "identity columns are changed with their table";
				default -> "DBSync4 does not change this kind of object; change it by hand";
			};
		}

		/**
		 * Foreign keys that did not change but must be dropped and created again
		 * because a primary key, unique constraint or unique index on the table
		 * they reference is dropped.  Returns pairs of {old entry, new entry}.
		 */
		private List<DumpEntry[]> foreignKeysToRecreate() throws DumpException {
			Set<QName> keyTables = new HashSet<>();
			for (Change c : changes) {
				boolean dropped = c.type() == Change.Type.DROP || modes.get(c) == Mode.RECREATE;
				DumpEntry o = c.oldEntry();
				if (dropped && (o.kind().equals("CONSTRAINT") || PgSql.isUniqueIndex(o))) {
					QName table = PgSql.owningTable(o);
					if (table != null && !removedRelations.contains(table))
						keyTables.add(table);
				}
			}
			List<DumpEntry[]> pairs = new ArrayList<>();
			if (keyTables.isEmpty())
				return pairs;
			for (Map.Entry<String, DumpEntry> e : oldByKey.entrySet()) {
				DumpEntry o = e.getValue();
				DumpEntry n = newByKey.get(e.getKey());
				if (!o.kind().equals("FK CONSTRAINT") || n == null || !n.normalized().equals(o.normalized()))
					continue;
				QName referenced = PgSql.referencedTable(o);
				if (referenced != null && keyTables.contains(referenced))
					pairs.add(new DumpEntry[] {o, n});
			}
			return pairs;
		}

		/** The comments, security labels and grants that belong to an object. */
		private static List<DumpEntry> attachments(DumpEntry x, Dump dump) {
			List<DumpEntry> found = new ArrayList<>();
			if (ATTACHMENT_KINDS.contains(x.kind()))
				return found;
			Set<String> names = new HashSet<>();
			String columnPrefix = null;
			String onSuffix = null;
			String n = x.name();
			switch (x.kind()) {
				case "CONSTRAINT", "FK CONSTRAINT", "CHECK CONSTRAINT", "TRIGGER", "POLICY", "RULE" -> {
					int sp = n.indexOf(' ');
					if (sp > 0) {
						String word = x.kind().endsWith("CONSTRAINT") ? "CONSTRAINT" : x.kind();
						names.add(word + " " + n.substring(sp + 1) + " ON " + n.substring(0, sp));
					}
				}
				case "TABLE", "VIEW", "MATERIALIZED VIEW", "FOREIGN TABLE" -> {
					names.add(x.kind() + " " + n);
					names.add("TABLE " + n);
					columnPrefix = "COLUMN " + n + ".";
					onSuffix = " ON " + n;
				}
				default -> names.add(x.kind() + " " + n);
			}
			for (DumpEntry e : dump.entries()) {
				if (!ATTACHMENT_KINDS.contains(e.kind()) || !e.schema().equals(x.schema()))
					continue;
				String en = e.name();
				if (names.contains(en) || (columnPrefix != null && en.startsWith(columnPrefix))
						|| (onSuffix != null && en.endsWith(onSuffix) && !en.startsWith("COLUMN ")))
					found.add(e);
			}
			return found;
		}

		private void markAttachments(DumpEntry x, Dump dump) {
			for (DumpEntry a : attachments(x, dump))
				handledAttachments.add(a.key());
		}

		/** True if the object goes away with a table, sequence or index that is itself dropped. */
		private boolean goesWithParent(DumpEntry o) throws DumpException {
			QName table = PgSql.owningTable(o);
			if (table != null && removedRelations.contains(table))
				return true;
			switch (o.kind()) {
				case "SEQUENCE": {
					QName owner = sequenceOwners.get(new QName(o.schema(), o.name()));
					return owner != null && removedRelations.contains(owner);
				}
				case "SEQUENCE OWNED BY": {
					QName seq = PgSql.ownedSequence(o);
					return seq != null && removedKeys.contains(DumpEntry.key("SEQUENCE", seq.schema(), seq.name()));
				}
				case "TABLE ATTACH": {
					QName child = attachedChild(o);
					return child != null && removedRelations.contains(child);
				}
				case "INDEX ATTACH": {
					PgSql.Cursor c = new PgSql.Cursor(PgSql.firstStatement(o));
					if (!c.words("ALTER", "INDEX"))
						return false;
					QName parent = c.qname(o.schema());
					QName child = c.skipPast("PARTITION") ? c.qname(o.schema()) : null;
					return isRemovedIndex(parent) || isRemovedIndex(child);
				}
				default:
					return false;
			}
		}

		private boolean isRemovedIndex(QName q) {
			return q != null && removedKeys.contains(DumpEntry.key("INDEX", q.schema(), q.name()));
		}

		/** For ALTER TABLE parent ATTACH PARTITION child, the child. */
		private static QName attachedChild(DumpEntry o) throws DumpException {
			String st = PgSql.firstStatement(o);
			if (st == null)
				return null;
			PgSql.Cursor c = new PgSql.Cursor(st);
			return c.skipPast("PARTITION") ? c.qname(o.schema()) : null;
		}

		/** The SQL that drops an object, or null if the writer does not know how. */
		private static String dropSql(DumpEntry o) throws DumpException {
			String kind = o.kind();
			if (SIMPLE_DROP_KINDS.contains(kind))
				return "DROP " + kind + " IF EXISTS " + PgSql.qualify(o.schema(), o.name()) + ";";
			if (SCHEMALESS_DROP_KINDS.contains(kind))
				return "DROP " + kind + " IF EXISTS " + PgSql.quoteIdent(o.name()) + ";";
			switch (kind) {
				case "PROCEDURAL LANGUAGE":
					return "DROP LANGUAGE IF EXISTS " + PgSql.quoteIdent(o.name()) + ";";
				case "SEQUENCE": {
					if (!PgSql.isIdentity(o))
						return "DROP SEQUENCE IF EXISTS " + PgSql.qualify(o.schema(), o.name()) + ";";
					QName table = PgSql.owningTable(o);
					String column = PgSql.alteredColumn(o);
					if (table == null || column == null)
						return null;
					return "ALTER TABLE IF EXISTS " + table.sql() + " ALTER COLUMN " + PgSql.quoteIdent(column)
							+ " DROP IDENTITY IF EXISTS;";
				}
				case "FUNCTION", "PROCEDURE", "AGGREGATE": {
					int paren = o.name().indexOf('(');
					if (paren < 0)
						return null;
					return "DROP " + kind + " IF EXISTS " + PgSql.qualify(o.schema(), o.name().substring(0, paren))
							+ o.name().substring(paren) + ";";
				}
				case "CONSTRAINT", "FK CONSTRAINT", "CHECK CONSTRAINT": {
					QName table = PgSql.owningTable(o);
					String name = PgSql.constraintName(o);
					if (table == null || name == null)
						return null;
					return "ALTER TABLE IF EXISTS " + table.sql() + " DROP CONSTRAINT IF EXISTS "
							+ PgSql.quoteIdent(name) + ";";
				}
				case "TRIGGER", "POLICY", "RULE": {
					QName table = PgSql.owningTable(o);
					String name = PgSql.createdName(o, kind);
					if (table == null || name == null)
						return null;
					return "DROP " + kind + " IF EXISTS " + PgSql.quoteIdent(name) + " ON " + table.sql() + ";";
				}
				case "DEFAULT": {
					QName table = PgSql.owningTable(o);
					String column = PgSql.alteredColumn(o);
					if (table == null || column == null)
						return null;
					return "ALTER TABLE IF EXISTS " + table.sql() + " ALTER COLUMN " + PgSql.quoteIdent(column)
							+ " DROP DEFAULT;";
				}
				case "ROW SECURITY": {
					QName table = PgSql.owningTable(o);
					if (table == null)
						return null;
					String sql = "ALTER TABLE IF EXISTS " + table.sql() + " DISABLE ROW LEVEL SECURITY;";
					if (o.normalized().contains("FORCE ROW LEVEL SECURITY"))
						sql += "\nALTER TABLE IF EXISTS " + table.sql() + " NO FORCE ROW LEVEL SECURITY;";
					return sql;
				}
				case "SEQUENCE OWNED BY": {
					QName seq = PgSql.ownedSequence(o);
					return seq == null ? null : "ALTER SEQUENCE IF EXISTS " + seq.sql() + " OWNED BY NONE;";
				}
				case "COMMENT", "SECURITY LABEL": {
					String st = PgSql.firstStatement(o);
					if (st == null)
						return null;
					int is = new PgSql.Cursor(st).lastWordStart("IS");
					return is < 0 ? null : st.substring(0, is) + "IS NULL;";
				}
				case "TABLE ATTACH": {
					QName parent = PgSql.owningTable(o);
					QName child = attachedChild(o);
					if (parent == null || child == null)
						return null;
					return "ALTER TABLE IF EXISTS " + parent.sql() + " DETACH PARTITION " + child.sql() + ";";
				}
				default:
					return null;
			}
		}

		/** The SQL that changes an existing object into the new definition, or null if there is none. */
		private static String inPlaceSql(DumpEntry n) {
			List<String> st = n.statements();
			if (st.isEmpty())
				return null;
			switch (n.kind()) {
				case "FUNCTION", "PROCEDURE": {
					String first = st.get(0);
					String create = "CREATE " + n.kind() + " ";
					if (!first.startsWith(create))
						return null;
					List<String> out = new ArrayList<>(st);
					out.set(0, "CREATE OR REPLACE " + first.substring("CREATE ".length()));
					return String.join("\n", out);
				}
				case "SEQUENCE": {
					String first = st.get(0);
					if (!first.startsWith("CREATE SEQUENCE ") || st.size() != 1)
						return null;
					return "ALTER SEQUENCE " + first.substring("CREATE SEQUENCE ".length());
				}
				default:
					return String.join("\n", st);
			}
		}

		private void create(DumpEntry n) {
			add(Phase.CREATE, n.position(), "-- Add " + label(n) + "\n" + String.join("\n", n.statements()));
		}

		private void drop(DumpEntry o) throws DumpException {
			if (goesWithParent(o))
				return;
			String sql = dropSql(o);
			if (sql == null) {
				add(Phase.DROP, o.position(), "-- MANUAL: " + label(o)
						+ " was removed, and DBSync4 does not know how to drop it.\n"
						+ commented("Old definition", o));
				return;
			}
			Phase phase = DESTRUCTIVE_KINDS.contains(o.kind()) && !PgSql.isIdentity(o) ? Phase.DESTRUCTIVE : Phase.DROP;
			add(phase, o.position(), "-- Drop " + label(o) + " (removed)\n" + sql);
		}

		private void changeInPlace(DumpEntry n) {
			add(Phase.CREATE, n.position(), "-- Change " + label(n) + "\n" + inPlaceSql(n));
		}

		private void recreate(DumpEntry o, DumpEntry n, String why) throws DumpException {
			String sql = dropSql(o);
			if (sql == null) {
				manual(o, n, "DBSync4 does not know how to drop it");
				return;
			}
			add(Phase.DROP, o.position(), "-- Drop " + label(o) + " (" + why + ")\n" + sql);
			StringBuilder text = new StringBuilder("-- Re-create " + label(n));
			if (n.kind().equals("FUNCTION") || n.kind().equals("PROCEDURE"))
				text.append("\n-- WARNING: its result type changed, so it is dropped and created again;"
						+ " that fails if other objects use it.");
			else if (n.kind().equals("MATERIALIZED VIEW"))
				text.append("\n-- WARNING: it is created again without data; refresh it after the patch.");
			text.append('\n').append(String.join("\n", n.statements()));
			for (DumpEntry a : attachments(n, newDump))
				if (!a.kind().equals("ACL"))
					text.append('\n').append(String.join("\n", a.statements()));
			for (DumpEntry a : attachments(o, oldDump))
				if (a.kind().equals("ACL"))
					text.append('\n').append(String.join("\n", a.statements()));
			add(Phase.CREATE, n.position(), text.toString());
		}

		private void manual(DumpEntry o, DumpEntry n, String reason) {
			add(Phase.CREATE, n.position(), "-- MANUAL: " + label(n) + " changed: " + reason + ".\n"
					+ commented("Old definition", o) + "\n" + commented("New definition", n));
		}

		private static String commented(String title, DumpEntry e) {
			StringBuilder sb = new StringBuilder("-- " + title + ":");
			for (String st : e.statements())
				for (String line : st.split("\n", -1))
					sb.append("\n--     ").append(line);
			return sb.toString();
		}

		private void add(Phase phase, int position, String text) {
			actions.add(new Action(phase, position, actions.size(), text));
		}

		void write(PrintStream out) {
			out.println("-- DBSync4 patch");
			out.println("--   from: " + describe(oldDump));
			out.println("--   to:   " + describe(newDump));
			if (actions.isEmpty()) {
				out.println();
				out.println("-- The schemas are the same.");
				return;
			}
			out.println();
			for (String setting : newDump.settings())
				out.println(setting);
			Comparator<Action> order = Comparator.comparing(Action::phase)
					.thenComparingInt(a -> a.phase() == Phase.CREATE ? a.position() : -a.position())
					.thenComparingInt(Action::order);
			List<Action> sorted = new ArrayList<>(actions);
			sorted.sort(order);
			Phase current = null;
			for (Action a : sorted) {
				if (a.phase() != current) {
					current = a.phase();
					out.println();
					out.println("-- ============================================================");
					out.println("-- " + current.title);
					out.println("-- ============================================================");
				}
				out.println();
				out.println(a.text());
			}
		}

		/**
		 * A readable name for an object, for the comments in the output, such as
		 * "INDEX public.author_idx", "CONSTRAINT book_pkey on public.book" or
		 * "COMMENT on COLUMN book.title in schema public".
		 */
		private static String label(DumpEntry e) {
			String kind = e.kind();
			String name = e.name();
			if (ATTACHMENT_KINDS.contains(kind))
				return kind + " on " + name + (e.schemaless() ? "" : " in schema " + e.schema());
			int sp = name.indexOf(' ');
			if (TABLE_PART_KINDS.contains(kind) && sp > 0)
				return kind + " " + name.substring(sp + 1) + " on "
						+ (e.schemaless() ? "" : e.schema() + ".") + name.substring(0, sp);
			return kind + " " + (e.schemaless() ? name : e.schema() + "." + name);
		}

		private static String describe(Dump d) {
			return d.source() + (d.producer() == null ? "" : " (" + d.producer() + ")");
		}
	}
}
