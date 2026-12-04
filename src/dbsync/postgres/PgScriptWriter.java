package dbsync.postgres;

import dbsync.Change;
import dbsync.ColumnDef;
import dbsync.Differ;
import dbsync.Dump;
import dbsync.DumpEntry;
import dbsync.DumpException;
import dbsync.Options;
import dbsync.ScriptWriter;
import dbsync.Sql;
import dbsync.TableDiff;
import dbsync.TableDiff.ColumnChange;
import dbsync.Version;
import dbsync.postgres.PgLexer.Token;
import dbsync.postgres.PgSql.QName;

import java.io.PrintStream;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Writes a PostgreSQL patch script.  New objects are created with the new dump's
 * own statements; removed objects are dropped; changed objects are changed in
 * place where PostgreSQL allows it and otherwise dropped and created again.
 * Tables are changed column by column with ALTER TABLE.
 *
 * <p>The script has these sections:
 * <ol>
 * <li>New enum values, before the transaction: a value added inside a transaction
 *     cannot be used until the transaction commits.</li>
 * <li>Drops of objects that were removed or must be re-created, in reverse order
 *     of the old dump, so that an object is dropped before what it depends on.</li>
 * <li>Creates and changes, in the order of the new dump, which pg_dump arranges so
 *     that every object comes after what it depends on.</li>
 * <li>DESTRUCTIVE drops of removed columns, tables, sequences, routines, types,
 *     schemas and extensions, in reverse order of the old dump.</li>
 * </ol>
 *
 * <p>Unless --no-transaction is given, everything after the enum values is
 * wrapped in BEGIN and COMMIT.  Objects that use something that is dropped or
 * re-created, or a column whose type changes, are dropped first and created
 * again afterwards, because PostgreSQL would refuse the change otherwise.
 *
 * <p>Objects that belong to a removed table (its indexes, constraints, triggers,
 * owned sequences and so on) are not dropped separately; they go with the table.
 * Comments go with their object.  Privileges and owners are changed only with
 * --privileges and --owners; without --privileges, an object that is re-created
 * gets the old dump's grants back.  Changes the writer cannot make are written as
 * MANUAL comments.
 */
public final class PgScriptWriter implements ScriptWriter {

	@Override
	public void write(Dump oldDump, Dump newDump, List<Change> changes, Options options, PrintStream out) {
		try {
			new Plan(oldDump, newDump, changes, options).write(options, out);
		} catch (DumpException e) {
			// The statements were already read once by PgDumpReader, so reading them again cannot fail.
			throw new IllegalStateException(e);
		}
	}

	private enum Phase {
		VALUES("Add enum values.  Each commits on its own, before the transaction, because a value\n"
				+ "-- added inside a transaction cannot be used until the transaction commits."),
		DROP("Drop objects that were removed or are re-created below"),
		CREATE("Create and change objects"),
		DESTRUCTIVE("DESTRUCTIVE: drop removed columns, tables, sequences, routines, types, schemas and extensions");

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

	/** What a new column of an existing table takes from other entries: a clause, and objects to create first. */
	private record ColumnExtra(String clause, List<DumpEntry> before) {
	}

	private static final Set<String> DESTRUCTIVE_KINDS = Set.of("TABLE", "FOREIGN TABLE", "SEQUENCE", "TYPE",
			"DOMAIN", "FUNCTION", "PROCEDURE", "AGGREGATE", "SCHEMA", "EXTENSION");
	private static final Set<String> ATTACHMENT_KINDS = Set.of("COMMENT", "SECURITY LABEL", "ACL");
	/** Kinds that hold privileges: GRANT and REVOKE statements, changed only with --privileges. */
	private static final Set<String> PRIVILEGE_KINDS = Set.of("ACL", "DEFAULT ACL");
	/** Kinds whose pg_dump name is "table name". */
	private static final Set<String> TABLE_PART_KINDS = Set.of("CONSTRAINT", "FK CONSTRAINT", "CHECK CONSTRAINT",
			"TRIGGER", "POLICY", "RULE", "DEFAULT");
	private static final Set<String> RELATION_KINDS = Set.of("TABLE", "VIEW", "MATERIALIZED VIEW", "FOREIGN TABLE");
	private static final Set<String> SIMPLE_DROP_KINDS = Set.of("TABLE", "VIEW", "MATERIALIZED VIEW",
			"FOREIGN TABLE", "INDEX", "TYPE", "DOMAIN", "COLLATION", "STATISTICS", "CONVERSION",
			"TEXT SEARCH CONFIGURATION", "TEXT SEARCH DICTIONARY", "TEXT SEARCH PARSER", "TEXT SEARCH TEMPLATE");
	private static final Set<String> SCHEMALESS_DROP_KINDS = Set.of("SCHEMA", "EXTENSION", "EVENT TRIGGER",
			"PUBLICATION", "SUBSCRIPTION", "SERVER", "FOREIGN DATA WRAPPER", "ACCESS METHOD");
	/** Words that start an option in an identity column's sequence options. */
	/** Kinds that are dropped and created again when something they use is dropped or re-created. */
	private static final Set<String> DEPENDENT_KINDS = Set.of("VIEW", "MATERIALIZED VIEW", "RULE", "POLICY",
			"TRIGGER", "INDEX", "DEFAULT", "CHECK CONSTRAINT");
	/** Kinds that must be dropped and created again before a column they use can change type. */
	private static final Set<String> COLUMN_DEPENDENT_KINDS = Set.of("VIEW", "MATERIALIZED VIEW", "RULE", "POLICY",
			"TRIGGER");
	/** Kinds whose dropping or re-creating affects the objects that use them. */
	private static final Set<String> USED_KINDS = Set.of("TABLE", "VIEW", "MATERIALIZED VIEW", "FOREIGN TABLE",
			"FUNCTION", "PROCEDURE", "AGGREGATE");
	private static final Set<String> SEQUENCE_OPTION_WORDS = Set.of("START", "INCREMENT", "MINVALUE", "MAXVALUE",
			"CACHE", "CYCLE", "NO", "AS", "SEQUENCE", "LOGGED", "UNLOGGED", "RESTART", "OWNED");

	private static final class Plan {

		private final Dump oldDump;
		private final Dump newDump;
		private final List<Change> changes;
		private final Options options;
		private final Map<String, DumpEntry> oldByKey;
		private final Map<String, DumpEntry> newByKey;
		private final Set<String> removedKeys = new HashSet<>();
		private final Set<String> addedKeys = new HashSet<>();
		private final Set<String> changedKeys = new HashSet<>();
		private final Set<QName> removedRelations = new HashSet<>();
		private final Map<QName, QName> sequenceOwners = new HashMap<>();
		private final Map<Change, Mode> modes = new IdentityHashMap<>();
		private final Set<String> handledAttachments = new HashSet<>();
		/** Keys of attachments of objects that are dropped; they go with their object. */
		private final Set<String> droppedAttachments = new HashSet<>();
		/** Keys of new entries whose owner statements are already written. */
		private final Set<String> ownersWritten = new HashSet<>();
		/** True if privileges differ but are not changed, because --privileges was not given. */
		private boolean privilegesSkipped;
		/** True if owners differ or new objects have owners, but --owners was not given. */
		private boolean ownersSkipped;
		/** Keys of objects that are dropped and created again, and so lose their owner. */
		private final Set<String> recreatedKeys = new HashSet<>();
		/** Partitions attached to the same parent in both dumps, mapped to that parent. */
		private final Map<QName, QName> partitionParents = new HashMap<>();
		private final Map<QName, TableDiff> tableDiffs = new HashMap<>();
		/** Keys of comments on columns that are dropped; the comment goes with the column. */
		private final Set<String> droppedColumnComments = new HashSet<>();
		/** Keyed by {@link #columnKey}. */
		private final Map<String, ColumnExtra> columnExtras = new HashMap<>();
		/** Keys of new entries that a table change already creates. */
		private final Set<String> consumed = new HashSet<>();
		private final List<Action> actions = new ArrayList<>();

		Plan(Dump oldDump, Dump newDump, List<Change> changes, Options options) throws DumpException {
			this.oldDump = oldDump;
			this.newDump = newDump;
			this.changes = changes;
			this.options = options;
			oldByKey = Differ.index(oldDump.entries());
			newByKey = Differ.index(newDump.entries());

			for (Change c : changes) {
				changedKeys.add(c.entry().key());
				if (c.type() == Change.Type.ADD)
					addedKeys.add(c.newEntry().key());
				if (c.type() == Change.Type.DROP) {
					DumpEntry o = c.oldEntry();
					removedKeys.add(o.key());
					if (RELATION_KINDS.contains(o.kind()))
						removedRelations.add(new QName(o.schema(), o.name()));
				}
				if (c.table() != null) {
					DumpEntry n = c.newEntry();
					tableDiffs.put(new QName(n.schema(), n.name()), c.table());
					for (ColumnDef d : c.table().dropped())
						droppedColumnComments.add(DumpEntry.key("COMMENT", n.schema(),
								"COLUMN " + PgSql.quoteIdent(n.name()) + "." + PgSql.quoteIdent(d.name())));
				}
			}
			for (DumpEntry e : oldDump.entries()) {
				QName seq = PgSql.ownedSequence(e);
				if (seq == null && PgSql.isIdentity(e))
					seq = new QName(e.schema(), e.name());
				QName table = PgSql.owningTable(e);
				if (seq != null && table != null)
					sequenceOwners.put(seq, table);
			}
			Map<QName, QName> oldParents = partitionParents(oldDump);
			for (Map.Entry<QName, QName> e : partitionParents(newDump).entrySet())
				if (e.getValue().equals(oldParents.get(e.getKey())))
					partitionParents.put(e.getKey(), e.getValue());
			for (Change c : changes)
				if (c.type() == Change.Type.REPLACE && c.table() == null)
					modes.put(c, mode(c.oldEntry(), c.newEntry()));
			planAddedColumns();

			List<DumpEntry[]> keyDependents = foreignKeysToRecreate();
			List<DumpEntry[]> users = usersToRecreate();

			// Comments and grants that go with an object that is dropped or re-created
			// are handled with that object, not on their own.
			for (Change c : changes) {
				if (c.type() == Change.Type.DROP) {
					markAttachments(c.oldEntry(), oldDump);
					for (DumpEntry a : attachments(c.oldEntry(), oldDump))
						droppedAttachments.add(a.key());
				} else if (modes.get(c) == Mode.RECREATE) {
					markAttachments(c.oldEntry(), oldDump);
					markAttachments(c.newEntry(), newDump);
				}
			}
			for (DumpEntry[] pair : keyDependents) {
				markAttachments(pair[0], oldDump);
				markAttachments(pair[1], newDump);
			}
			for (DumpEntry[] pair : users) {
				markAttachments(pair[0], oldDump);
				markAttachments(pair[1], newDump);
			}

			for (Change c : changes) {
				DumpEntry e = c.entry();
				if (consumed.contains(e.key()))
					continue;
				if (PRIVILEGE_KINDS.contains(e.kind())) {
					if (droppedAttachments.contains(e.key()))
						continue;
					if (!options.privileges())
						privilegesSkipped = true;
					else if (!handledAttachments.contains(e.key()))
						changePrivileges(c.oldEntry(), c.newEntry());
					continue;
				}
				if (ATTACHMENT_KINDS.contains(e.kind()) && handledAttachments.contains(e.key()))
					continue;
				// Created by the CREATE TABLE of its parent.
				if (c.type() == Change.Type.ADD && e.parent() != null && addedKeys.contains(e.parent()))
					continue;
				if (madeByPartitionParent(e))
					continue;
				switch (c.type()) {
					case ADD -> create(c.newEntry());
					case DROP -> drop(c.oldEntry());
					case REPLACE -> {
						if (c.table() != null)
							changeTable(c.oldEntry(), c.newEntry(), c.table());
						else
							switch (modes.get(c)) {
								case IN_PLACE -> changeInPlace(c.oldEntry(), c.newEntry());
								case RECREATE -> recreate(c.oldEntry(), c.newEntry(), "changed; re-created below", true);
								case MANUAL -> manual(c.oldEntry(), c.newEntry(), manualReason(c.oldEntry(), c.newEntry()));
							}
					}
				}
			}
			for (DumpEntry[] pair : keyDependents)
				recreate(pair[0], pair[1], "re-created below because a key it references is re-created", false);
			for (DumpEntry[] pair : users)
				recreate(pair[0], pair[1], "re-created below because something it uses is dropped or changed", false);
			resetDefaultsUsingRoutines();
			changeOwners();
		}

		/**
		 * Undoes the old privileges, last statement first, and applies the new
		 * ones.  pg_dump writes privileges as GRANT and REVOKE statements relative
		 * to the object's default privileges, so undoing them restores the default.
		 */
		private void changePrivileges(DumpEntry o, DumpEntry n) throws DumpException {
			DumpEntry e = n != null ? n : o;
			int position = e.kind().equals("DEFAULT ACL") ? defaultPrivilegesPosition() : e.position();
			List<String> sql = new ArrayList<>();
			if (o != null)
				for (int i = o.statements().size() - 1; i >= 0; i--) {
					String undo = undoGrant(o.statements().get(i));
					if (undo == null) {
						add(Phase.CREATE, position, "-- MANUAL: " + label(e)
								+ " changed, and DBSync4 cannot undo the old ones.\n" + commented("Old privileges", o)
								+ (n == null ? "" : "\n" + commented("New privileges", n)));
						return;
					}
					sql.add(undo);
				}
			if (n != null)
				sql.addAll(n.statements());
			String verb = o == null ? "Set" : n == null ? "Reset" : "Change";
			add(Phase.CREATE, position, "-- " + verb + " " + label(e) + "\n" + String.join("\n", sql));
		}

		/**
		 * Where default privileges are changed: right after the new schemas are
		 * created, before anything else, so that the objects the patch creates get
		 * the new defaults, as they did when they were made.  pg_dump puts schemas
		 * first and default privileges last.
		 */
		private int defaultPrivilegesPosition() {
			int position = -1;
			for (DumpEntry n : newDump.entries())
				if (n.kind().equals("SCHEMA"))
					position = Math.max(position, n.position());
			return position;
		}

		/**
		 * The statement that undoes a GRANT or REVOKE (also inside ALTER DEFAULT
		 * PRIVILEGES), or null if the statement has another form.
		 */
		private static String undoGrant(String st) throws DumpException {
			List<Token> t = PgLexer.tokens(st);
			int end = t.size();
			if (end > 0 && t.get(end - 1).isPunct(";"))
				end--;
			int g = 0;
			if (end > 0 && t.get(0).is("ALTER"))
				while (g < end && !t.get(g).is("GRANT") && !t.get(g).is("REVOKE"))
					g++;
			if (g >= end || !(t.get(g).is("GRANT") || t.get(g).is("REVOKE")))
				return null;
			boolean grant = t.get(g).is("GRANT");
			if (!grant && g + 1 < end && t.get(g + 1).is("GRANT"))
				return null; // REVOKE GRANT OPTION FOR
			int on = topLevelWord(t, g + 1, end, "ON");
			int to = on < 0 ? -1 : topLevelWord(t, on + 1, end, grant ? "TO" : "FROM");
			if (to < 0 || to + 1 >= end)
				return null;
			int granteesEnd = end;
			String grantedBy = "";
			for (int k = to + 1; k < end; k++) {
				if (t.get(k).is("WITH") || t.get(k).is("CASCADE") || t.get(k).is("RESTRICT")
						|| t.get(k).is("GRANTED"))
					granteesEnd = Math.min(granteesEnd, k);
				if (t.get(k).is("GRANTED") && k + 2 < end && t.get(k + 1).is("BY"))
					grantedBy = " " + st.substring(t.get(k).start(), t.get(k + 2).end());
			}
			if (granteesEnd <= to + 1)
				return null;
			return st.substring(0, t.get(g).start()) + (grant ? "REVOKE " : "GRANT ")
					+ st.substring(t.get(g + 1).start(), t.get(to - 1).end()) + (grant ? " FROM " : " TO ")
					+ st.substring(t.get(to + 1).start(), t.get(granteesEnd - 1).end()) + grantedBy + ";";
		}

		/** The index of the first occurrence of the word outside parentheses in [from, to), or -1. */
		private static int topLevelWord(List<Token> t, int from, int to, String word) {
			int depth = 0;
			for (int k = from; k < to; k++) {
				if (t.get(k).isPunct("("))
					depth++;
				else if (t.get(k).isPunct(")"))
					depth--;
				else if (depth == 0 && t.get(k).is(word))
					return k;
			}
			return -1;
		}

		/**
		 * With --owners, sets the owner of every object whose owner changed, and
		 * of new objects not already given one.  Without it, notes whether that
		 * was needed: when an owner changed, or a new object has an owner other
		 * than the one role that owns the old schema (who presumably applies the
		 * patch).
		 */
		private void changeOwners() throws DumpException {
			Set<String> oldOwners = new HashSet<>();
			for (DumpEntry o : oldDump.entries())
				if (!o.ownerStatements().isEmpty())
					oldOwners.add(o.owner());
			for (Map.Entry<String, DumpEntry> e : newByKey.entrySet()) {
				DumpEntry n = e.getValue();
				DumpEntry o = recreatedKeys.contains(n.key()) ? null : oldByKey.get(e.getKey());
				if (n.ownerStatements().isEmpty() || ownersWritten.contains(n.key())
						|| (o != null && normalized(o.ownerStatements()).equals(normalized(n.ownerStatements()))))
					continue;
				if (!options.owners()) {
					if (o != null || oldOwners.size() != 1 || !oldOwners.contains(n.owner()))
						ownersSkipped = true;
					continue;
				}
				add(Phase.CREATE, n.position(), "-- Change the owner of " + label(n) + "\n"
						+ String.join("\n", n.ownerStatements()));
			}
		}

		private static String normalized(List<String> statements) throws DumpException {
			StringBuilder sb = new StringBuilder();
			for (String st : statements)
				sb.append(PgSql.normalize(st)).append('\n');
			return sb.toString();
		}

		/** With --owners, the entry's owner statements to write after it is created; otherwise "". */
		private String ownerSql(DumpEntry n) {
			if (!options.owners() || n.ownerStatements().isEmpty())
				return "";
			ownersWritten.add(n.key());
			return "\n" + String.join("\n", n.ownerStatements());
		}

		/**
		 * A default written inside CREATE TABLE that calls a routine which is
		 * dropped and created again would make the drop fail, so it is dropped
		 * first and set again afterwards.
		 */
		private void resetDefaultsUsingRoutines() throws DumpException {
			Set<String> routines = new HashSet<>();
			for (Change c : changes) {
				DumpEntry o = c.oldEntry();
				boolean dropped = c.type() == Change.Type.DROP || modes.get(c) == Mode.RECREATE;
				int paren = o == null ? -1 : o.name().indexOf('(');
				if (dropped && paren > 0)
					routines.add(o.name().substring(0, paren));
			}
			if (routines.isEmpty())
				return;
			for (Map.Entry<String, DumpEntry> e : oldByKey.entrySet()) {
				DumpEntry o = e.getValue();
				DumpEntry n = newByKey.get(e.getKey());
				if (o.table() == null || n == null || n.table() == null)
					continue;
				for (ColumnDef oc : o.table().columns()) {
					if (oc.defaultValue() == null)
						continue;
					boolean uses = false;
					for (Token t : PgLexer.tokens(oc.defaultValue().text()))
						uses |= t.isIdent() && routines.contains(PgSql.identValue(t));
					if (!uses)
						continue;
					String table = PgSql.qualify(o.schema(), o.name());
					String col = PgSql.quoteIdent(oc.name());
					add(Phase.DROP, o.position(), "-- Drop the default of " + col + " on " + label(o)
							+ " (set again below because a routine it calls is re-created)\nALTER TABLE IF EXISTS "
							+ table + " ALTER COLUMN " + col + " DROP DEFAULT;");
					for (ColumnDef nc : n.table().columns())
						if (nc.name().equals(oc.name()) && nc.defaultValue() != null)
							add(Phase.CREATE, n.position(), "-- Set the default of " + col + " on " + label(n)
									+ " again\nALTER TABLE " + table + " ALTER COLUMN " + col + " SET DEFAULT "
									+ nc.defaultValue().text() + ";");
				}
			}
		}

		/** Decides how a changed object other than a parsed table is brought up to date. */
		private Mode mode(DumpEntry o, DumpEntry n) throws DumpException {
			switch (n.kind()) {
				case "TYPE":
					return enumSql(o, n) != null ? Mode.IN_PLACE : Mode.MANUAL;
				case "TABLE", "FOREIGN TABLE", "DOMAIN", "SCHEMA", "EXTENSION", "ACL":
					return Mode.MANUAL;
				case "FUNCTION", "PROCEDURE":
					if (PgSql.returnsClause(o).equals(PgSql.returnsClause(n)))
						return inPlaceSql(n) != null ? Mode.IN_PLACE : Mode.MANUAL;
					return dropSql(o) != null ? Mode.RECREATE : Mode.MANUAL;
				case "SEQUENCE":
					if (PgSql.isIdentity(o) != PgSql.isIdentity(n))
						return Mode.MANUAL;
					return inPlaceSql(n) != null ? Mode.IN_PLACE : Mode.MANUAL;
				case "DEFAULT", "SEQUENCE OWNED BY", "COMMENT", "SECURITY LABEL", "ROW SECURITY":
					return Mode.IN_PLACE;
				default:
					return dropSql(o) != null ? Mode.RECREATE : Mode.MANUAL;
			}
		}

		private static String manualReason(DumpEntry o, DumpEntry n) throws DumpException {
			if (n.kind().equals("TYPE") && enumLabels(o) != null && enumLabels(n) != null)
				return "enum values were removed or reordered, which PostgreSQL cannot do in place";
			return switch (n.kind()) {
				case "TABLE" -> "DBSync4 cannot compare this form of table definition";
				case "SEQUENCE" -> "DBSync4 cannot change this sequence in place";
				default -> "DBSync4 does not change this kind of object; change it by hand";
			};
		}

		/** Partitions mapped to their parents, from the dump's TABLE ATTACH entries. */
		private static Map<QName, QName> partitionParents(Dump dump) throws DumpException {
			Map<QName, QName> map = new HashMap<>();
			for (DumpEntry e : dump.entries())
				if (e.kind().equals("TABLE ATTACH")) {
					QName parent = PgSql.owningTable(e);
					QName child = attachedChild(e);
					if (parent != null && child != null)
						map.put(child, parent);
				}
			return map;
		}

		/**
		 * True for a CHECK constraint on a partition that the same change to the
		 * partition's parent already makes: PostgreSQL adds and drops a parent's
		 * CHECK constraints on its partitions too.
		 */
		private boolean madeByPartitionParent(DumpEntry e) throws DumpException {
			if (!e.kind().equals("CHECK CONSTRAINT"))
				return false;
			QName table = PgSql.owningTable(e);
			QName parent = table == null ? null : partitionParents.get(table);
			if (parent == null || !e.name().startsWith(table.name() + " "))
				return false;
			String name = e.name().substring(table.name().length() + 1);
			return changedKeys.contains(DumpEntry.key("CHECK CONSTRAINT", parent.schema(), parent.name() + " " + name));
		}

		private static String columnKey(QName table, String column) {
			return table.schema() + '\u0001' + table.name() + '\u0001' + column;
		}

		/**
		 * A new identity or serial column of an existing table is added in one
		 * statement, with its identity or its default, so that existing rows get
		 * values.  pg_dump writes these apart from the column: the identity as an
		 * ALTER TABLE in a SEQUENCE entry, and a serial's default in a DEFAULT
		 * entry that follows its sequence.  Those entries are then not created on
		 * their own, and a new sequence that the default uses is created just
		 * before the column.
		 */
		private void planAddedColumns() throws DumpException {
			Map<String, DumpEntry> identities = new HashMap<>();
			Map<String, DumpEntry> ownedBy = new HashMap<>();
			for (DumpEntry e : newDump.entries()) {
				QName table = PgSql.owningTable(e);
				if (table == null)
					continue;
				String column = PgSql.isIdentity(e) ? PgSql.alteredColumn(e) : PgSql.ownedByColumn(e);
				if (column == null)
					continue;
				(e.kind().equals("SEQUENCE") ? identities : ownedBy).put(columnKey(table, column), e);
			}
			for (Change c : changes) {
				if (c.table() == null)
					continue;
				DumpEntry n = c.newEntry();
				QName table = new QName(n.schema(), n.name());
				if (partitionParents.containsKey(table))
					continue;
				for (ColumnDef col : c.table().added()) {
					String key = columnKey(table, col.name());
					DumpEntry identity = identities.get(key);
					if (identity != null && addedKeys.contains(identity.key())) {
						String clause = PgSql.clause(PgSql.firstStatement(identity), "GENERATED", false);
						if (clause != null) {
							consumed.add(identity.key());
							columnExtras.put(key, new ColumnExtra(" " + clause, List.of()));
						}
						continue;
					}
					DumpEntry dflt = newByKey.get(DumpEntry.key("DEFAULT", n.schema(), n.name() + " " + col.name()));
					DumpEntry owned = ownedBy.get(key);
					if (dflt == null || owned == null || !addedKeys.contains(dflt.key()))
						continue;
					String expr = PgSql.clause(PgSql.firstStatement(dflt), "DEFAULT", true);
					if (expr == null)
						continue;
					List<DumpEntry> before = new ArrayList<>();
					QName seq = PgSql.ownedSequence(owned);
					DumpEntry seqEntry = seq == null ? null
							: newByKey.get(DumpEntry.key("SEQUENCE", seq.schema(), seq.name()));
					if (seqEntry != null && addedKeys.contains(seqEntry.key()) && seqEntry.position() > n.position()) {
						before.add(seqEntry);
						consumed.add(seqEntry.key());
					}
					consumed.add(dflt.key());
					columnExtras.put(key, new ColumnExtra(" DEFAULT " + expr, List.copyOf(before)));
				}
			}
		}

		/** The labels of an enum type as written ('a', 'b', ...), or null if the entry is not an enum. */
		private static List<String> enumLabels(DumpEntry e) throws DumpException {
			String st = PgSql.firstStatement(e);
			if (!e.kind().equals("TYPE") || st == null)
				return null;
			PgSql.Cursor c = new PgSql.Cursor(st);
			if (!c.words("CREATE", "TYPE") || c.qname(e.schema()) == null || !c.words("AS", "ENUM"))
				return null;
			List<String> labels = new ArrayList<>();
			for (Token t : c.tokens())
				if (t.kind() == PgLexer.Kind.STRING)
					labels.add(t.text());
			return labels;
		}

		/**
		 * For an enum that only gained values, the statements that add them in
		 * the right places; otherwise null.  IF NOT EXISTS lets the patch run
		 * again after a later statement fails.
		 */
		private static String enumSql(DumpEntry o, DumpEntry n) throws DumpException {
			List<String> old = enumLabels(o);
			List<String> now = enumLabels(n);
			if (old == null || now == null)
				return null;
			int k = 0;
			for (String label : now)
				if (k < old.size() && label.equals(old.get(k)))
					k++;
			if (k != old.size() || now.size() == old.size())
				return null;
			String type = PgSql.qualify(n.schema(), n.name());
			List<String> out = new ArrayList<>();
			Set<String> present = new HashSet<>(old);
			for (int i = 0; i < now.size(); i++) {
				String label = now.get(i);
				if (present.contains(label))
					continue;
				String where = "";
				if (i > 0)
					where = " AFTER " + now.get(i - 1);
				else if (!old.isEmpty())
					where = " BEFORE " + old.get(0);
				out.add("ALTER TYPE " + type + " ADD VALUE IF NOT EXISTS " + label + where + ";");
				present.add(label);
			}
			return String.join("\n", out);
		}

		/** The identifiers an entry's statements use, as raw values. */
		private static Set<String> identifiers(DumpEntry e) throws DumpException {
			Set<String> out = new HashSet<>();
			for (String st : e.statements())
				for (Token t : PgLexer.tokens(st))
					if (t.isIdent())
						out.add(PgSql.identValue(t));
			return out;
		}

		/**
		 * Unchanged objects that must be dropped and created again because
		 * PostgreSQL would otherwise refuse a change: objects that use a table,
		 * view or routine that is dropped or re-created, and views, rules,
		 * policies and triggers that use a column whose type changes.  Objects
		 * that use a re-created view are found in turn.  Use is judged by name,
		 * so an object may be re-created that did not need to be, which is safe.
		 * Returns pairs of {old entry, new entry}.
		 */
		private List<DumpEntry[]> usersToRecreate() throws DumpException {
			Deque<QName> used = new ArrayDeque<>();
			for (Change c : changes) {
				DumpEntry o = c.oldEntry();
				boolean dropped = c.type() == Change.Type.DROP || modes.get(c) == Mode.RECREATE;
				if (dropped && USED_KINDS.contains(o.kind())) {
					int paren = o.name().indexOf('(');
					used.add(new QName(o.schema(), paren < 0 ? o.name() : o.name().substring(0, paren)));
				}
			}
			List<String[]> columns = new ArrayList<>();
			for (Map.Entry<QName, TableDiff> e : tableDiffs.entrySet())
				for (ColumnChange cc : e.getValue().changed()) {
					ColumnDef oc = cc.oldColumn();
					ColumnDef nc = cc.newColumn();
					if (!Sql.same(oc.type(), nc.type()) || !Sql.same(oc.collation(), nc.collation())
							|| !Sql.same(oc.generated(), nc.generated()))
						columns.add(new String[] {e.getKey().name(), nc.name()});
				}

			Map<DumpEntry, Set<String>> candidates = new LinkedHashMap<>();
			for (Map.Entry<String, DumpEntry> e : oldByKey.entrySet()) {
				DumpEntry o = e.getValue();
				DumpEntry n = newByKey.get(e.getKey());
				if (DEPENDENT_KINDS.contains(o.kind()) && n != null && !changedKeys.contains(o.key())
						&& !removedRelations.contains(PgSql.owningTable(o)))
					candidates.put(o, identifiers(o));
			}
			List<DumpEntry[]> pairs = new ArrayList<>();
			Set<DumpEntry> chosen = new HashSet<>();
			for (Map.Entry<DumpEntry, Set<String>> c : candidates.entrySet())
				for (String[] col : columns)
					if (COLUMN_DEPENDENT_KINDS.contains(c.getKey().kind()) && c.getValue().contains(col[0])
							&& c.getValue().contains(col[1]) && chosen.add(c.getKey()))
						choose(c.getKey(), pairs, used);
			Set<QName> seen = new HashSet<>();
			while (!used.isEmpty()) {
				QName q = used.poll();
				if (!seen.add(q))
					continue;
				for (Map.Entry<DumpEntry, Set<String>> c : candidates.entrySet())
					if (c.getValue().contains(q.name()) && chosen.add(c.getKey()))
						choose(c.getKey(), pairs, used);
			}
			return pairs;
		}

		/** Adds an object to re-create, and if it is a view, to the things whose users are looked for. */
		private void choose(DumpEntry o, List<DumpEntry[]> pairs, Deque<QName> used) {
			pairs.add(new DumpEntry[] {o, newByKey.get(o.key())});
			if (RELATION_KINDS.contains(o.kind()))
				used.add(new QName(o.schema(), o.name()));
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

		/**
		 * For an entry named "table name" (a constraint, trigger and so on), the
		 * table part of the name, read from the statement because table names may
		 * contain spaces; otherwise null.
		 */
		private static String tablePart(DumpEntry e) throws DumpException {
			if (!TABLE_PART_KINDS.contains(e.kind()))
				return null;
			QName table = PgSql.owningTable(e);
			if (table != null && e.name().startsWith(table.name() + " "))
				return table.name();
			int sp = e.name().indexOf(' ');
			return sp > 0 ? e.name().substring(0, sp) : null;
		}

		/** An object name as pg_dump writes it in a comment's name: quoted, with any argument list kept. */
		private static String quotedName(String name) {
			int paren = name.indexOf('(');
			return paren < 0 ? PgSql.quoteIdent(name) : PgSql.quoteIdent(name.substring(0, paren)) + name.substring(paren);
		}

		/** The comments, security labels and grants that belong to an object. */
		private static List<DumpEntry> attachments(DumpEntry x, Dump dump) throws DumpException {
			List<DumpEntry> found = new ArrayList<>();
			if (ATTACHMENT_KINDS.contains(x.kind()))
				return found;
			Set<String> names = new HashSet<>();
			String columnPrefix = null;
			String onSuffix = null;
			String n = x.name();
			String table = tablePart(x);
			if (table != null && !x.kind().equals("DEFAULT")) {
				String word = x.kind().endsWith("CONSTRAINT") ? "CONSTRAINT" : x.kind();
				names.add(word + " " + PgSql.quoteIdent(n.substring(table.length() + 1)) + " ON "
						+ PgSql.quoteIdent(table));
			} else if (RELATION_KINDS.contains(x.kind())) {
				String q = PgSql.quoteIdent(n);
				names.add(x.kind() + " " + q);
				names.add("TABLE " + q);
				columnPrefix = "COLUMN " + q + ".";
				onSuffix = " ON " + q;
			} else if (table == null)
				names.add(x.kind() + " " + quotedName(n));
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

		private void markAttachments(DumpEntry x, Dump dump) throws DumpException {
			for (DumpEntry a : attachments(x, dump))
				handledAttachments.add(a.key());
		}

		/** True if the object goes away with a table, column, sequence or index that is itself dropped. */
		private boolean goesWithParent(DumpEntry o) throws DumpException {
			if (droppedColumnComments.contains(o.key()))
				return true;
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
		private static String inPlaceSql(DumpEntry n) throws DumpException {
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
					if (PgSql.isIdentity(n))
						return identitySql(st.get(0));
					String first = st.get(0);
					if (!first.startsWith("CREATE SEQUENCE ") || st.size() != 1)
						return null;
					return "ALTER SEQUENCE " + first.substring("CREATE SEQUENCE ".length());
				}
				default:
					return String.join("\n", st);
			}
		}

		/**
		 * Turns pg_dump's "ALTER TABLE t ALTER COLUMN c ADD GENERATED ... AS IDENTITY
		 * (options)" into the statement that changes an existing identity to match:
		 * SET GENERATED and SET for each option.  The sequence keeps its current
		 * value.  Returns null if the statement has another form.
		 */
		private static String identitySql(String st) throws DumpException {
			List<Token> t = PgLexer.tokens(st);
			int add = -1;
			for (int k = 0; k + 1 < t.size() && add < 0; k++)
				if (t.get(k).is("ADD") && t.get(k + 1).is("GENERATED"))
					add = k;
			if (add < 0)
				return null;
			int k = add + 2;
			String when;
			if (k < t.size() && t.get(k).is("ALWAYS")) {
				when = "ALWAYS";
				k++;
			} else if (k + 1 < t.size() && t.get(k).is("BY") && t.get(k + 1).is("DEFAULT")) {
				when = "BY DEFAULT";
				k += 2;
			} else
				return null;
			if (k + 1 >= t.size() || !t.get(k).is("AS") || !t.get(k + 1).is("IDENTITY"))
				return null;
			k += 2;
			StringBuilder sb = new StringBuilder(st.substring(0, t.get(add).start()) + "SET GENERATED " + when);
			if (k < t.size() && t.get(k).isPunct("(")) {
				int close = k;
				for (int depth = 0; close < t.size(); close++)
					if (t.get(close).isPunct("("))
						depth++;
					else if (t.get(close).isPunct(")") && --depth == 0)
						break;
				int start = k + 1;
				for (int j = k + 1; j <= close; j++) {
					boolean boundary = j == close || (j > start && t.get(j).isIdent()
							&& SEQUENCE_OPTION_WORDS.contains(t.get(j).text().toUpperCase(Locale.ROOT))
							&& !t.get(j - 1).is("NO"));
					if (!boundary)
						continue;
					if (j > start && !t.get(start).is("SEQUENCE"))
						sb.append("\n    SET ").append(st, t.get(start).start(), t.get(j - 1).end());
					start = j;
				}
			}
			return sb.append(';').toString();
		}

		private void create(DumpEntry n) throws DumpException {
			String warning = dataWarning(n);
			add(Phase.CREATE, n.position(), "-- Add " + label(n) + "\n" + (warning == null ? "" : warning + "\n")
					+ String.join("\n", n.statements()) + ownerSql(n));
		}

		/**
		 * For a constraint or unique index on a table that already exists, a
		 * WARNING that creating it checks the rows already there; otherwise null.
		 */
		private String dataWarning(DumpEntry n) throws DumpException {
			String norm = n.normalized();
			String what;
			switch (n.kind()) {
				case "CHECK CONSTRAINT" -> what = "fails if existing rows do not pass the check";
				case "FK CONSTRAINT" -> what = "fails if existing rows refer to rows that do not exist";
				case "CONSTRAINT" -> {
					if (norm.contains("PRIMARY KEY"))
						what = "fails if existing rows have duplicate or NULL values";
					else if (norm.contains("UNIQUE"))
						what = "fails if existing rows have duplicate values";
					else if (norm.contains("EXCLUDE"))
						what = "fails if existing rows conflict with each other";
					else
						what = "fails if existing rows do not satisfy it";
				}
				case "INDEX" -> {
					if (!PgSql.isUniqueIndex(n))
						return null;
					what = "fails if existing rows have duplicate values";
				}
				default -> {
					return null;
				}
			}
			if (norm.contains("NOT VALID"))
				return null;
			QName table = PgSql.owningTable(n);
			if (table == null || !oldByKey.containsKey(DumpEntry.key("TABLE", table.schema(), table.name()))
					|| !newByKey.containsKey(DumpEntry.key("TABLE", table.schema(), table.name())))
				return null;
			return "-- WARNING: this " + what + ".";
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

		private void changeInPlace(DumpEntry o, DumpEntry n) throws DumpException {
			if (n.kind().equals("TYPE"))
				add(Phase.VALUES, n.position(), "-- Change " + label(n) + "\n" + enumSql(o, n));
			else
				add(Phase.CREATE, n.position(), "-- Change " + label(n) + "\n" + inPlaceSql(n));
		}

		/** Drops an object and creates it again; checkData adds the WARNING of {@link #dataWarning}. */
		private void recreate(DumpEntry o, DumpEntry n, String why, boolean checkData) throws DumpException {
			String sql = dropSql(o);
			if (sql == null) {
				manual(o, n, "DBSync4 does not know how to drop it");
				return;
			}
			add(Phase.DROP, o.position(), "-- Drop " + label(o) + " (" + why + ")\n" + sql);
			StringBuilder text = new StringBuilder("-- Re-create " + label(n));
			if (n.kind().equals("FUNCTION") || n.kind().equals("PROCEDURE"))
				text.append("\n-- WARNING: its result type changed, so it is dropped and created again.  Views, indexes,"
						+ "\n-- defaults and the like that use it are re-created too, but the drop fails if another"
						+ "\n-- routine with a SQL-standard body or a generated column uses it.");
			else if (n.kind().equals("MATERIALIZED VIEW"))
				text.append("\n-- WARNING: it is created again without data; refresh it after the patch.");
			String warning = checkData ? dataWarning(n) : null;
			if (warning != null)
				text.append('\n').append(warning);
			text.append('\n').append(String.join("\n", n.statements())).append(ownerSql(n));
			recreatedKeys.add(n.key());
			// Dropping the object dropped its grants: give it the new ones with
			// --privileges, otherwise the old ones, so that privileges stay as they were.
			for (DumpEntry a : attachments(n, newDump))
				if (!a.kind().equals("ACL") || options.privileges())
					text.append('\n').append(String.join("\n", a.statements()));
			if (!options.privileges())
				for (DumpEntry a : attachments(o, oldDump))
					if (a.kind().equals("ACL"))
						text.append('\n').append(String.join("\n", a.statements()));
			add(Phase.CREATE, n.position(), text.toString());
		}

		private void manual(DumpEntry o, DumpEntry n, String reason) throws DumpException {
			add(Phase.CREATE, n.position(), "-- MANUAL: " + label(n) + " changed: " + reason + ".\n"
					+ commented("Old definition", o) + "\n" + commented("New definition", n));
		}

		/**
		 * Changes a table column by column.  New and changed columns are handled in
		 * the CREATE section, at the table's place; removed columns are dropped in
		 * the DESTRUCTIVE section.  On a partition, changes that its parent's change
		 * already makes (PostgreSQL makes them on the partitions too) are left out.
		 */
		private void changeTable(DumpEntry o, DumpEntry n, TableDiff d) throws DumpException {
			QName name = new QName(n.schema(), n.name());
			String table = name.sql();
			QName parent = partitionParents.get(name);
			TableDiff parentDiff = parent == null ? null : tableDiffs.get(parent);
			List<String> body = new ArrayList<>();
			if (parent == null)
				for (ColumnDef c : d.added())
					body.add(addColumn(name, c, d));
			for (ColumnChange cc : d.changed()) {
				ColumnDef oc = cc.oldColumn();
				ColumnDef nc = cc.newColumn();
				if (parent != null && (changesColumn(parentDiff, nc.name()) || !Sql.same(oc.type(), nc.type())
						|| !Sql.same(oc.collation(), nc.collation()) || !Sql.same(oc.generated(), nc.generated())))
					continue;
				body.addAll(changeColumn(table, oc, nc));
			}
			if (d.optionsChanged())
				body.add("-- MANUAL: the options of " + label(n) + " changed (such as UNLOGGED, INHERITS, PARTITION BY"
						+ " or WITH); change them by hand.\n" + commented("Old definition", o) + "\n"
						+ commented("New definition", n));
			Set<String> addedSlots = new HashSet<>();
			for (Sql x : d.extrasAdded()) {
				body.add(x.text());
				addedSlots.add(slot(x));
			}
			Set<String> droppedNames = new HashSet<>();
			for (ColumnDef c : d.dropped())
				droppedNames.add(c.name());
			for (Sql x : d.extrasRemoved()) {
				String column = PgSql.alteredColumn(x.text(), n.schema());
				if (addedSlots.contains(slot(x)) || (column != null && droppedNames.contains(column)))
					continue;
				body.add("-- MANUAL: the old dump has this statement and the new one does not; undo it by hand:\n"
						+ commentOut(x.text()));
			}
			if (!body.isEmpty())
				add(Phase.CREATE, n.position(), "-- Change " + label(n) + "\n" + String.join("\n", body));
			if (parent == null)
				for (ColumnDef c : d.dropped())
					add(Phase.DESTRUCTIVE, o.position(), "-- Drop COLUMN " + PgSql.quoteIdent(c.name()) + " from "
							+ label(o) + " (removed)\nALTER TABLE IF EXISTS " + table + " DROP COLUMN IF EXISTS "
							+ PgSql.quoteIdent(c.name()) + ";");
		}

		private static boolean changesColumn(TableDiff d, String column) {
			if (d == null)
				return false;
			for (ColumnDef c : d.added())
				if (c.name().equals(column))
					return true;
			for (ColumnChange c : d.changed())
				if (c.newColumn().name().equals(column))
					return true;
			return false;
		}

		/** For an extra table statement, what it sets: its text up to the word after SET. */
		private static String slot(Sql x) {
			String[] words = x.normalized().split(" ");
			for (int k = 0; k + 1 < words.length; k++)
				if (words[k].equalsIgnoreCase("SET"))
					return String.join(" ", Arrays.copyOf(words, k + 2));
			return x.normalized();
		}

		private String addColumn(QName name, ColumnDef c, TableDiff d) throws DumpException {
			String table = name.sql();
			String col = PgSql.quoteIdent(c.name());
			StringBuilder sb = new StringBuilder();
			ColumnExtra extra = columnExtras.get(columnKey(name, c.name()));
			if (extra != null)
				for (DumpEntry s : extra.before())
					sb.append("-- Add ").append(label(s)).append(", which the new column ").append(col)
							.append(" uses\n").append(String.join("\n", s.statements())).append(ownerSql(s)).append('\n');
			// A renamed column keeps its definition.
			List<String> renamed = new ArrayList<>();
			for (ColumnDef x : d.dropped())
				if (!x.differsFrom(c))
					renamed.add(PgSql.quoteIdent(x.name()));
			if (!renamed.isEmpty())
				sb.append("-- NOTE: if ").append(col).append(" is a renamed ").append(String.join(" or ", renamed))
						.append(", replace this statement with\n--     ALTER TABLE ").append(table)
						.append(" RENAME COLUMN ").append(renamed.get(0)).append(" TO ").append(col)
						.append(";\n-- and remove the DROP COLUMN of the old name in the DESTRUCTIVE section.\n");
			if (c.notNull() != null && c.defaultValue() == null && c.generated() == null && extra == null)
				sb.append("-- WARNING: ").append(col)
						.append(" is NOT NULL and has no default, so adding it fails if the table has rows.\n");
			sb.append("ALTER TABLE ").append(table).append(" ADD COLUMN ").append(col).append(' ')
					.append(c.definition().text()).append(extra == null ? "" : extra.clause()).append(';');
			return sb.toString();
		}

		/** The statements that change one column, with WARNING and MANUAL comments. */
		private static List<String> changeColumn(String table, ColumnDef oc, ColumnDef nc) throws DumpException {
			List<String> out = new ArrayList<>();
			String col = PgSql.quoteIdent(nc.name());
			String alter = "ALTER TABLE " + table + " ALTER COLUMN " + col;
			Sql og = oc.generated();
			Sql ng = nc.generated();
			if (!Sql.same(og, ng)) {
				if (og != null && ng != null && isStored(og) == isStored(ng)) {
					out.add("-- NOTE: SET EXPRESSION needs PostgreSQL 17 or later.");
					out.add(alter + " SET EXPRESSION AS " + PgSql.clause(ng.text(), "AS", true)
							.replaceFirst("\\s*(STORED|VIRTUAL)$", "") + ";");
				} else if (og != null && ng == null && isStored(og)) {
					out.add(alter + " DROP EXPRESSION;");
				} else {
					out.add("-- WARNING: " + col + " changes between a generated and an ordinary column, so it is"
							+ " dropped and added again.\n-- Its data is lost, and indexes, views and constraints"
							+ " that use it must be created again by hand.");
					out.add("ALTER TABLE " + table + " DROP COLUMN " + col + ";");
					out.add("ALTER TABLE " + table + " ADD COLUMN " + col + " " + nc.definition().text() + ";");
					return out;
				}
			}
			boolean defaultChanged = !Sql.same(oc.defaultValue(), nc.defaultValue());
			boolean defaultDropped = false;
			boolean typeChanged = !Sql.same(oc.type(), nc.type());
			boolean collationChanged = !Sql.same(oc.collation(), nc.collation());
			if (typeChanged || collationChanged) {
				if (defaultChanged && oc.defaultValue() != null) {
					out.add(alter + " DROP DEFAULT;");
					defaultDropped = true;
				}
				String sql = alter + " TYPE " + nc.type().text();
				if (nc.collation() != null)
					sql += " COLLATE " + nc.collation().text();
				else if (collationChanged)
					sql += " COLLATE pg_catalog.\"default\"";
				if (typeChanged) {
					sql += " USING " + col + "::" + nc.type().text();
					out.add("-- WARNING: " + col + " changes type from " + oc.type().text() + " to "
							+ nc.type().text() + ".\n-- This can rewrite the table, and fails if a value does not"
							+ " convert.");
				}
				out.add(sql + ";");
			}
			if (defaultChanged) {
				if (nc.defaultValue() != null)
					out.add(alter + " SET DEFAULT " + nc.defaultValue().text() + ";");
				else if (!defaultDropped)
					out.add(alter + " DROP DEFAULT;");
			}
			if (!Sql.same(oc.notNull(), nc.notNull())) {
				if (oc.notNull() != null)
					out.add(alter + " DROP NOT NULL;");
				if (nc.notNull() != null) {
					if (oc.notNull() == null)
						out.add("-- WARNING: setting NOT NULL on " + col + " fails if the column has NULL values.");
					out.add(notNullSql(table, alter, col, nc.notNull()));
				}
			}
			if (!Sql.same(oc.other(), nc.other()))
				out.add("-- MANUAL: " + col + " changed from \"" + text(oc.other()) + "\" to \"" + text(nc.other())
						+ "\"; change it by hand.");
			return out;
		}

		private static boolean isStored(Sql generated) {
			return generated.normalized().toUpperCase(Locale.ROOT).endsWith(" STORED");
		}

		private static String text(Sql s) {
			return s == null ? "" : s.text();
		}

		/**
		 * The statement that gives a column its not-null clause: SET NOT NULL for
		 * a plain NOT NULL, and ADD [CONSTRAINT name] NOT NULL column [NO INHERIT]
		 * for a named or NO INHERIT one (PostgreSQL 18).
		 */
		private static String notNullSql(String table, String alter, String col, Sql notNull) throws DumpException {
			if (notNull.normalized().equalsIgnoreCase("NOT NULL"))
				return alter + " SET NOT NULL;";
			List<Token> t = PgLexer.tokens(notNull.text());
			int nul = 0;
			while (nul < t.size() && !t.get(nul).is("NULL"))
				nul++;
			int cut = nul < t.size() ? t.get(nul).end() : notNull.text().length();
			return "ALTER TABLE " + table + " ADD " + notNull.text().substring(0, cut) + " " + col
					+ notNull.text().substring(cut) + ";";
		}

		private static String commentOut(String sql) {
			StringBuilder sb = new StringBuilder();
			for (String line : sql.split("\n", -1)) {
				if (sb.length() > 0)
					sb.append('\n');
				sb.append("--     ").append(line);
			}
			return sb.toString();
		}

		private static String commented(String title, DumpEntry e) {
			StringBuilder sb = new StringBuilder("-- " + title + ":");
			for (String st : e.statements())
				sb.append('\n').append(commentOut(st));
			return sb.toString();
		}

		private void add(Phase phase, int position, String text) {
			actions.add(new Action(phase, position, actions.size(), text));
		}

		void write(Options options, PrintStream out) {
			out.println("-- DBSync4 " + Version.VERSION + " patch");
			out.println("--   from: " + describe(oldDump));
			out.println("--   to:   " + describe(newDump));
			String warning = Dump.producerWarning(oldDump, newDump);
			if (warning != null)
				out.println("-- WARNING: " + warning + ".\n--   Differences between the versions show up as changes;"
						+ " run redump.sh on the older\n--   dump to dump it again with the current pg_dump.");
			if (privilegesSkipped)
				out.println("-- NOTE: privileges (GRANT and REVOKE) differ and are not changed;"
						+ " use --privileges to change them.");
			if (ownersSkipped)
				out.println("-- NOTE: owners are not changed, and new objects belong to the user who applies"
						+ " the patch;\n--   use --owners to set them.");
			if (actions.isEmpty()) {
				out.println();
				out.println("-- The schemas are the same.");
				return;
			}
			out.println("--");
			out.println("-- Review it, then apply it with: psql -v ON_ERROR_STOP=1 -f patch.sql");
			if (!newDump.settings().isEmpty())
				out.println();
			for (String setting : newDump.settings())
				out.println(setting);
			Comparator<Action> order = Comparator.comparing(Action::phase)
					.thenComparingInt(a -> a.phase() == Phase.CREATE ? a.position() : -a.position())
					.thenComparingInt(Action::order);
			List<Action> sorted = new ArrayList<>(actions);
			sorted.sort(order);
			Phase current = null;
			boolean begun = false;
			for (Action a : sorted) {
				if (a.phase() != current) {
					current = a.phase();
					if (options.transaction() && !begun && current != Phase.VALUES) {
						out.println();
						out.println("BEGIN;");
						begun = true;
					}
					out.println();
					out.println("-- ============================================================");
					out.println("-- " + current.title);
					out.println("-- ============================================================");
				}
				out.println();
				out.println(a.text());
			}
			if (begun) {
				out.println();
				out.println("COMMIT;");
			}
		}

		/**
		 * A readable name for an object, for the comments in the output, such as
		 * "INDEX public.author_idx", "CONSTRAINT book_pkey on public.book" or
		 * "COMMENT on COLUMN book.title in schema public".
		 */
		private static String label(DumpEntry e) throws DumpException {
			String kind = e.kind();
			String name = e.name();
			String where = e.schemaless() ? "" : " in schema " + e.schema();
			if (kind.equals("ACL"))
				return "privileges on " + name + where;
			if (kind.equals("DEFAULT ACL"))
				return name + where;
			if (ATTACHMENT_KINDS.contains(kind))
				return kind + " on " + name + (e.schemaless() ? "" : " in schema " + e.schema());
			String table = tablePart(e);
			if (table != null)
				return kind + " " + name.substring(table.length() + 1) + " on "
						+ (e.schemaless() ? "" : e.schema() + ".") + table;
			return kind + " " + (e.schemaless() ? name : e.schema() + "." + name);
		}

		private static String describe(Dump d) {
			return d.source() + (d.producer() == null ? "" : " (" + d.producer() + ")");
		}
	}
}
