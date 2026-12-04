package dbsync;

import java.io.PrintStream;
import java.util.List;

/** Writes the patch script that turns the old dump's schema into the new one's. */
public interface ScriptWriter {

	/**
	 * @param oldDump the schema to change
	 * @param newDump the schema to change it into
	 * @param changes the differences, from {@link Differ#diff}
	 * @param options choices from the command line
	 * @param out     where to write the script
	 */
	void write(Dump oldDump, Dump newDump, List<Change> changes, Options options, PrintStream out);
}
