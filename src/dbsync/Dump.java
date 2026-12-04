package dbsync;

import java.util.List;

/**
 * A schema dump read from a file.
 *
 * @param source   the file it was read from, as given on the command line
 * @param producer the program and version that wrote it (such as "pg_dump version 18.6"),
 *                 or null if the dump does not say
 * @param settings session settings from the dump (SET statements and the like), in order,
 *                 without repeats; a patch starts with the new dump's settings
 * @param entries  the objects in the dump, in the order they appear
 */
public record Dump(String source, String producer, List<String> settings, List<DumpEntry> entries) {
}
