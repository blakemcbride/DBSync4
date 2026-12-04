package dbsync;

import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

/** Reads a schema dump file into a {@link Dump}. */
public interface DumpReader {

	/**
	 * The character set used to read dumps and write patches.  ISO-8859-1 maps
	 * every byte to one character and back, so text in any encoding passes
	 * through unchanged, even text that is not valid in the dump's own encoding.
	 */
	Charset CHARSET = StandardCharsets.ISO_8859_1;

	Dump read(Path file) throws IOException, DumpException;
}
