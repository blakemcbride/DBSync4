package dbsync;

import java.util.List;

/**
 * A table, as far as the diff needs to know it.  Constraints that the dump
 * writes inside the table definition are not part of it: the reader turns them
 * into entries of their own.
 *
 * @param columns the columns, in dump order
 * @param options everything else in the table definition, such as storage
 *                parameters, inheritance and partitioning, as one piece
 * @param extras  further statements that the dump writes with the table, such as
 *                per-column storage settings
 */
public record TableDef(List<ColumnDef> columns, Sql options, List<Sql> extras) {
}
