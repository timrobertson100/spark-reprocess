package org.gbif.reprocess;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.nullif;
import static org.apache.spark.sql.functions.sha2;
import static org.apache.spark.sql.functions.struct;
import static org.apache.spark.sql.functions.to_json;
import static org.apache.spark.sql.functions.trim;

import java.util.Arrays;
import java.util.List;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataTypes;

/** Reading columns of the source table. */
public final class SourceColumns {

  private SourceColumns() {}

  /** The source column with this name, matched case-insensitively as Spark resolves names. */
  public static String find(Dataset<Row> source, String name) {
    for (String c : source.columns()) {
      if (c.equalsIgnoreCase(name)) return c;
    }
    return null;
  }

  public static String require(Dataset<Row> source, String name) {
    String c = find(source, name);
    if (c == null) {
      throw new IllegalArgumentException(
          "Source table has no column " + name + "; it has " + Arrays.toString(source.columns()));
    }
    return c;
  }

  public static Column column(String sourceName) {
    return col("`" + sourceName + "`");
  }

  public static Column trimmed(String sourceName) {
    return trim(column(sourceName).cast(DataTypes.StringType));
  }

  /** A verbatim value named {@code target}: trimmed, blank as null; null if there is no column. */
  public static Column verbatim(String sourceName, String target) {
    if (sourceName == null) return lit(null).cast(DataTypes.StringType).as(target);
    return nullif(trimmed(sourceName), lit("")).as(target);
  }

  /**
   * The key of a set of named verbatim values: a SHA-256 of their JSON. to_json leaves out nulls,
   * so the encoding is unambiguous. The lookup tables and the join compute keys with this, from
   * columns named alike, so they agree.
   */
  public static Column key(List<Column> namedVerbatim) {
    return sha2(to_json(struct(namedVerbatim.toArray(new Column[0]))), 256);
  }
}
