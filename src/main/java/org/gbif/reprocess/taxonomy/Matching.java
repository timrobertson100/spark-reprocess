package org.gbif.reprocess.taxonomy;

import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.when;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.spark.api.java.function.MapPartitionsFunction;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.gbif.reprocess.Lookup;
import org.gbif.reprocess.ReprocessConfig;
import org.gbif.reprocess.SourceColumns;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The taxonomy lookup: distinct verbatim classifications (kingdom ... scientificName), matched by
 * the matching-ws sidecar. The table is compatible with spark-taxonomy's.
 */
public final class Matching {
  private static final Logger LOG = LoggerFactory.getLogger(Matching.class);

  public static final String KEY = "classificationKey";
  static final String VERSION = "matcherVersion";

  private Matching() {}

  public static Lookup lookup(ReprocessConfig cfg) {
    return new Lookup(
        "taxonomy",
        cfg.taxonomyTable,
        KEY,
        VERSION,
        cfg.matcherVersion,
        MatchResult.SCHEMA,
        cfg.taxonomyPartitions);
  }

  public static long run(SparkSession spark, ReprocessConfig cfg) throws Exception {
    Dataset<Row> source = spark.table(cfg.sourceTable);
    return lookup(cfg)
        .run(
            spark,
            classifications(source, cfg.columnPrefix),
            cfg.limit,
            (MapPartitionsFunction<Row, Row>) rows -> MatchRunner.runPartition(rows, cfg));
  }

  /**
   * This version's matches as (classificationKey, taxonomy), for joining to the records: taxonomy
   * is a struct of the lookup table's columns, without the verbatim inputs, the full classification
   * (which stays in the lookup table) and runTs.
   */
  public static Dataset<Row> results(SparkSession spark, ReprocessConfig cfg) {
    Set<String> skip = new HashSet<>(Set.of("classification", "runTs"));
    TaxonomyTerms.TERMS.forEach(t -> skip.add(TaxonomyTerms.targetColumn(t)));
    return lookup(cfg).asStruct(spark, "taxonomy", skip);
  }

  /**
   * The distinct verbatim classifications of the source, keyed: classificationKey and the verbatim
   * columns. Rows with no values at all are left out.
   */
  static Dataset<Row> classifications(Dataset<Row> source, String prefix) {
    List<Column> named = new ArrayList<>();
    for (String term : TaxonomyTerms.TERMS) {
      named.add(col(TaxonomyTerms.targetColumn(term)));
    }
    Dataset<Row> distinct =
        source
            .select(verbatimColumns(source, prefix).toArray(new Column[0]))
            .where(anyNotNull(named))
            .distinct();
    List<Column> keyed = new ArrayList<>();
    keyed.add(SourceColumns.key(named).as(KEY));
    keyed.addAll(named);
    return distinct.select(keyed.toArray(new Column[0]));
  }

  /**
   * The classificationKey of each source row, as in {@link #classifications}; null when the row has
   * no values.
   */
  public static Column key(Dataset<Row> source, String prefix) {
    List<Column> verbatim = verbatimColumns(source, prefix);
    return when(anyNotNull(verbatim), SourceColumns.key(verbatim));
  }

  private static Column anyNotNull(List<Column> cols) {
    return coalesce(cols.toArray(new Column[0])).isNotNull();
  }

  /**
   * One verbatim column per term, named as in the lookup table. A term with no source column is
   * null, with a warning; at least one must exist.
   */
  static List<Column> verbatimColumns(Dataset<Row> source, String prefix) {
    List<Column> out = new ArrayList<>();
    List<String> missing = new ArrayList<>();
    for (String term : TaxonomyTerms.TERMS) {
      String wanted = TaxonomyTerms.column(prefix, term);
      String sourceName = SourceColumns.find(source, wanted);
      if (sourceName == null) missing.add(wanted);
      out.add(SourceColumns.verbatim(sourceName, TaxonomyTerms.targetColumn(term)));
    }
    if (missing.size() == TaxonomyTerms.TERMS.size()) {
      throw new IllegalArgumentException(
          "No verbatim classification columns with prefix '" + prefix + "' in the source table");
    }
    if (!missing.isEmpty()) {
      LOG.warn("Source has no column for {}; they are sent as missing", missing);
    }
    return out;
  }
}
