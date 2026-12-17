package org.gbif.reprocess;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.struct;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import org.apache.spark.api.java.function.MapPartitionsFunction;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.storage.StorageLevel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Brings a lookup table up to date: the distinct keyed inputs not yet looked up with this version
 * are sent to a sidecar and the results appended. The table is a persistent cache, so a rerun only
 * looks up what is new.
 */
public final class Lookup {
  private static final Logger LOG = LoggerFactory.getLogger(Lookup.class);

  final String name;
  final String table;
  final String keyColumn;
  final String versionColumn;
  final String version;
  final StructType schema;
  final int partitions;

  public Lookup(
      String name,
      String table,
      String keyColumn,
      String versionColumn,
      String version,
      StructType schema,
      int partitions) {
    this.name = name;
    this.table = table;
    this.keyColumn = keyColumn;
    this.versionColumn = versionColumn;
    this.version = version;
    this.schema = schema;
    this.partitions = partitions;
  }

  public void createTable(SparkSession spark) {
    spark.sql(
        String.format(
            "CREATE TABLE IF NOT EXISTS %s (%s) USING iceberg PARTITIONED BY (%s)"
                + " TBLPROPERTIES ('write.format.default'='parquet')",
            table, schema.toDDL(), versionColumn));
  }

  /** This version's rows of the table. */
  public Dataset<Row> results(SparkSession spark) {
    return spark.table(table).where(col(versionColumn).equalTo(version));
  }

  /**
   * This version's results as (key, struct of the other columns except {@code skip}), one row per
   * key. Duplicate keys (e.g. from concurrent runs appending the same value) would duplicate
   * records in a join, so they are dropped.
   */
  public Dataset<Row> asStruct(SparkSession spark, String structName, Collection<String> skip) {
    List<Column> fields = new ArrayList<>();
    for (StructField f : schema.fields()) {
      if (!f.name().equals(keyColumn) && !skip.contains(f.name())) fields.add(col(f.name()));
    }
    return results(spark)
        .dropDuplicates(keyColumn)
        .select(col(keyColumn), struct(fields.toArray(new Column[0])).as(structName));
  }

  /**
   * Looks up the inputs (distinct, keyed by {@link #keyColumn}) missing from the table and appends
   * the results; returns how many were looked up.
   */
  public long run(
      SparkSession spark,
      Dataset<Row> inputs,
      long limit,
      MapPartitionsFunction<Row, Row> lookupPartition)
      throws Exception {
    createTable(spark);
    Dataset<Row> done = results(spark).select(keyColumn).distinct();
    Dataset<Row> todo =
        inputs.join(done, inputs.col(keyColumn).equalTo(done.col(keyColumn)), "left_anti");
    if (limit > 0) {
      todo = todo.limit((int) Math.min(limit, Integer.MAX_VALUE));
    }

    // Persisted so the source is scanned once: for the count and for the lookups
    todo = todo.repartition(partitions).persist(StorageLevel.MEMORY_AND_DISK());
    try {
      long n = todo.count();
      LOG.info("{}: {} new keys to look up with {}", name, n, version);
      if (n > 0) {
        todo.mapPartitions(lookupPartition, Encoders.row(schema)).writeTo(table).append();
        LOG.info("{}: appended {} rows to {}", name, n, table);
      }
      return n;
    } finally {
      todo.unpersist();
    }
  }
}
