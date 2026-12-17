package org.gbif.reprocess;

import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.concat;
import static org.apache.spark.sql.functions.lit;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.gbif.reprocess.geocode.Geocoding;
import org.gbif.reprocess.taxonomy.Matching;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reprocesses the geography and taxonomy of every record of an occurrence table.
 *
 * <ol>
 *   <li><b>geocode</b> and <b>taxonomy</b>, concurrently: bring the two lookup tables up to date.
 *       Each reduces the source to its distinct verbatim inputs (coordinates and country; the
 *       classification), skips those already in the table with this version and looks the rest up
 *       in the executor's sidecar (geocode-ws, matching-ws). The tables are persistent caches,
 *       compatible with spark-geocode's and spark-taxonomy's, so a rerun only looks up new values.
 *   <li><b>join</b>: computes the same keys for every source record and joins the two lookups back,
 *       writing (replacing) the target table: one row per record.
 * </ol>
 *
 * See {@link ReprocessConfig} and the README for the arguments.
 */
public final class ReprocessJob {
  private static final Logger LOG = LoggerFactory.getLogger(ReprocessJob.class);

  private ReprocessJob() {}

  public static void main(String[] args) throws Exception {
    ReprocessConfig cfg = ReprocessConfig.parse(args);
    LOG.info("Starting with {}", cfg);
    SparkSession spark = SparkSession.builder().appName("spark-reprocess").getOrCreate();
    try {
      run(spark, cfg);
    } finally {
      spark.stop();
    }
  }

  static void run(SparkSession spark, ReprocessConfig cfg) throws Exception {
    // With 18 aliased verbatim columns, the not-all-null filter (coalesce(...) IS NOT NULL) makes
    // the optimizer's constraint inference grow combinatorially: the driver spins in planning for
    // many minutes and no tasks start (seen in spark-taxonomy). It adds nothing to these plans.
    spark.conf().set("spark.sql.constraintPropagation.enabled", "false");

    Map<String, Callable<Long>> lookups = new LinkedHashMap<>();
    if (cfg.runs(ReprocessConfig.Step.GEOCODE)) {
      lookups.put("geocode", () -> Geocoding.run(spark, cfg));
    }
    if (cfg.runs(ReprocessConfig.Step.TAXONOMY)) {
      lookups.put("taxonomy", () -> Matching.run(spark, cfg));
    }
    runConcurrently(spark, lookups);

    if (cfg.runs(ReprocessConfig.Step.JOIN)) {
      Geocoding.lookup(cfg).createTable(spark);
      Matching.lookup(cfg).createTable(spark);
      join(spark, cfg)
          .writeTo(cfg.targetTable)
          .using("iceberg")
          .tableProperty("write.format.default", "parquet")
          .createOrReplace();
      LOG.info("Done: wrote {}", cfg.targetTable);
    }
  }

  /**
   * Runs the lookups at the same time, each in its own scheduler pool, so both sidecars are busy at
   * once (spark.scheduler.mode=FAIR shares the executors' task slots between them). If one fails,
   * the other is cancelled.
   */
  private static void runConcurrently(SparkSession spark, Map<String, Callable<Long>> lookups)
      throws Exception {
    if (lookups.isEmpty()) return;
    ExecutorService threads = Executors.newFixedThreadPool(lookups.size());
    try {
      ExecutorCompletionService<Long> done = new ExecutorCompletionService<>(threads);
      lookups.forEach(
          (name, lookup) ->
              done.submit(
                  () -> {
                    spark.sparkContext().setLocalProperty("spark.scheduler.pool", name);
                    spark.sparkContext().setJobGroup(name, name + " lookup", true);
                    return lookup.call();
                  }));
      for (int i = 0; i < lookups.size(); i++) {
        try {
          done.take().get();
        } catch (ExecutionException e) {
          LOG.error("A lookup failed; cancelling the others", e.getCause());
          lookups.keySet().forEach(g -> spark.sparkContext().cancelJobGroup(g));
          throw e.getCause() instanceof Exception ? (Exception) e.getCause() : e;
        }
      }
    } finally {
      threads.shutdownNow();
    }
  }

  /**
   * One row per source record: the id and kept columns, the two keys, and the lookup results as the
   * structs {@code geocode} and {@code taxonomy} (null when the record has nothing to look up, or
   * it was not looked up with these versions).
   */
  static Dataset<Row> join(SparkSession spark, ReprocessConfig cfg) {
    Dataset<Row> source = spark.table(cfg.sourceTable);
    String id = SourceColumns.require(source, cfg.idColumn);

    List<Column> select = new ArrayList<>();
    List<String> out = new ArrayList<>();
    select.add(SourceColumns.column(id));
    out.add(id);
    for (String keep : cfg.keepColumns) {
      String c = SourceColumns.require(source, keep);
      if (!out.contains(c)) {
        select.add(SourceColumns.column(c));
        out.add(c);
      }
    }
    select.add(Geocoding.key(source, cfg.columnPrefix).as(Geocoding.KEY));
    select.add(Matching.key(source, cfg.columnPrefix).as(Matching.KEY));
    Dataset<Row> records = source.select(select.toArray(new Column[0]));

    Dataset<Row> geocodes = Geocoding.results(spark, cfg);
    Dataset<Row> taxa = Matching.results(spark, cfg);

    Dataset<Row> joined =
        leftJoin(leftJoin(records, geocodes, Geocoding.KEY, id), taxa, Matching.KEY, id);

    List<Column> result = new ArrayList<>();
    out.forEach(c -> result.add(SourceColumns.column(c)));
    result.add(col(Geocoding.KEY));
    result.add(col(Matching.KEY));
    result.add(col("geocode"));
    result.add(col("taxonomy"));
    result.add(lit(cfg.runTs).as("processedTs"));
    return joined.select(result.toArray(new Column[0]));
  }

  /**
   * Left join on a key that is null for records with nothing to look up. A null key would put all
   * of those records in one join partition (records without coordinates are a large share), so it
   * is replaced for the join by a value no lookup has: "~" + the record id.
   */
  private static Dataset<Row> leftJoin(
      Dataset<Row> records, Dataset<Row> results, String key, String id) {
    Column joinKey = coalesce(col(key), concat(lit("~"), col("`" + id + "`").cast("string")));
    Dataset<Row> keyed = results.withColumnRenamed(key, "_" + key);
    return records.join(keyed, joinKey.equalTo(keyed.col("_" + key)), "left").drop("_" + key);
  }
}
