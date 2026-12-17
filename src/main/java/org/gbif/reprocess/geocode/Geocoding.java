package org.gbif.reprocess.geocode;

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
import org.apache.spark.sql.types.DataTypes;
import org.gbif.reprocess.Lookup;
import org.gbif.reprocess.ReprocessConfig;
import org.gbif.reprocess.SourceColumns;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The geocode lookup: distinct verbatim (decimalLatitude, decimalLongitude, country), reverse
 * geocoded by the geocode-ws sidecar. The table is compatible with spark-geocode's.
 */
public final class Geocoding {
  private static final Logger LOG = LoggerFactory.getLogger(Geocoding.class);

  public static final String KEY = "geocodeKey";
  static final String VERSION = "geocoderVersion";

  private Geocoding() {}

  public static Lookup lookup(ReprocessConfig cfg) {
    return new Lookup(
        "geocode",
        cfg.geocodeTable,
        KEY,
        VERSION,
        cfg.geocoderVersion,
        GeocodeResult.SCHEMA,
        cfg.geocodePartitions);
  }

  public static long run(SparkSession spark, ReprocessConfig cfg) throws Exception {
    Dataset<Row> source = spark.table(cfg.sourceTable);
    return lookup(cfg)
        .run(
            spark,
            coordinates(source, cfg.columnPrefix),
            cfg.limit,
            (MapPartitionsFunction<Row, Row>) rows -> GeocodeRunner.runPartition(rows, cfg));
  }

  /**
   * This version's geocodes as (geocodeKey, geocode), for joining to the records: geocode is a
   * struct of the lookup table's columns, without the verbatim inputs, the full response
   * (locations, which stays in the lookup table) and runTs.
   */
  public static Dataset<Row> results(SparkSession spark, ReprocessConfig cfg) {
    Set<String> skip = new HashSet<>(Set.of("locations", "runTs"));
    GeocodeTerms.TERMS.forEach(t -> skip.add(GeocodeTerms.targetColumn(t)));
    return lookup(cfg).asStruct(spark, "geocode", skip);
  }

  /**
   * The distinct verbatim coordinates and countries of the source, keyed and with the parsed
   * coordinates: geocodeKey, the verbatim columns, decimalLatitude, decimalLongitude. Only
   * coordinates that parse as numbers in range are included.
   */
  static Dataset<Row> coordinates(Dataset<Row> source, String prefix) {
    List<Column> select = new ArrayList<>(verbatimColumns(source, prefix));
    select.add(parsed(source, prefix, GeocodeTerms.DECIMAL_LATITUDE).as("decimalLatitude"));
    select.add(parsed(source, prefix, GeocodeTerms.DECIMAL_LONGITUDE).as("decimalLongitude"));

    // Blank values are treated as missing, so " 12.5" and "12.5" are one lookup.
    //
    // The doubles are parsed from the raw columns, not from the nullif(...) verbatim columns: the
    // optimizer pushes a comparison into nullif's If, and Spark 3.5.1 then fails to push the
    // resulting boolean If down to Iceberg (assertion error in PushablePredicate, SPARK-47463).
    // A blank string casts to null anyway.
    Dataset<Row> distinct =
        source
            .select(select.toArray(new Column[0]))
            .where(inRange(col("decimalLatitude"), col("decimalLongitude")))
            .distinct();

    List<Column> named = new ArrayList<>();
    for (String term : GeocodeTerms.TERMS) {
      named.add(col(GeocodeTerms.targetColumn(term)));
    }
    List<Column> keyed = new ArrayList<>();
    keyed.add(SourceColumns.key(named).as(KEY));
    keyed.addAll(named);
    keyed.add(col("decimalLatitude"));
    keyed.add(col("decimalLongitude"));
    return distinct.select(keyed.toArray(new Column[0]));
  }

  /**
   * The geocodeKey of each source row, as in {@link #coordinates}; null when the coordinates would
   * not have been looked up.
   */
  public static Column key(Dataset<Row> source, String prefix) {
    Column lat = parsed(source, prefix, GeocodeTerms.DECIMAL_LATITUDE);
    Column lng = parsed(source, prefix, GeocodeTerms.DECIMAL_LONGITUDE);
    return when(inRange(lat, lng), SourceColumns.key(verbatimColumns(source, prefix)));
  }

  // Nulls fail; NaN sorts above every number in Spark, so it fails the upper bounds
  private static Column inRange(Column lat, Column lng) {
    return lat.between(-90, 90).and(lng.between(-180, 180));
  }

  /** One verbatim column per term, named as in the lookup table. A missing country is null. */
  static List<Column> verbatimColumns(Dataset<Row> source, String prefix) {
    List<Column> out = new ArrayList<>();
    for (String term : GeocodeTerms.TERMS) {
      out.add(
          SourceColumns.verbatim(
              sourceColumn(source, prefix, term), GeocodeTerms.targetColumn(term)));
    }
    return out;
  }

  /** A coordinate term parsed as a double: null when blank or not a number. */
  private static Column parsed(Dataset<Row> source, String prefix, String term) {
    return SourceColumns.trimmed(sourceColumn(source, prefix, term)).cast(DataTypes.DoubleType);
  }

  /** Latitude and longitude are required; null for a missing country. */
  private static String sourceColumn(Dataset<Row> source, String prefix, String term) {
    String wanted = GeocodeTerms.column(prefix, term);
    if (!GeocodeTerms.COUNTRY.equals(term)) return SourceColumns.require(source, wanted);
    String c = SourceColumns.find(source, wanted);
    if (c == null) LOG.warn("Source has no column {}; it is treated as null", wanted);
    return c;
  }
}
