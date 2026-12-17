package org.gbif.reprocess;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Runs the whole job against a local Iceberg catalog, with stub HTTP servers in place of the
 * geocode-ws and matching-ws sidecars serving the recorded responses in src/test/resources. Iceberg
 * is a V2 source, so filters are pushed down as on the cluster (Spark 3.5.1 fails some pushed
 * filters with an assertion error in PushablePredicate, SPARK-47463).
 */
class ReprocessJobTest {
  private static SparkSession spark;
  private static HttpServer geocodeWs;
  private static HttpServer matchingWs;
  private static final AtomicInteger GEOCODE_CALLS = new AtomicInteger();
  private static final AtomicInteger MATCH_CALLS = new AtomicInteger();

  @BeforeAll
  static void start() throws Exception {
    geocodeWs =
        stub(
            "/geocode/reverse",
            q -> {
              GEOCODE_CALLS.incrementAndGet();
              if ("50".equals(q.get("lat")) && "0".equals(q.get("lng"))) return fixture("uk.json");
              if ("55.68".equals(q.get("lat"))) return fixture("dk.json");
              return fixture("ocean.json");
            });
    matchingWs =
        stub(
            "/v2/species/match",
            q -> {
              if (q.isEmpty()) return "{}"; // metadata
              MATCH_CALLS.incrementAndGet();
              return "Felis concolor".equals(q.get("scientificName"))
                  ? fixture("match-synonym.json")
                  : fixture("match-none.json");
            });

    Path warehouse = Files.createTempDirectory("spark-reprocess-test");
    spark =
        SparkSession.builder()
            .master("local[2]")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.local.type", "hadoop")
            .config("spark.sql.catalog.local.warehouse", warehouse.toUri().toString())
            .getOrCreate();
    spark.sql(
        "CREATE TABLE local.db.occurrence (gbifid BIGINT, datasetkey STRING,"
            + " v_decimallatitude STRING, V_DecimalLongitude STRING, v_country STRING,"
            + " v_kingdom STRING, v_scientificname STRING) USING iceberg");
    spark.sql(
        "INSERT INTO local.db.occurrence VALUES"
            + " (1, 'd1', '50', '0', 'uk', 'Animalia', 'Felis concolor'),"
            + " (2, 'd1', ' 50 ', '0', 'uk', 'Animalia', ' Felis concolor'),"
            + " (3, 'd1', '50', '0', ' ', null, 'Nonsense name'),"
            + " (4, 'd2', '55.68', '12.57', 'DK', null, null),"
            + " (5, 'd2', '91', '0', 'DK', 'Plantae', null),"
            + " (6, 'd2', 'NaN', '0', 'DK', null, ''),"
            + " (7, 'd2', null, null, null, null, null),"
            + " (8, 'd2', '-90', '180', null, 'Animalia', 'Felis concolor')");
  }

  @AfterAll
  static void stop() {
    if (spark != null) spark.stop();
    if (geocodeWs != null) geocodeWs.stop(0);
    if (matchingWs != null) matchingWs.stop(0);
  }

  private static ReprocessConfig config(String... steps) {
    return ReprocessConfig.parse(
        new String[] {
          "--source-table", "local.db.occurrence",
          "--target-table", "local.db.processed",
          "--steps", steps.length == 0 ? "geocode,taxonomy,join" : String.join(",", steps),
          "--keep-columns", "datasetkey",
          "--geocode-table", "local.db.geocode",
          "--geocoder-version", "geocode-test",
          "--geocode-service-url", "http://localhost:" + geocodeWs.getAddress().getPort(),
          "--geocode-partitions", "2",
          "--taxonomy-table", "local.db.taxonomy",
          "--matcher-version", "xcol-test",
          "--taxonomy-service-url", "http://localhost:" + matchingWs.getAddress().getPort(),
          "--taxonomy-partitions", "2",
          "--service-timeout-minutes", "1"
        });
  }

  @Test
  void reprocessesEveryRecordAndRerunsIncrementally() throws Exception {
    ReprocessJob.run(spark, config());

    // Distinct lookups only: 4 valid coordinate/country values (50,0,uk; 50,0,null; 55.68,12.57,DK;
    // -90,180,null) and 3 non-empty classifications
    assertEquals(4, spark.table("local.db.geocode").count());
    assertEquals(3, spark.table("local.db.taxonomy").count());

    Map<Long, Row> byId = new HashMap<>();
    List<Row> rows = spark.table("local.db.processed").orderBy("gbifid").collectAsList();
    rows.forEach(r -> byId.put(r.getLong(r.fieldIndex("gbifid")), r));
    assertEquals(8, rows.size(), "one row per record");
    assertEquals(
        List.of(
            "gbifid",
            "datasetkey",
            "geocodeKey",
            "classificationKey",
            "geocode",
            "taxonomy",
            "processedTs"),
        List.of(spark.table("local.db.processed").columns()));

    // Records 1 and 2 differ only in whitespace: same keys and results
    Row r1 = byId.get(1L);
    Row r2 = byId.get(2L);
    assertEquals("d1", r1.getAs("datasetkey"));
    assertEquals(r1.<String>getAs("geocodeKey"), r2.getAs("geocodeKey"));
    assertEquals(r1.<String>getAs("classificationKey"), r2.getAs("classificationKey"));
    Row geo1 = r1.getAs("geocode");
    assertEquals("FR", geo1.getAs("countryCode"));
    assertEquals("English Channel", geo1.getAs("iho"));
    assertEquals(50.0, geo1.<Double>getAs("decimalLatitude"));
    assertEquals("geocode-test", geo1.getAs("geocoderVersion"));
    Row tax1 = r1.getAs("taxonomy");
    assertEquals("4QHKG", tax1.getAs("acceptedUsageKey"));
    assertEquals("Felidae", tax1.getAs("family"));
    assertEquals("xcol-test", tax1.getAs("matcherVersion"));

    // A blank country is a different lookup from "uk"; an unmatched name still has its result
    Row r3 = byId.get(3L);
    assertNotNull(r3.getAs("geocode"));
    assertEquals("NONE", r3.<Row>getAs("taxonomy").getAs("matchType"));
    assertEquals(
        "DK",
        byId.get(4L)
            .<Row>getAs("geocode")
            .<scala.collection.Seq<String>>getAs("countryCodes")
            .head());

    // Out of range, NaN or missing coordinates: no key and no geocode, but the record is kept
    for (long id : new long[] {5, 6, 7}) {
      assertNull(byId.get(id).getAs("geocodeKey"), "record " + id);
      assertNull(byId.get(id).getAs("geocode"), "record " + id);
    }
    assertNotNull(byId.get(5L).getAs("taxonomy"));
    // No classification values at all: no key and no taxonomy
    for (long id : new long[] {4, 6, 7}) {
      assertNull(byId.get(id).getAs("classificationKey"), "record " + id);
      assertNull(byId.get(id).getAs("taxonomy"), "record " + id);
    }
    assertNotNull(byId.get(8L).getAs("geocode"));

    // A rerun looks nothing up again and rewrites the same records
    int geocodeCalls = GEOCODE_CALLS.get();
    int matchCalls = MATCH_CALLS.get();
    ReprocessJob.run(spark, config());
    assertEquals(geocodeCalls, GEOCODE_CALLS.get());
    assertEquals(matchCalls, MATCH_CALLS.get());
    assertEquals(4, spark.table("local.db.geocode").count());
    assertEquals(8, spark.table("local.db.processed").count());

    // The join alone, from the existing lookup tables
    ReprocessJob.run(spark, config("join"));
    assertEquals(8, spark.table("local.db.processed").count());
  }

  private static String fixture(String name) {
    try (InputStream in = ReprocessJobTest.class.getResourceAsStream("/" + name)) {
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }

  /** A JSON server answering every request under {@code path} from its query parameters. */
  private static HttpServer stub(String path, Function<Map<String, String>, String> answer)
      throws IOException {
    HttpServer s = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    s.createContext(
        path,
        (HttpExchange ex) -> {
          Map<String, String> q = new HashMap<>();
          String raw = ex.getRequestURI().getRawQuery();
          if (raw != null) {
            for (String kv : raw.split("&")) {
              String[] p = kv.split("=", 2);
              q.put(
                  URLDecoder.decode(p[0], StandardCharsets.UTF_8),
                  p.length > 1 ? URLDecoder.decode(p[1], StandardCharsets.UTF_8) : "");
            }
          }
          byte[] body = answer.apply(q).getBytes(StandardCharsets.UTF_8);
          ex.getResponseHeaders().add("Content-Type", "application/json");
          ex.sendResponseHeaders(200, body.length);
          try (OutputStream out = ex.getResponseBody()) {
            out.write(body);
          }
        });
    s.setExecutor(java.util.concurrent.Executors.newFixedThreadPool(4));
    s.start();
    return s;
  }
}
