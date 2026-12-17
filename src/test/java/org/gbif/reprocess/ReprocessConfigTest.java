package org.gbif.reprocess;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import org.junit.jupiter.api.Test;

class ReprocessConfigTest {

  private static String[] args(String... extra) {
    List<String> a =
        new ArrayList<>(
            List.of(
                "--source-table", "iceberg.test.occurrence",
                "--geocode-table", "iceberg.test.geocode",
                "--geocoder-version", "geocode-2.0.7",
                "--taxonomy-table", "iceberg.test.taxonomy",
                "--matcher-version", "xcol-1"));
    a.addAll(Arrays.asList(extra));
    return a.toArray(new String[0]);
  }

  @Test
  void defaults() {
    ReprocessConfig c = ReprocessConfig.parse(args("--target-table", "iceberg.test.processed"));
    assertEquals("iceberg.test.processed", c.targetTable);
    assertEquals(EnumSet.allOf(ReprocessConfig.Step.class), c.steps);
    assertEquals("v_", c.columnPrefix);
    assertEquals("gbifid", c.idColumn);
    assertEquals(List.of(), c.keepColumns);
    assertEquals(List.of(), c.geocodeLayers);
    assertEquals("http://localhost:8080", c.geocodeServiceUrl);
    assertEquals("http://localhost:8090", c.taxonomyServiceUrl);
    assertEquals(200, c.geocodePartitions);
    assertEquals(200, c.taxonomyPartitions);
    assertEquals(-1, c.limit);
  }

  @Test
  void overrides() {
    ReprocessConfig c =
        ReprocessConfig.parse(
            args(
                "--target-table", "t",
                "--steps", "Join, geocode",
                "--keep-columns", "datasetkey, countrycode",
                "--geocode-layers", "Political,GADM",
                "--geocode-service-url", "http://localhost:9000/",
                "--taxonomy-partitions", "50"));
    assertEquals(EnumSet.of(ReprocessConfig.Step.GEOCODE, ReprocessConfig.Step.JOIN), c.steps);
    assertEquals(List.of("datasetkey", "countrycode"), c.keepColumns);
    assertEquals(List.of("Political", "GADM"), c.geocodeLayers);
    assertEquals("http://localhost:9000", c.geocodeServiceUrl);
    assertEquals(50, c.taxonomyPartitions);
  }

  @Test
  void targetOnlyNeededForTheJoin() {
    assertThrows(IllegalArgumentException.class, () -> ReprocessConfig.parse(args()));
    ReprocessConfig c = ReprocessConfig.parse(args("--steps", "geocode,taxonomy"));
    assertNull(c.targetTable);
  }

  @Test
  void rejectsBadArguments() {
    assertThrows(IllegalArgumentException.class, () -> ReprocessConfig.parse(args("--nope", "x")));
    assertThrows(
        IllegalArgumentException.class,
        () -> ReprocessConfig.parse(args("--target-table", "t", "--steps", "geocode,maps")));
    assertThrows(
        IllegalArgumentException.class,
        () -> ReprocessConfig.parse(new String[] {"--source-table", "s"}));
  }
}
