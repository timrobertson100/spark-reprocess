package org.gbif.reprocess.taxonomy;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.InputStream;
import java.sql.Timestamp;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.spark.sql.Row;
import org.junit.jupiter.api.Test;

/** Fixtures are real responses from matching-ws (xcol, v1.0.15). */
class MatchResultTest {
  private static final Timestamp TS = new Timestamp(0);

  private static JsonNode fixture(String name) throws Exception {
    try (InputStream in = MatchResultTest.class.getResourceAsStream("/" + name)) {
      return new ObjectMapper().readTree(in);
    }
  }

  private static Object get(Row row, String column) {
    return row.get(MatchResult.SCHEMA.fieldIndex(column));
  }

  private static List<Object> list(Row row, String column) {
    int i = MatchResult.SCHEMA.fieldIndex(column);
    return row.isNullAt(i) ? null : row.getList(i);
  }

  @Test
  void synonymMatch() throws Exception {
    Map<String, String> verbatim = new HashMap<>();
    verbatim.put("kingdom", "Animalia");
    verbatim.put("scientificName", "Felis concolor");

    Row row =
        MatchResult.toRow("k1", verbatim, fixture("match-synonym.json"), null, "xcol-test", TS);

    assertEquals(MatchResult.SCHEMA.size(), row.size());
    assertEquals("k1", get(row, "classificationKey"));
    assertEquals("Animalia", get(row, "v_kingdom"));
    assertEquals("Felis concolor", get(row, "v_scientificname"));
    assertNull(get(row, "v_phylum"));

    assertEquals("3DXV5", get(row, "usageKey"));
    assertEquals("Felis concolor", get(row, "canonicalName"));
    assertEquals("SYNONYM", get(row, "status"));
    assertEquals("SPECIES", get(row, "rank"));
    assertEquals("4QHKG", get(row, "acceptedUsageKey"));
    assertEquals("Puma concolor (Linnaeus, 1771)", get(row, "acceptedScientificName"));
    assertEquals(true, get(row, "synonym"));
    assertEquals("EXACT", get(row, "matchType"));

    assertEquals("Animalia", get(row, "kingdom"));
    assertEquals("N", get(row, "kingdomKey"));
    assertEquals("Mammalia", get(row, "class"));
    assertEquals("Carnivora", get(row, "order"));
    assertEquals("Felidae", get(row, "family"));
    assertEquals("Puma", get(row, "genus"));
    assertEquals("Puma concolor", get(row, "species"));
    assertEquals("4QHKG", get(row, "speciesKey"));

    List<Object> classification = list(row, "classification");
    assertFalse(classification.isEmpty());
    assertEquals("DOMAIN", ((Row) classification.get(0)).getString(2));
    assertNull(get(row, "error"));
    assertEquals("xcol-test", get(row, "matcherVersion"));
  }

  @Test
  void noMatch() throws Exception {
    Row row =
        MatchResult.toRow(
            "k2", new LinkedHashMap<>(), fixture("match-none.json"), null, "xcol-test", TS);
    assertEquals("NONE", get(row, "matchType"));
    assertNull(get(row, "usageKey"));
    assertNull(get(row, "kingdom"));
    assertNull(list(row, "issues"));
    assertEquals(false, get(row, "synonym"));
    assertTrue(list(row, "classification").isEmpty());
  }

  @Test
  void failedLookup() {
    Row row = MatchResult.toRow("k3", new HashMap<>(), null, "HTTP 400: bad", "xcol-test", TS);
    assertEquals("HTTP 400: bad", get(row, "error"));
    assertNull(get(row, "matchType"));
    assertNull(get(row, "synonym"));
    assertNull(get(row, "classification"));
  }

  @Test
  void matchUri() {
    Map<String, String> p = new LinkedHashMap<>();
    p.put("class", "Aves");
    p.put("order", null);
    p.put("scientificName", "Puma concolor (Linnaeus, 1771) & co");
    assertEquals(
        "http://localhost:8080/v2/species/match?class=Aves"
            + "&scientificName=Puma%20concolor%20%28Linnaeus%2C%201771%29%20%26%20co",
        MatchClient.uri("http://localhost:8080", p));
  }
}
