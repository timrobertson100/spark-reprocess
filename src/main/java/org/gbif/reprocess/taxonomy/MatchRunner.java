package org.gbif.reprocess.taxonomy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.spark.sql.Row;
import org.gbif.reprocess.ReprocessConfig;

/** Matches the rows of one partition, one HTTP request per distinct classification. */
final class MatchRunner {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final int MAX_ERROR_LENGTH = 1000;

  private MatchRunner() {}

  /**
   * Maps each input row (classificationKey followed by the {@link TaxonomyTerms#TERMS} columns) to
   * one output row, lazily, so a partition is never held in memory.
   */
  static Iterator<Row> runPartition(Iterator<Row> rows, ReprocessConfig cfg) throws Exception {
    if (!rows.hasNext()) return rows;
    MatchClient client = MatchClient.get(cfg);
    return new Iterator<>() {
      @Override
      public boolean hasNext() {
        return rows.hasNext();
      }

      @Override
      public Row next() {
        try {
          return match(client, rows.next(), cfg);
        } catch (IOException e) {
          throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(e);
        }
      }
    };
  }

  static Row match(MatchClient client, Row in, ReprocessConfig cfg)
      throws IOException, InterruptedException {
    String key = in.getString(0);
    Map<String, String> verbatim = new LinkedHashMap<>();
    for (int i = 0; i < TaxonomyTerms.TERMS.size(); i++) {
      verbatim.put(TaxonomyTerms.TERMS.get(i), in.getString(i + 1));
    }

    MatchClient.Response r = client.match(verbatim);
    JsonNode json = null;
    String error = null;
    if (r.ok()) {
      try {
        json = MAPPER.readTree(r.body);
      } catch (IOException e) {
        error = "Unparseable response: " + truncate(r.body);
      }
    } else {
      error = "HTTP " + r.status + ": " + truncate(r.body);
    }
    return MatchResult.toRow(key, verbatim, json, error, cfg.matcherVersion, cfg.runTs);
  }

  private static String truncate(String s) {
    if (s == null) return "";
    return s.length() <= MAX_ERROR_LENGTH ? s : s.substring(0, MAX_ERROR_LENGTH) + "...";
  }
}
