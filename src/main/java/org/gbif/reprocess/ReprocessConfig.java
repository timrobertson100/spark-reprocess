package org.gbif.reprocess;

import java.io.Serializable;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** Command line configuration, shipped to executors. */
public final class ReprocessConfig implements Serializable {
  private static final long serialVersionUID = 1L;

  /** The job's steps, run in this order: the two lookups (concurrently), then the join. */
  public enum Step {
    GEOCODE,
    TAXONOMY,
    JOIN
  }

  private static final Set<String> KNOWN =
      Set.of(
          "--source-table",
          "--target-table",
          "--steps",
          "--column-prefix",
          "--id-column",
          "--keep-columns",
          "--geocode-table",
          "--geocoder-version",
          "--geocode-layers",
          "--geocode-service-url",
          "--geocode-partitions",
          "--taxonomy-table",
          "--matcher-version",
          "--taxonomy-service-url",
          "--taxonomy-partitions",
          "--service-timeout-minutes",
          "--request-retries",
          "--limit");

  public String sourceTable;
  public String targetTable;
  public Set<Step> steps = EnumSet.allOf(Step.class);
  public String columnPrefix = "v_";
  public String idColumn = "gbifid";
  public List<String> keepColumns = new ArrayList<>();
  public String geocodeTable;
  public String geocoderVersion;
  public List<String> geocodeLayers = new ArrayList<>(); // empty: the service's default layers
  public String geocodeServiceUrl = "http://localhost:8080";
  public int geocodePartitions = 200;
  public String taxonomyTable;
  public String matcherVersion;
  public String taxonomyServiceUrl = "http://localhost:8090";
  public int taxonomyPartitions = 200;
  public int serviceTimeoutMinutes = 20;
  public int requestRetries = 5;
  public long limit = -1; // > 0 for trial runs: look up at most N new keys per lookup table
  public Timestamp runTs = new Timestamp(System.currentTimeMillis());

  static ReprocessConfig parse(String[] args) {
    if (args.length % 2 != 0) {
      throw new IllegalArgumentException(
          "Arguments must be --key value pairs: " + Arrays.toString(args));
    }
    Map<String, String> m = new HashMap<>();
    for (int i = 0; i < args.length; i += 2) {
      if (!KNOWN.contains(args[i])) {
        throw new IllegalArgumentException("Unknown argument " + args[i]);
      }
      m.put(args[i], args[i + 1]);
    }
    ReprocessConfig c = new ReprocessConfig();
    c.sourceTable = require(m, "--source-table");
    c.geocodeTable = require(m, "--geocode-table");
    c.geocoderVersion = require(m, "--geocoder-version");
    c.taxonomyTable = require(m, "--taxonomy-table");
    c.matcherVersion = require(m, "--matcher-version");
    if (m.containsKey("--steps")) {
      c.steps = EnumSet.noneOf(Step.class);
      for (String s : list(m.get("--steps"))) {
        try {
          c.steps.add(Step.valueOf(s.toUpperCase(Locale.ROOT)));
        } catch (IllegalArgumentException e) {
          throw new IllegalArgumentException(
              "Unknown step " + s + "; use geocode, taxonomy and/or join");
        }
      }
      if (c.steps.isEmpty()) throw new IllegalArgumentException("--steps is empty");
    }
    // The target is only written by the join
    c.targetTable =
        c.steps.contains(Step.JOIN) ? require(m, "--target-table") : m.get("--target-table");
    c.columnPrefix = m.getOrDefault("--column-prefix", c.columnPrefix);
    c.idColumn = m.getOrDefault("--id-column", c.idColumn);
    c.keepColumns = list(m.getOrDefault("--keep-columns", ""));
    c.geocodeLayers = list(m.getOrDefault("--geocode-layers", ""));
    c.geocodeServiceUrl = url(m.getOrDefault("--geocode-service-url", c.geocodeServiceUrl));
    c.geocodePartitions = intArg(m, "--geocode-partitions", c.geocodePartitions);
    c.taxonomyServiceUrl = url(m.getOrDefault("--taxonomy-service-url", c.taxonomyServiceUrl));
    c.taxonomyPartitions = intArg(m, "--taxonomy-partitions", c.taxonomyPartitions);
    c.serviceTimeoutMinutes = intArg(m, "--service-timeout-minutes", c.serviceTimeoutMinutes);
    c.requestRetries = intArg(m, "--request-retries", c.requestRetries);
    c.limit = Long.parseLong(m.getOrDefault("--limit", "-1"));
    return c;
  }

  boolean runs(Step step) {
    return steps.contains(step);
  }

  private static List<String> list(String commaSeparated) {
    List<String> out = new ArrayList<>();
    for (String s : commaSeparated.split(",")) {
      if (!s.isBlank()) out.add(s.trim());
    }
    return out;
  }

  private static String url(String s) {
    return s.replaceAll("/+$", "");
  }

  private static int intArg(Map<String, String> m, String key, int dflt) {
    return Integer.parseInt(m.getOrDefault(key, String.valueOf(dflt)));
  }

  private static String require(Map<String, String> m, String key) {
    String v = m.get(key);
    if (v == null || v.isBlank()) {
      throw new IllegalArgumentException("Missing required argument " + key);
    }
    return v;
  }

  @Override
  public String toString() {
    return "ReprocessConfig{source="
        + sourceTable
        + ", target="
        + targetTable
        + ", steps="
        + steps
        + ", columnPrefix="
        + columnPrefix
        + ", idColumn="
        + idColumn
        + ", keepColumns="
        + keepColumns
        + ", geocodeTable="
        + geocodeTable
        + ", geocoderVersion="
        + geocoderVersion
        + ", geocodeLayers="
        + (geocodeLayers.isEmpty() ? "<service default>" : geocodeLayers)
        + ", geocodeServiceUrl="
        + geocodeServiceUrl
        + ", geocodePartitions="
        + geocodePartitions
        + ", taxonomyTable="
        + taxonomyTable
        + ", matcherVersion="
        + matcherVersion
        + ", taxonomyServiceUrl="
        + taxonomyServiceUrl
        + ", taxonomyPartitions="
        + taxonomyPartitions
        + ", serviceTimeoutMinutes="
        + serviceTimeoutMinutes
        + ", requestRetries="
        + requestRetries
        + ", limit="
        + limit
        + ", runTs="
        + runTs
        + "}";
  }
}
