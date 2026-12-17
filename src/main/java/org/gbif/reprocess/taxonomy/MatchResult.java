package org.gbif.reprocess.taxonomy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.MissingNode;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import scala.collection.JavaConverters;

/**
 * Schema of the target table and the mapping from a matching-ws v2 response to one of its rows. One
 * row per distinct verbatim classification; a failed lookup keeps its row, with the match columns
 * null and {@code error} set.
 */
final class MatchResult {

  /** Ranks flattened into name/key column pairs, from the response's classification. */
  static final List<String> FLAT_RANKS =
      List.of("kingdom", "phylum", "class", "order", "family", "genus", "species");

  static final StructType RANKED_NAME =
      new StructType()
          .add("key", DataTypes.StringType)
          .add("name", DataTypes.StringType)
          .add("rank", DataTypes.StringType);

  static final StructType SCHEMA = buildSchema();

  private MatchResult() {}

  private static StructType buildSchema() {
    List<StructField> f = new ArrayList<>();
    f.add(DataTypes.createStructField("classificationKey", DataTypes.StringType, false));
    for (String term : TaxonomyTerms.TERMS) {
      f.add(string(TaxonomyTerms.targetColumn(term)));
    }
    f.add(string("usageKey"));
    f.add(string("scientificName"));
    f.add(string("canonicalName"));
    f.add(string("authorship"));
    f.add(string("rank"));
    f.add(string("status"));
    f.add(string("code"));
    f.add(string("acceptedUsageKey"));
    f.add(string("acceptedScientificName"));
    f.add(DataTypes.createStructField("synonym", DataTypes.BooleanType, true));
    f.add(string("matchType"));
    f.add(DataTypes.createStructField("confidence", DataTypes.IntegerType, true));
    f.add(
        DataTypes.createStructField(
            "issues", DataTypes.createArrayType(DataTypes.StringType), true));
    f.add(string("note"));
    for (String rank : FLAT_RANKS) {
      f.add(string(rank));
      f.add(string(rank + "Key"));
    }
    f.add(
        DataTypes.createStructField(
            "classification", DataTypes.createArrayType(RANKED_NAME), true));
    f.add(string("error"));
    f.add(DataTypes.createStructField("matcherVersion", DataTypes.StringType, false));
    f.add(DataTypes.createStructField("runTs", DataTypes.TimestampType, false));
    return DataTypes.createStructType(f);
  }

  private static StructField string(String name) {
    return DataTypes.createStructField(name, DataTypes.StringType, true);
  }

  /**
   * Builds a row of {@link #SCHEMA}.
   *
   * @param verbatim term to verbatim value, in {@link TaxonomyTerms#TERMS}
   * @param response the parsed response, or null when the lookup failed
   * @param error why the lookup failed, or null
   */
  static Row toRow(
      String classificationKey,
      Map<String, String> verbatim,
      JsonNode response,
      String error,
      String matcherVersion,
      Timestamp runTs) {
    List<Object> v = new ArrayList<>(SCHEMA.size());
    v.add(classificationKey);
    for (String term : TaxonomyTerms.TERMS) {
      v.add(verbatim.get(term));
    }

    JsonNode r = response == null ? MissingNode.getInstance() : response;
    JsonNode usage = r.path("usage");
    JsonNode accepted = r.path("acceptedUsage");
    JsonNode diag = r.path("diagnostics");

    v.add(text(usage, "key"));
    v.add(text(usage, "name"));
    v.add(text(usage, "canonicalName"));
    v.add(text(usage, "authorship"));
    v.add(text(usage, "rank"));
    v.add(text(usage, "status"));
    v.add(text(usage, "code"));
    v.add(text(accepted, "key"));
    v.add(text(accepted, "name"));
    v.add(response == null ? null : r.path("synonym").asBoolean(false));
    v.add(text(diag, "matchType"));
    v.add(diag.path("confidence").isNumber() ? diag.path("confidence").intValue() : null);
    v.add(seq(textList(diag.path("issues"))));
    v.add(text(diag, "note"));

    List<Row> classification = new ArrayList<>();
    for (JsonNode n : r.path("classification")) {
      classification.add(RowFactory.create(text(n, "key"), text(n, "name"), text(n, "rank")));
    }
    for (String rank : FLAT_RANKS) {
      Row hit = null;
      for (Row c : classification) {
        if (rank.equalsIgnoreCase(c.getString(2))) {
          hit = c;
          break;
        }
      }
      v.add(hit == null ? null : hit.getString(1));
      v.add(hit == null ? null : hit.getString(0));
    }
    v.add(response == null ? null : seq(classification));
    v.add(error);
    v.add(matcherVersion);
    v.add(runTs);
    return RowFactory.create(v.toArray());
  }

  /** Spark's Row encoder takes array columns as Scala Seqs, not Java Lists. */
  private static <T> scala.collection.Seq<T> seq(List<T> list) {
    return list == null ? null : JavaConverters.asScalaBuffer(list).toSeq();
  }

  private static String text(JsonNode parent, String field) {
    JsonNode n = parent.path(field);
    return n.isMissingNode() || n.isNull() ? null : n.asText();
  }

  private static List<String> textList(JsonNode array) {
    if (!array.isArray() || array.isEmpty()) return null;
    List<String> out = new ArrayList<>(array.size());
    array.forEach(n -> out.add(n.asText()));
    return out;
  }
}
