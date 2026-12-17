package org.gbif.reprocess.taxonomy;

import java.util.List;
import java.util.Locale;

/**
 * The verbatim Darwin Core terms read from the source table and sent to the matching service. Each
 * term is also the name of the service's query parameter (matching-ws reads {@code class} itself).
 */
final class TaxonomyTerms {

  static final List<String> TERMS =
      List.of(
          "kingdom",
          "phylum",
          "class",
          "order",
          "superfamily",
          "family",
          "subfamily",
          "tribe",
          "subtribe",
          "genus",
          "subgenus",
          "scientificName",
          "scientificNameAuthorship",
          "genericName",
          "specificEpithet",
          "infraspecificEpithet",
          "taxonRank",
          "verbatimTaxonRank");

  private TaxonomyTerms() {}

  /** Column name, in both the source table (with the job's prefix) and the target table. */
  static String column(String prefix, String term) {
    return prefix + term.toLowerCase(Locale.ROOT);
  }

  /** Target table column holding the verbatim value of a term, e.g. v_kingdom. */
  static String targetColumn(String term) {
    return column("v_", term);
  }
}
