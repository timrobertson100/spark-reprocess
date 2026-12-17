package org.gbif.reprocess.geocode;

import java.util.List;
import java.util.Locale;

/** The verbatim Darwin Core terms read from the source table. */
final class GeocodeTerms {

  static final String DECIMAL_LATITUDE = "decimalLatitude";
  static final String DECIMAL_LONGITUDE = "decimalLongitude";
  static final String COUNTRY = "country";

  static final List<String> TERMS = List.of(DECIMAL_LATITUDE, DECIMAL_LONGITUDE, COUNTRY);

  private GeocodeTerms() {}

  /** Column name in the source table, with the job's prefix. */
  static String column(String prefix, String term) {
    return prefix + term.toLowerCase(Locale.ROOT);
  }

  /** Target table column holding the verbatim value of a term, e.g. v_decimallatitude. */
  static String targetColumn(String term) {
    return column("v_", term);
  }
}
