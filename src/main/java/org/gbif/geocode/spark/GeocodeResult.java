package org.gbif.geocode.spark;

import com.fasterxml.jackson.databind.JsonNode;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import scala.collection.JavaConverters;

/**
 * Schema of the target table and the mapping from a geocode-ws reverse response (a JSON array of
 * locations) to one of its rows. One row per distinct verbatim (latitude, longitude, country); a
 * failed lookup keeps its row, with the geocode columns null and {@code error} set.
 */
final class GeocodeResult {

  /** A layer flattened into a name/id column pair: the closest location of any of its types. */
  static final class Flat {
    final String column;
    final Set<String> types;

    Flat(String column, String... types) {
      this.column = column;
      this.types = Set.of(types);
    }
  }

  /**
   * geocode-ws 2.x names the Marine Regions types after their layer (MR_EEZ ...); older versions,
   * such as the one behind api.gbif.org, return EEZ, IHO and LME. Both are accepted.
   */
  static final List<Flat> FLATS =
      List.of(
          new Flat("political", "Political"),
          new Flat("continent", "Continent"),
          new Flat("gadm0", "GADM0"),
          new Flat("gadm1", "GADM1"),
          new Flat("gadm2", "GADM2"),
          new Flat("gadm3", "GADM3"),
          new Flat("eez", "EEZ", "MR_EEZ"),
          new Flat("iho", "IHO", "MR_IHO"),
          new Flat("lme", "LME", "MR_LME"),
          new Flat("wgsrpd", "WGSRPD"),
          new Flat("centroid", "Centroids"));

  /**
   * Types whose ISO codes are candidate countries for the coordinate, as in GBIF pipelines'
   * LocationMatcher (plus the 2.x name MR_EEZ).
   */
  static final Set<String> COUNTRY_TYPES = Set.of("Political", "EEZ", "MR_EEZ", "PoliticalEEZ");

  static final StructType LOCATION =
      new StructType()
          .add("id", DataTypes.StringType)
          .add("type", DataTypes.StringType)
          .add("source", DataTypes.StringType)
          .add("title", DataTypes.StringType)
          .add("isoCountryCode2Digit", DataTypes.StringType)
          .add("distance", DataTypes.DoubleType)
          .add("distanceMeters", DataTypes.DoubleType);

  static final StructType SCHEMA = buildSchema();

  private GeocodeResult() {}

  private static StructType buildSchema() {
    List<StructField> f = new ArrayList<>();
    f.add(DataTypes.createStructField("geocodeKey", DataTypes.StringType, false));
    for (String term : VerbatimTerms.TERMS) {
      f.add(string(VerbatimTerms.targetColumn(term)));
    }
    f.add(DataTypes.createStructField("decimalLatitude", DataTypes.DoubleType, false));
    f.add(DataTypes.createStructField("decimalLongitude", DataTypes.DoubleType, false));
    f.add(string("countryCode"));
    f.add(
        DataTypes.createStructField(
            "countryCodes", DataTypes.createArrayType(DataTypes.StringType), true));
    for (Flat flat : FLATS) {
      f.add(string(flat.column));
      f.add(string(flat.column + "Id"));
    }
    f.add(DataTypes.createStructField("centroidDistance", DataTypes.DoubleType, true));
    f.add(DataTypes.createStructField("locations", DataTypes.createArrayType(LOCATION), true));
    f.add(string("error"));
    f.add(DataTypes.createStructField("geocoderVersion", DataTypes.StringType, false));
    f.add(DataTypes.createStructField("runTs", DataTypes.TimestampType, false));
    return DataTypes.createStructType(f);
  }

  private static StructField string(String name) {
    return DataTypes.createStructField(name, DataTypes.StringType, true);
  }

  /**
   * Builds a row of {@link #SCHEMA}.
   *
   * @param verbatim term to verbatim value, in {@link VerbatimTerms#TERMS}
   * @param response the parsed response (a JSON array), or null when the lookup failed
   * @param error why the lookup failed, or null
   */
  static Row toRow(
      String geocodeKey,
      Map<String, String> verbatim,
      double lat,
      double lng,
      JsonNode response,
      String error,
      String geocoderVersion,
      Timestamp runTs) {
    List<Object> v = new ArrayList<>(SCHEMA.size());
    v.add(geocodeKey);
    for (String term : VerbatimTerms.TERMS) {
      v.add(verbatim.get(term));
    }
    v.add(lat);
    v.add(lng);

    List<Row> locations = new ArrayList<>();
    if (response != null) {
      for (JsonNode n : response) {
        locations.add(
            RowFactory.create(
                text(n, "id"),
                text(n, "type"),
                text(n, "source"),
                text(n, "title"),
                text(n, "isoCountryCode2Digit"),
                number(n, "distance"),
                number(n, "distanceMeters")));
      }
    }
    // Closest first; the sort is stable, so ties keep the service's order
    List<Row> byDistance = new ArrayList<>(locations);
    byDistance.sort(
        Comparator.comparing(
            (Row r) -> r.isNullAt(5) ? null : r.getDouble(5),
            Comparator.nullsLast(Comparator.naturalOrder())));

    Set<String> countries = new LinkedHashSet<>();
    for (Row l : byDistance) {
      if (COUNTRY_TYPES.contains(l.getString(1)) && l.getString(4) != null) {
        countries.add(l.getString(4));
      }
    }
    v.add(countries.isEmpty() ? null : countries.iterator().next());
    v.add(response == null ? null : seq(new ArrayList<>(countries)));

    Double centroidDistance = null;
    for (Flat flat : FLATS) {
      Row hit = null;
      for (Row l : byDistance) {
        if (flat.types.contains(l.getString(1))) {
          hit = l;
          break;
        }
      }
      v.add(hit == null ? null : hit.getString(3));
      v.add(hit == null ? null : hit.getString(0));
      if (hit != null && "centroid".equals(flat.column) && !hit.isNullAt(5)) {
        centroidDistance = hit.getDouble(5);
      }
    }
    v.add(centroidDistance);
    v.add(response == null ? null : seq(locations));
    v.add(error);
    v.add(geocoderVersion);
    v.add(runTs);
    return RowFactory.create(v.toArray());
  }

  /** Spark's Row encoder takes array columns as Scala Seqs, not Java Lists. */
  private static <T> scala.collection.Seq<T> seq(List<T> list) {
    return JavaConverters.asScalaBuffer(list).toSeq();
  }

  /** Text value, with missing, null and blank (e.g. isoCountryCode2Digit "") as null. */
  private static String text(JsonNode parent, String field) {
    JsonNode n = parent.path(field);
    if (n.isMissingNode() || n.isNull()) return null;
    String s = n.asText();
    return s.isBlank() ? null : s;
  }

  private static Double number(JsonNode parent, String field) {
    JsonNode n = parent.path(field);
    return n.isNumber() ? n.doubleValue() : null;
  }
}
