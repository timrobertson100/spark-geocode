package org.gbif.geocode.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.InputStream;
import java.sql.Timestamp;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.spark.sql.Row;
import org.junit.jupiter.api.Test;

/**
 * uk.json, dk.json and ocean.json are real responses from api.gbif.org/v1/geocode/reverse (an older
 * geocode-ws, which names the marine types EEZ/IHO/LME rather than MR_EEZ/MR_IHO/MR_LME).
 */
class GeocodeResultTest {
  private static final Timestamp TS = new Timestamp(0);
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static JsonNode fixture(String name) throws Exception {
    try (InputStream in = GeocodeResultTest.class.getResourceAsStream("/" + name)) {
      return MAPPER.readTree(in);
    }
  }

  private static Object get(Row row, String column) {
    return row.get(GeocodeResult.SCHEMA.fieldIndex(column));
  }

  private static List<Object> list(Row row, String column) {
    int i = GeocodeResult.SCHEMA.fieldIndex(column);
    return row.isNullAt(i) ? null : row.getList(i);
  }

  private static Map<String, String> verbatim(String lat, String lng, String country) {
    Map<String, String> v = new HashMap<>();
    v.put("decimalLatitude", lat);
    v.put("decimalLongitude", lng);
    v.put("country", country);
    return v;
  }

  /** lat=50&lng=0&country=uk: in the Channel, in French waters. */
  @Test
  void englishChannel() throws Exception {
    Row row =
        GeocodeResult.toRow(
            "k1", verbatim("50", "0", "uk"), 50, 0, fixture("uk.json"), null, "g", TS);
    assertEquals(GeocodeResult.SCHEMA.size(), row.size());
    assertEquals("k1", get(row, "geocodeKey"));
    assertEquals("50", get(row, "v_decimallatitude"));
    assertEquals("uk", get(row, "v_country"));
    assertEquals(50d, get(row, "decimalLatitude"));
    assertEquals("FR", get(row, "countryCode"));
    assertEquals(List.of("FR"), list(row, "countryCodes"));
    assertEquals("France", get(row, "political"));
    assertEquals("http://marineregions.org/mrgid/5677", get(row, "politicalId"));
    assertEquals("English Channel", get(row, "iho"));
    assertNull(get(row, "gadm0"));
    assertNull(get(row, "error"));

    List<Object> locations = list(row, "locations");
    assertEquals(2, locations.size());
    Row iho = (Row) locations.get(0);
    assertEquals("IHO", iho.getString(1));
    assertNull(iho.get(4), "blank ISO code is stored as null");
    assertNull(iho.get(6), "distanceMeters absent");
  }

  @Test
  void copenhagenTakesClosestOfEachType() throws Exception {
    Row row =
        GeocodeResult.toRow(
            "k2",
            verbatim("55.68", "12.57", "DK"),
            55.68,
            12.57,
            fixture("dk.json"),
            null,
            "g",
            TS);
    assertEquals("DK", get(row, "countryCode"));
    assertEquals("Denmark", get(row, "gadm0"));
    assertEquals("Hovedstaden", get(row, "gadm1"));
    assertEquals("København", get(row, "gadm2"), "inside (distance 0), not a neighbour");
    assertEquals("EUROPE", get(row, "continent"));
    assertEquals("Denmark", get(row, "wgsrpd"));
    assertEquals("Kattegat", get(row, "iho"));
  }

  @Test
  void openOcean() throws Exception {
    Row row =
        GeocodeResult.toRow(
            "k3", verbatim("0", "-140", null), 0, -140, fixture("ocean.json"), null, "g", TS);
    assertNull(get(row, "countryCode"));
    assertTrue(list(row, "countryCodes").isEmpty());
    assertEquals("South Pacific Ocean", get(row, "iho"));
  }

  @Test
  void geocodeWs2TypesAndClosestCountryFirst() throws Exception {
    JsonNode r =
        MAPPER.readTree(
            "[{\"id\":\"a\",\"type\":\"MR_EEZ\",\"title\":\"Danish EEZ\","
                + "\"isoCountryCode2Digit\":\"DK\",\"distance\":0.02},"
                + "{\"id\":\"b\",\"type\":\"Political\",\"title\":\"Sweden\","
                + "\"isoCountryCode2Digit\":\"SE\",\"distance\":0.0},"
                + "{\"id\":\"c\",\"type\":\"Centroids\",\"title\":\"Malmö\","
                + "\"isoCountryCode2Digit\":\"SE\",\"distance\":0.01,\"distanceMeters\":700.0}]");
    Row row = GeocodeResult.toRow("k4", verbatim("1", "2", null), 1, 2, r, null, "g", TS);
    assertEquals("SE", get(row, "countryCode"));
    assertEquals(List.of("SE", "DK"), list(row, "countryCodes"));
    assertEquals("Danish EEZ", get(row, "eez"));
    assertEquals("Malmö", get(row, "centroid"));
    assertEquals(0.01, get(row, "centroidDistance"));
  }

  @Test
  void failedLookup() {
    Row row =
        GeocodeResult.toRow("k5", verbatim("1", "2", null), 1, 2, null, "HTTP 400: bad", "g", TS);
    assertEquals("HTTP 400: bad", get(row, "error"));
    assertNull(get(row, "countryCodes"));
    assertNull(get(row, "locations"));
    assertNull(get(row, "political"));
  }

  @Test
  void reverseUri() {
    assertEquals(
        "http://localhost:8080/geocode/reverse?lat=0.00001&lng=-140.5",
        GeocodeClient.uri("http://localhost:8080", 0.00001, -140.5, List.of()));
    assertEquals(
        "http://localhost:8080/geocode/reverse?lat=50&lng=0&layer=Political&layer=GADM",
        GeocodeClient.uri("http://localhost:8080", 50, 0, List.of("Political", "GADM")));
  }
}
