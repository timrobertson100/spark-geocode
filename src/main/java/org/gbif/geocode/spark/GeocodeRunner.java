package org.gbif.geocode.spark;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.spark.sql.Row;

/** Geocodes the rows of one partition, one HTTP request per distinct coordinate and country. */
final class GeocodeRunner {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final int MAX_ERROR_LENGTH = 1000;

  private GeocodeRunner() {}

  /**
   * Maps each input row (geocodeKey, the {@link VerbatimTerms#TERMS} columns, decimalLatitude,
   * decimalLongitude) to one output row, lazily, so a partition is never held in memory.
   */
  static Iterator<Row> runPartition(Iterator<Row> rows, JobConfig cfg) throws Exception {
    if (!rows.hasNext()) return rows;
    GeocodeClient client = GeocodeClient.get(cfg);
    return new Iterator<>() {
      @Override
      public boolean hasNext() {
        return rows.hasNext();
      }

      @Override
      public Row next() {
        try {
          return geocode(client, rows.next(), cfg);
        } catch (IOException e) {
          throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(e);
        }
      }
    };
  }

  static Row geocode(GeocodeClient client, Row in, JobConfig cfg)
      throws IOException, InterruptedException {
    String key = in.getString(0);
    Map<String, String> verbatim = new LinkedHashMap<>();
    int n = VerbatimTerms.TERMS.size();
    for (int i = 0; i < n; i++) {
      verbatim.put(VerbatimTerms.TERMS.get(i), in.getString(i + 1));
    }
    double lat = in.getDouble(n + 1);
    double lng = in.getDouble(n + 2);

    GeocodeClient.Response r = client.reverse(lat, lng);
    JsonNode json = null;
    String error = null;
    if (r.ok()) {
      // Parsed straight from the bytes: the body is only decoded to a String for an error message
      try {
        json = r.body == null ? null : MAPPER.readTree(r.body);
        if (json == null || !json.isArray()) {
          json = null;
          error = "Unexpected response: " + truncate(r.text());
        }
      } catch (IOException e) {
        error = "Unparseable response: " + truncate(r.text());
      }
    } else {
      error = "HTTP " + r.status + ": " + truncate(r.text());
    }
    return GeocodeResult.toRow(
        key, verbatim, lat, lng, json, error, cfg.geocoderVersion, cfg.runTs);
  }

  private static String truncate(String s) {
    if (s == null) return "";
    return s.length() <= MAX_ERROR_LENGTH ? s : s.substring(0, MAX_ERROR_LENGTH) + "...";
  }
}
