package org.gbif.geocode.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

class JobConfigTest {

  private static final String[] REQUIRED = {
    "--source-table", "iceberg.test.occurrence",
    "--target-table", "iceberg.test.geocode",
    "--geocoder-version", "geocode-2.0.7"
  };

  @Test
  void defaults() {
    JobConfig c = JobConfig.parse(REQUIRED);
    assertEquals("iceberg.test.occurrence", c.sourceTable);
    assertEquals("iceberg.test.geocode", c.targetTable);
    assertEquals("geocode-2.0.7", c.geocoderVersion);
    assertEquals("v_", c.columnPrefix);
    assertTrue(c.layers.isEmpty());
    assertEquals("http://localhost:8080", c.serviceUrl);
    assertEquals(200, c.partitions);
    assertEquals(-1, c.limit);
  }

  @Test
  void overrides() {
    JobConfig c =
        JobConfig.parse(
            new String[] {
              "--source-table", "s",
              "--target-table", "t",
              "--geocoder-version", "g",
              "--service-url", "http://geocode:9000/",
              "--layers", "Political, GADM,,MR",
              "--column-prefix", "",
              "--partitions", "10",
              "--limit", "500"
            });
    assertEquals("http://geocode:9000", c.serviceUrl);
    assertEquals(List.of("Political", "GADM", "MR"), c.layers);
    assertEquals("", c.columnPrefix);
    assertEquals(10, c.partitions);
    assertEquals(500, c.limit);
  }

  @Test
  void rejectsUnknownAndMissing() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            JobConfig.parse(
                new String[] {
                  "--source-table",
                  "s",
                  "--target-table",
                  "t",
                  "--geocoder-version",
                  "g",
                  "--partitons",
                  "10"
                }));
    assertThrows(
        IllegalArgumentException.class,
        () -> JobConfig.parse(new String[] {"--source-table", "s", "--target-table", "t"}));
  }
}
