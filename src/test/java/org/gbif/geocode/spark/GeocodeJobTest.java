package org.gbif.geocode.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Plans and runs {@link GeocodeJob#coordinates} against a local Iceberg table, so filters are
 * pushed down to a V2 source as on the cluster (Spark 3.5.1 fails some pushed filters with an
 * assertion error in PushablePredicate, SPARK-47463).
 */
class GeocodeJobTest {
  private static SparkSession spark;

  @BeforeAll
  static void start() throws Exception {
    Path warehouse = Files.createTempDirectory("spark-geocode-test");
    spark =
        SparkSession.builder()
            .master("local[2]")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.local.type", "hadoop")
            .config("spark.sql.catalog.local.warehouse", warehouse.toUri().toString())
            .getOrCreate();
    spark.sql(
        "CREATE TABLE local.db.occurrence (gbifid STRING, v_decimallatitude STRING,"
            + " V_DecimalLongitude STRING, v_country STRING) USING iceberg");
    spark.sql(
        "INSERT INTO local.db.occurrence VALUES"
            + " ('1', '50', '0', 'uk'),"
            + " ('2', ' 50 ', '0', 'uk'),"
            + " ('3', '50', '0', ' '),"
            + " ('4', '55.68', '12.57', 'DK'),"
            + " ('5', '91', '0', 'DK'),"
            + " ('6', '10', '-180.5', 'DK'),"
            + " ('7', 'NaN', '0', 'DK'),"
            + " ('8', '12,5', '0', 'DK'),"
            + " ('9', '', '0', 'DK'),"
            + " ('10', null, '0', 'DK'),"
            + " ('11', '-90', '180', null)");
  }

  @AfterAll
  static void stop() {
    if (spark != null) spark.stop();
  }

  @Test
  void distinctValidCoordinates() {
    List<Row> rows =
        GeocodeJob.coordinates(spark.table("local.db.occurrence"), "v_").collectAsList();

    // verbatim lat|lng|country -> parsed lat,lng
    Map<String, String> got = new TreeMap<>();
    for (Row r : rows) {
      got.put(
          r.getString(1) + "|" + r.getString(2) + "|" + r.getString(3),
          r.getDouble(4) + "," + r.getDouble(5));
    }
    Map<String, String> expected = new TreeMap<>();
    expected.put("50|0|uk", "50.0,0.0"); // rows 1 and 2: trimmed into one
    expected.put("50|0|null", "50.0,0.0"); // blank country is null
    expected.put("55.68|12.57|DK", "55.68,12.57");
    expected.put("-90|180|null", "-90.0,180.0");
    assertEquals(expected, got);
    assertEquals(64, rows.get(0).getString(0).length(), "SHA-256 hex key");
  }
}
