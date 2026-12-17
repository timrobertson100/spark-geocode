package org.gbif.geocode.spark;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.nullif;
import static org.apache.spark.sql.functions.sha2;
import static org.apache.spark.sql.functions.struct;
import static org.apache.spark.sql.functions.to_json;
import static org.apache.spark.sql.functions.trim;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.spark.api.java.function.MapPartitionsFunction;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.storage.StorageLevel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads the verbatim decimalLatitude, decimalLongitude and country from an Iceberg table, reduces
 * them to distinct values, skips those already geocoded with this geocoder version, reverse
 * geocodes each coordinate with the geocode-ws sidecar running in every executor pod and appends
 * the results to an Iceberg table.
 *
 * <pre>
 * --source-table             iceberg table with the verbatim columns (required)
 * --target-table             iceberg table to append to; created if missing (required)
 * --geocoder-version         label stored with each row, e.g. geocode-2.0.7 (required).
 *                            Reruns skip coordinates already geocoded with this label.
 * --column-prefix            prefix of the verbatim columns in the source, default v_
 * --layers                   comma separated layers to query; default: the service's defaults
 * --service-url              default http://localhost:8080 (the executor's sidecar)
 * --service-timeout-minutes  how long a task waits for the sidecar to start, default 20
 * --request-retries          retries per lookup on connection errors and 5xx, default 5
 * --partitions               default 200
 * --limit                    geocode only N coordinates (trial runs)
 * </pre>
 */
public final class GeocodeJob {
  private static final Logger LOG = LoggerFactory.getLogger(GeocodeJob.class);

  private GeocodeJob() {}

  public static void main(String[] args) throws Exception {
    JobConfig cfg = JobConfig.parse(args);
    LOG.info("Starting with {}", cfg);

    SparkSession spark = SparkSession.builder().appName("spark-geocode").getOrCreate();

    spark.sql(
        String.format(
            "CREATE TABLE IF NOT EXISTS %s (%s) USING iceberg PARTITIONED BY (geocoderVersion)"
                + " TBLPROPERTIES ('write.format.default'='parquet')",
            cfg.targetTable, GeocodeResult.SCHEMA.toDDL()));

    Dataset<Row> coordinates = coordinates(spark.table(cfg.sourceTable), cfg.columnPrefix);

    Dataset<Row> done =
        spark
            .table(cfg.targetTable)
            .where(col("geocoderVersion").equalTo(cfg.geocoderVersion))
            .select("geocodeKey")
            .distinct();
    Dataset<Row> todo =
        coordinates.join(
            done, coordinates.col("geocodeKey").equalTo(done.col("geocodeKey")), "left_anti");
    if (cfg.limit > 0) {
      todo = todo.limit((int) Math.min(cfg.limit, Integer.MAX_VALUE));
    }

    // Persisted so the source is scanned once: for the count and for the lookups
    todo = todo.repartition(cfg.partitions).persist(StorageLevel.MEMORY_AND_DISK());
    long n = todo.count();
    LOG.info("{} distinct coordinates to geocode with {}", n, cfg.geocoderVersion);
    if (n == 0) {
      spark.stop();
      return;
    }

    Dataset<Row> results =
        todo.mapPartitions(
            (MapPartitionsFunction<Row, Row>) rows -> GeocodeRunner.runPartition(rows, cfg),
            Encoders.row(GeocodeResult.SCHEMA));
    results.writeTo(cfg.targetTable).append();
    LOG.info("Done: appended {} coordinates to {}", n, cfg.targetTable);
    spark.stop();
  }

  /**
   * The distinct verbatim coordinates and countries of the source, keyed and with the parsed
   * coordinates: geocodeKey, the verbatim columns, decimalLatitude, decimalLongitude.
   */
  static Dataset<Row> coordinates(Dataset<Row> source, String prefix) {
    List<String> verbatimCols =
        VerbatimTerms.TERMS.stream().map(VerbatimTerms::targetColumn).collect(Collectors.toList());

    // Distinct verbatim values, with blank values treated as missing so " 12.5" and "12.5" are one
    // lookup. Only coordinates that parse as numbers in range are sent; the rest are left out.
    //
    // The doubles are parsed from the raw columns, not from the nullif(...) verbatim columns: the
    // optimizer pushes a comparison into nullif's If, and Spark 3.5.1 then fails to push the
    // resulting boolean If down to Iceberg (assertion error in PushablePredicate, SPARK-47463).
    // A blank string casts to null anyway.
    Dataset<Row> distinct =
        source
            .select(
                concat(
                    verbatimColumns(source, prefix),
                    parsed(source, prefix, VerbatimTerms.DECIMAL_LATITUDE).as("decimalLatitude"),
                    parsed(source, prefix, VerbatimTerms.DECIMAL_LONGITUDE).as("decimalLongitude")))
            // Nulls fail; NaN sorts above every number in Spark, so it fails the upper bounds
            .where(col("decimalLatitude").between(-90, 90))
            .where(col("decimalLongitude").between(-180, 180))
            .distinct();

    // The key is a hash of the verbatim values (to_json leaves out nulls, so it is unambiguous)
    List<Column> keyed = new ArrayList<>();
    keyed.add(
        sha2(to_json(struct(verbatimCols.stream().map(c -> col(c)).toArray(Column[]::new))), 256)
            .as("geocodeKey"));
    verbatimCols.forEach(c -> keyed.add(col(c)));
    keyed.add(col("decimalLatitude"));
    keyed.add(col("decimalLongitude"));
    return distinct.select(keyed.toArray(new Column[0]));
  }

  /**
   * One trimmed string column per verbatim term, named as in the target table, with blank as null.
   * A missing country column is null.
   */
  static Column[] verbatimColumns(Dataset<Row> source, String prefix) {
    List<Column> out = new ArrayList<>();
    for (String term : VerbatimTerms.TERMS) {
      String target = VerbatimTerms.targetColumn(term);
      String sourceName = sourceColumn(source, prefix, term);
      if (sourceName == null) {
        LOG.warn(
            "Source has no column {}; it is stored as null", VerbatimTerms.column(prefix, term));
        out.add(lit(null).cast(DataTypes.StringType).as(target));
      } else {
        out.add(nullif(trimmed(sourceName), lit("")).as(target));
      }
    }
    return out.toArray(new Column[0]);
  }

  /** A coordinate term parsed as a double: null when blank or not a number. */
  private static Column parsed(Dataset<Row> source, String prefix, String term) {
    return trimmed(sourceColumn(source, prefix, term)).cast(DataTypes.DoubleType);
  }

  private static Column trimmed(String sourceName) {
    return trim(col("`" + sourceName + "`").cast(DataTypes.StringType));
  }

  /**
   * The source column for a term, matched case-insensitively as Spark resolves names. Latitude and
   * longitude are required; null for a missing country.
   */
  private static String sourceColumn(Dataset<Row> source, String prefix, String term) {
    String wanted = VerbatimTerms.column(prefix, term);
    for (String c : source.columns()) {
      if (c.equalsIgnoreCase(wanted)) return c;
    }
    if (!VerbatimTerms.COUNTRY.equals(term)) {
      throw new IllegalArgumentException("Source table has no column " + wanted);
    }
    return null;
  }

  private static Column[] concat(Column[] first, Column... rest) {
    Column[] out = Arrays.copyOf(first, first.length + rest.length);
    System.arraycopy(rest, 0, out, first.length, rest.length);
    return out;
  }
}
