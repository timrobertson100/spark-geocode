package org.gbif.geocode.spark;

import java.io.Serializable;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Command line configuration, shipped to executors. */
public final class JobConfig implements Serializable {
  private static final long serialVersionUID = 1L;

  private static final Set<String> KNOWN =
      Set.of(
          "--source-table",
          "--target-table",
          "--geocoder-version",
          "--column-prefix",
          "--layers",
          "--service-url",
          "--service-timeout-minutes",
          "--request-retries",
          "--partitions",
          "--limit");

  String sourceTable;
  String targetTable;
  String geocoderVersion;
  String columnPrefix = "v_";
  List<String> layers = new ArrayList<>(); // empty: the service's default layers
  String serviceUrl = "http://localhost:8080";
  int serviceTimeoutMinutes = 20;
  int requestRetries = 5;
  int partitions = 200;
  long limit = -1; // > 0 for trial runs
  Timestamp runTs = new Timestamp(System.currentTimeMillis());

  static JobConfig parse(String[] args) {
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
    JobConfig c = new JobConfig();
    c.sourceTable = require(m, "--source-table");
    c.targetTable = require(m, "--target-table");
    c.geocoderVersion = require(m, "--geocoder-version");
    c.columnPrefix = m.getOrDefault("--column-prefix", c.columnPrefix);
    for (String l : m.getOrDefault("--layers", "").split(",")) {
      if (!l.isBlank()) c.layers.add(l.trim());
    }
    c.serviceUrl = m.getOrDefault("--service-url", c.serviceUrl).replaceAll("/+$", "");
    c.serviceTimeoutMinutes = intArg(m, "--service-timeout-minutes", c.serviceTimeoutMinutes);
    c.requestRetries = intArg(m, "--request-retries", c.requestRetries);
    c.partitions = intArg(m, "--partitions", c.partitions);
    c.limit = Long.parseLong(m.getOrDefault("--limit", "-1"));
    return c;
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
    return "JobConfig{source="
        + sourceTable
        + ", target="
        + targetTable
        + ", geocoderVersion="
        + geocoderVersion
        + ", columnPrefix="
        + columnPrefix
        + ", layers="
        + (layers.isEmpty() ? "<service default>" : layers)
        + ", serviceUrl="
        + serviceUrl
        + ", serviceTimeoutMinutes="
        + serviceTimeoutMinutes
        + ", requestRetries="
        + requestRetries
        + ", partitions="
        + partitions
        + ", limit="
        + limit
        + ", runTs="
        + runTs
        + "}";
  }
}
