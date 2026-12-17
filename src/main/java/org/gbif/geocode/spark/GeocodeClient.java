package org.gbif.geocode.spark;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Calls the geocode-ws sidecar ({@code GET /geocode/reverse}). One per executor JVM: the HTTP
 * client is thread safe and shared by all tasks.
 */
final class GeocodeClient {
  private static final Logger LOG = LoggerFactory.getLogger(GeocodeClient.class);

  static final String REVERSE_PATH = "/geocode/reverse";

  private static GeocodeClient instance;

  private final String baseUrl;
  private final List<String> layers;
  private final int retries;
  private final HttpClient http;

  /** Result of one lookup: the body when status is 200, otherwise a description of the failure. */
  static final class Response {
    final int status;
    final String body;

    Response(int status, String body) {
      this.status = status;
      this.body = body;
    }

    boolean ok() {
      return status == 200;
    }
  }

  GeocodeClient(String baseUrl, List<String> layers, int retries) {
    this.baseUrl = baseUrl;
    this.layers = layers;
    this.retries = retries;
    this.http =
        HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(10))
            .build();
  }

  /**
   * The executor's client. The first caller waits until the sidecar answers, since it starts with
   * the executor and needs minutes to load its shapefiles; the others block until then.
   */
  static synchronized GeocodeClient get(JobConfig cfg) throws InterruptedException {
    if (instance == null) {
      GeocodeClient c = new GeocodeClient(cfg.serviceUrl, cfg.layers, cfg.requestRetries);
      c.awaitReady(Duration.ofMinutes(cfg.serviceTimeoutMinutes));
      instance = c;
    }
    return instance;
  }

  /** Waits until a real lookup (0, 0) with the job's layers succeeds. */
  void awaitReady(Duration timeout) throws InterruptedException {
    long deadline = System.nanoTime() + timeout.toNanos();
    HttpRequest req =
        HttpRequest.newBuilder(URI.create(uri(baseUrl, 0d, 0d, layers)))
            .timeout(Duration.ofSeconds(10))
            .GET()
            .build();
    String last = "no attempt";
    while (System.nanoTime() < deadline) {
      try {
        HttpResponse<String> r = http.send(req, HttpResponse.BodyHandlers.ofString());
        if (r.statusCode() == 200) {
          LOG.info("Geocode service ready at {}", baseUrl);
          return;
        }
        last = "HTTP " + r.statusCode() + ": " + r.body();
      } catch (IOException e) {
        last = e.toString();
      }
      Thread.sleep(5_000);
    }
    throw new IllegalStateException(
        "Geocode service at " + baseUrl + " not ready after " + timeout + ": " + last);
  }

  /**
   * Looks up one coordinate. Connection failures and 5xx/429 responses are retried with backoff;
   * when connection failures persist an exception is thrown so the task fails rather than writing a
   * partial result. A 4xx, or a 5xx that persists, is returned for the caller to record.
   */
  Response reverse(double lat, double lng) throws IOException, InterruptedException {
    HttpRequest req =
        HttpRequest.newBuilder(URI.create(uri(baseUrl, lat, lng, layers)))
            .timeout(Duration.ofSeconds(60))
            .header("Accept", "application/json")
            .GET()
            .build();
    IOException lastError = null;
    Response lastResponse = null;
    for (int attempt = 0; attempt <= retries; attempt++) {
      if (attempt > 0) {
        Thread.sleep(Math.min(30_000L, 500L << Math.min(attempt, 6)));
      }
      try {
        HttpResponse<String> r = http.send(req, HttpResponse.BodyHandlers.ofString());
        lastResponse = new Response(r.statusCode(), r.body());
        lastError = null;
        if (r.statusCode() < 500 && r.statusCode() != 429) {
          return lastResponse;
        }
      } catch (IOException e) {
        lastError = e;
      }
    }
    if (lastError != null) {
      throw new IOException(
          "Geocode service unreachable after " + (retries + 1) + " attempts", lastError);
    }
    return lastResponse;
  }

  /** The reverse geocode URL. Coordinates are written in plain notation (never 1.0E-5). */
  static String uri(String baseUrl, double lat, double lng, List<String> layers) {
    StringBuilder sb =
        new StringBuilder(baseUrl)
            .append(REVERSE_PATH)
            .append("?lat=")
            .append(BigDecimal.valueOf(lat).stripTrailingZeros().toPlainString())
            .append("&lng=")
            .append(BigDecimal.valueOf(lng).stripTrailingZeros().toPlainString());
    for (String l : layers) {
      sb.append("&layer=").append(URLEncoder.encode(l, StandardCharsets.UTF_8));
    }
    return sb.toString();
  }
}
