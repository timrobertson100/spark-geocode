package org.gbif.geocode.spark;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import org.apache.hc.client5.http.classic.methods.HttpGet;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hc.core5.util.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Calls the geocode-ws sidecar ({@code GET /geocode/reverse}). One per executor JVM, shared by all
 * tasks.
 *
 * <p>Each lookup is a blocking call on a pooled keep-alive connection, so a task thread does its
 * own I/O with no hand-off to another thread. The JDK's {@code java.net.http.HttpClient} used
 * before routes every request of a client through one selector thread and its asynchronous
 * machinery, which cost the Spark container more CPU per lookup than the sidecar spent answering
 * it.
 */
final class GeocodeClient {
  private static final Logger LOG = LoggerFactory.getLogger(GeocodeClient.class);

  static final String REVERSE_PATH = "/geocode/reverse";

  /** More than the concurrent tasks of any executor: one connection each, kept alive. */
  private static final int MAX_CONNECTIONS = 256;

  private static final RequestConfig READY_CHECK =
      RequestConfig.custom().setResponseTimeout(Timeout.ofSeconds(10)).build();

  private static GeocodeClient instance;

  private final String baseUrl;
  private final List<String> layers;
  private final int retries;
  private final CloseableHttpClient http;

  /** Result of one lookup: the body when status is 200, otherwise a description of the failure. */
  static final class Response {
    final int status;
    final byte[] body;

    Response(int status, byte[] body) {
      this.status = status;
      this.body = body;
    }

    boolean ok() {
      return status == 200;
    }

    /** The body as text, for error messages. */
    String text() {
      return body == null ? "" : new String(body, StandardCharsets.UTF_8);
    }
  }

  GeocodeClient(String baseUrl, List<String> layers, int retries) {
    this.baseUrl = baseUrl;
    this.layers = layers;
    this.retries = retries;
    PoolingHttpClientConnectionManager connections =
        PoolingHttpClientConnectionManagerBuilder.create()
            .setMaxConnTotal(MAX_CONNECTIONS)
            .setMaxConnPerRoute(MAX_CONNECTIONS)
            .setDefaultConnectionConfig(
                ConnectionConfig.custom()
                    .setConnectTimeout(Timeout.ofSeconds(10))
                    .setSocketTimeout(Timeout.ofSeconds(60))
                    .build())
            .build();
    // Only what a localhost JSON GET needs: retries are done here, and compressing a response that
    // never leaves the pod would only cost CPU on both sides.
    this.http =
        HttpClients.custom()
            .setConnectionManager(connections)
            .setDefaultRequestConfig(
                RequestConfig.custom().setResponseTimeout(Timeout.ofSeconds(60)).build())
            .disableAutomaticRetries()
            .disableRedirectHandling()
            .disableCookieManagement()
            .disableAuthCaching()
            .disableContentCompression()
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
    String last = "no attempt";
    while (System.nanoTime() < deadline) {
      try {
        HttpGet req = new HttpGet(uri(baseUrl, 0d, 0d, layers));
        req.setConfig(READY_CHECK);
        Response r = send(req);
        if (r.ok()) {
          LOG.info("Geocode service ready at {}", baseUrl);
          return;
        }
        last = "HTTP " + r.status + ": " + r.text();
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
    String uri = uri(baseUrl, lat, lng, layers);
    IOException lastError = null;
    Response lastResponse = null;
    for (int attempt = 0; attempt <= retries; attempt++) {
      if (attempt > 0) {
        Thread.sleep(Math.min(30_000L, 500L << Math.min(attempt, 6)));
      }
      try {
        HttpGet req = new HttpGet(uri);
        req.addHeader("Accept", "application/json");
        lastResponse = send(req);
        lastError = null;
        if (lastResponse.status < 500 && lastResponse.status != 429) {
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

  /** Sends a request and reads the whole body; the connection goes back to the pool. */
  private Response send(HttpGet req) throws IOException {
    return http.execute(
        req,
        res -> {
          HttpEntity entity = res.getEntity();
          return new Response(
              res.getCode(), entity == null ? null : EntityUtils.toByteArray(entity));
        });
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
