package org.gbif.reprocess.taxonomy;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.StringJoiner;
import org.gbif.reprocess.ReprocessConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Calls the matching-ws sidecar ({@code GET /v2/species/match}). One per executor JVM: the HTTP
 * client is thread safe and shared by all tasks.
 */
final class MatchClient {
  private static final Logger LOG = LoggerFactory.getLogger(MatchClient.class);

  static final String MATCH_PATH = "/v2/species/match";
  static final String METADATA_PATH = "/v2/species/match/metadata";

  private static MatchClient instance;

  private final String baseUrl;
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

  MatchClient(String baseUrl, int retries) {
    this.baseUrl = baseUrl;
    this.retries = retries;
    this.http =
        HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(10))
            .build();
  }

  /**
   * The executor's client. The first caller waits until the sidecar answers, since it starts with
   * the executor and needs time to open its index; the others block until then.
   */
  static synchronized MatchClient get(ReprocessConfig cfg) throws InterruptedException {
    if (instance == null) {
      MatchClient c = new MatchClient(cfg.taxonomyServiceUrl, cfg.requestRetries);
      c.awaitReady(Duration.ofMinutes(cfg.serviceTimeoutMinutes));
      instance = c;
    }
    return instance;
  }

  void awaitReady(Duration timeout) throws InterruptedException {
    long deadline = System.nanoTime() + timeout.toNanos();
    HttpRequest req =
        HttpRequest.newBuilder(URI.create(baseUrl + METADATA_PATH))
            .timeout(Duration.ofSeconds(10))
            .GET()
            .build();
    String last = "no attempt";
    while (System.nanoTime() < deadline) {
      try {
        HttpResponse<String> r = http.send(req, HttpResponse.BodyHandlers.ofString());
        if (r.statusCode() == 200) {
          LOG.info("Matching service ready at {}: {}", baseUrl, r.body());
          return;
        }
        last = "HTTP " + r.statusCode();
      } catch (IOException e) {
        last = e.toString();
      }
      Thread.sleep(5_000);
    }
    throw new IllegalStateException(
        "Matching service at " + baseUrl + " not ready after " + timeout + ": " + last);
  }

  /**
   * Looks up one classification. Connection failures and 5xx/429 responses are retried with
   * backoff; when connection failures persist an exception is thrown so the task fails rather than
   * writing a partial result. A 4xx, or a 5xx that persists, is returned for the caller to record.
   */
  Response match(Map<String, String> params) throws IOException, InterruptedException {
    HttpRequest req =
        HttpRequest.newBuilder(URI.create(uri(baseUrl, params)))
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
          "Matching service unreachable after " + (retries + 1) + " attempts", lastError);
    }
    return lastResponse;
  }

  /** The match URL, sending only the non-null parameters. */
  static String uri(String baseUrl, Map<String, String> params) {
    StringJoiner q = new StringJoiner("&");
    params.forEach(
        (k, v) -> {
          if (v != null) {
            q.add(k + "=" + URLEncoder.encode(v, StandardCharsets.UTF_8).replace("+", "%20"));
          }
        });
    return baseUrl + MATCH_PATH + (q.length() == 0 ? "" : "?" + q);
  }
}
