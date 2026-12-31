/*
 * Copyright © 2021-present Arcade Data Ltd (info@arcadedata.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * SPDX-FileCopyrightText: 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.server.http;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.function.java.JavaClassFunctionLibraryDefinition;
import com.arcadedb.query.search.VectorLeg;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.remote.RemoteDatabase;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

/**
 * Streamed (NDJSON) query answers over HTTP and through {@code RemoteDatabase}: the first row leaves before the last is
 * produced, and only statements that are provably read-only may be streamed.
 */
class HttpStreamingQueryIT {
  // Regression: #7306 the query endpoints buffered the whole result before the first byte
  /**
   * Issue #7306, part 1: the HTTP query endpoints buffered the whole result server-side before the first byte
   * reached the client, so a large result was fully resident in the server heap whether or not the client meant to
   * read it all.
   * <p>
   * The tests that matter here are the two that a buffered implementation cannot pass:
   * {@link #postQueryDeliversTheFirstRowBeforeTheLastIsProduced()} and its GET twin, which block the engine inside
   * the query and then require the first row to have already arrived. Every other test in this class would pass
   * against a "stream" that simply serialized everything and sent it in one write, which is precisely the
   * implementation the issue is about.
   * <p>
   * The rest pins what must NOT change: the {@code application/json} body of the same request, byte for byte.
   */
  @Nested
  class ServerStreaming extends BaseGraphServerTest {
    private static final String TYPE_NAME    = "Stream7306";
    private static final int    ROW_COUNT    = 12;
    private static final String NDJSON       = "application/x-ndjson";
    private static final String GATE_LIBRARY = "gate7306";

    /**
     * How long the client waits for the response to start. Sized to fail a buffered implementation quickly and
     * deterministically - the server would otherwise close the idle connection first and the failure would read as
     * a socket EOF - while being far longer than a working stream ever needs, which starts on the first row.
     */
    private static final Duration STREAM_OPEN_TIMEOUT = Duration.ofSeconds(20);

    /**
     * A SQL function that lets the test stop the engine in the middle of a result set. The first call returns
     * immediately - that is the row the client must receive - and every later call blocks until the test releases
     * it. Both latches are replaced per test method, since a {@link CountDownLatch} cannot be reset.
     */
    public static class StreamGate {
      static volatile CountDownLatch release      = new CountDownLatch(1);
      static volatile CountDownLatch firstRowDone = new CountDownLatch(1);
      static final    AtomicInteger  calls        = new AtomicInteger();

      static void reset() {
        release = new CountDownLatch(1);
        firstRowDone = new CountDownLatch(1);
        calls.set(0);
      }

      public static int hold() {
        final int call = calls.incrementAndGet();
        if (call == 1)
          return call;
        firstRowDone.countDown();
        try {
          // A generous bound: it exists so a broken run fails instead of hanging the suite, and it is never
          // reached on a working one, where the test releases the latch as soon as it has read the first row.
          if (!release.await(60, TimeUnit.SECONDS))
            throw new IllegalStateException("the streaming test never released the gate");
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException("interrupted while gating the stream", e);
        }
        return call;
      }
    }

    @Override
    protected void populateDatabase() {
      super.populateDatabase();

      final Database db = getDatabase(0);
      db.transaction(() -> {
        db.command("sql", "CREATE DOCUMENT TYPE " + TYPE_NAME + " BUCKETS 1");
        db.command("sql", "CREATE PROPERTY " + TYPE_NAME + ".idx INTEGER");
        db.command("sql", "CREATE PROPERTY " + TYPE_NAME + ".name STRING");
        for (int i = 0; i < ROW_COUNT; i++)
          db.newDocument(TYPE_NAME).set("idx", i).set("name", "row-" + i).save();
      });
    }

    // ───────────────────────────── the tests a buffered implementation fails ─────────────────────────────

    /**
     * The whole point of the feature. The query is gated so that the engine cannot produce row 2 until the test
     * says so; the test then requires row 1 to have already been delivered. A handler that serializes the result
     * before writing anything deadlocks here and the read times out, which is what makes this test able to fail.
     */
    @Test
    void postQueryDeliversTheFirstRowBeforeTheLastIsProduced() throws Exception {
      assertFirstRowArrivesWhileTheEngineIsBlocked(this::openGatedPostStream);
    }

    /**
     * The same property on the GET endpoint, which additionally has to have moved itself off the Undertow IO
     * thread to be able to write blocking output at all.
     */
    @Test
    void getQueryDeliversTheFirstRowBeforeTheLastIsProduced() throws Exception {
      assertFirstRowArrivesWhileTheEngineIsBlocked(this::openGatedGetStream);
    }

    private interface StreamOpener {
      HttpResponse<InputStream> open() throws Exception;
    }

    private void assertFirstRowArrivesWhileTheEngineIsBlocked(final StreamOpener opener) throws Exception {
      StreamGate.reset();
      registerGate();

      final ExecutorService reader = Executors.newSingleThreadExecutor();
      try {
        // The server does not send the response headers until the first flush, so a buffered implementation makes
        // this call itself block until the whole result is ready - which the gate prevents from ever happening.
        // Catch that here rather than letting it surface as an opaque socket EOF: the message is what tells the
        // next reader that the encoding regressed, not the connection.
        final HttpResponse<InputStream> response;
        try {
          response = opener.open();
        } catch (final IOException e) {
          fail("nothing reached the client while the engine was still producing the result: the response is "
              + "buffered, not streamed (" + e + ")");
          return;
        }
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("Content-Type").orElse("")).contains(NDJSON);

        final BufferedReader lines = new BufferedReader(
            new InputStreamReader(response.body(), StandardCharsets.UTF_8));

        // Wait until the engine is definitely parked inside row 2, so "the first row arrived" cannot be read as
        // "the query had already finished".
        assertThat(StreamGate.firstRowDone.await(60, TimeUnit.SECONDS))
            .as("the engine never reached the gated row")
            .isTrue();

        final Future<String> firstLine = reader.submit(lines::readLine);
        final String first;
        try {
          first = firstLine.get(30, TimeUnit.SECONDS);
        } catch (final TimeoutException e) {
          firstLine.cancel(true);
          StreamGate.release.countDown();
          fail("no row reached the client while the engine was still producing the result: the response is "
              + "buffered, not streamed");
          return;
        }

        assertThat(new JSONObject(first).getJSONObject("record").getInt("idx")).isEqualTo(0);

        // Let the rest of the result through and check the stream completes normally.
        StreamGate.release.countDown();
        final List<JSONObject> rest = readAll(lines);
        assertThat(rest).hasSize(ROW_COUNT); // ROW_COUNT-1 remaining records plus the trailer
        assertThat(rest.getLast().has("stats")).isTrue();
        assertThat(rest.getLast().getJSONObject("stats").getInt("returned")).isEqualTo(ROW_COUNT);

      } finally {
        StreamGate.release.countDown();
        reader.shutdownNow();
        unregisterGate();
      }
    }

    // ───────────────────────────── format, equivalence and back-compatibility ─────────────────────────────

    @Test
    void postQueryStreamsEveryRowFollowedByATrailer() throws Exception {
      final List<JSONObject> events = readAllEvents(postStream(
          "SELECT idx, name FROM " + TYPE_NAME + " ORDER BY idx", "query"));

      assertThat(events).hasSize(ROW_COUNT + 1);
      for (int i = 0; i < ROW_COUNT; i++)
        assertThat(events.get(i).getJSONObject("record").getInt("idx")).isEqualTo(i);

      final JSONObject stats = events.getLast().getJSONObject("stats");
      assertThat(stats.getInt("returned")).isEqualTo(ROW_COUNT);
      assertThat(stats.getBoolean("truncated")).isFalse();
    }

    @Test
    void postCommandStreamsEveryRowFollowedByATrailer() throws Exception {
      final List<JSONObject> events = readAllEvents(postStream(
          "SELECT idx, name FROM " + TYPE_NAME + " ORDER BY idx", "command"));

      assertThat(events).hasSize(ROW_COUNT + 1);
      assertThat(events.getLast().getJSONObject("stats").getInt("returned")).isEqualTo(ROW_COUNT);
    }

    @Test
    void getQueryStreamsEveryRowFollowedByATrailer() throws Exception {
      final List<JSONObject> events = readAllEvents(getStream(
          "SELECT idx, name FROM " + TYPE_NAME + " ORDER BY idx", null));

      assertThat(events).hasSize(ROW_COUNT + 1);
      assertThat(events.getLast().getJSONObject("stats").getInt("returned")).isEqualTo(ROW_COUNT);
    }

    /**
     * The streamed rows must be the buffered rows: a caller that switches encoding to bound its memory must not
     * have to change how it reads a row.
     */
    @Test
    void aStreamedRowIsTheSameObjectTheBufferedResponseWouldHaveCarried() throws Exception {
      final String command = "SELECT idx, name FROM " + TYPE_NAME + " ORDER BY idx";

      final JSONArray buffered = postBuffered(command).getJSONArray("result");
      final List<JSONObject> streamed = readAllEvents(postStream(command, "query"));

      assertThat(streamed).hasSize(buffered.length() + 1);
      for (int i = 0; i < buffered.length(); i++)
        assertThat(streamed.get(i).getJSONObject("record").toString())
            .isEqualTo(buffered.getJSONObject(i).toString());
    }

    /**
     * The regression the issue explicitly asks for: a request that does not negotiate the stream must receive the
     * body it always received. Pinned as the exact top-level shape, so a stray field added to the buffered
     * envelope fails here rather than in somebody's client.
     */
    @Test
    void theBufferedResponseShapeIsUnchanged() throws Exception {
      final JSONObject buffered = postBuffered("SELECT idx, name FROM " + TYPE_NAME + " ORDER BY idx");

      assertThat(buffered.keySet())
          .containsExactlyInAnyOrder("user", "result", "limit", "returned", "truncated");
      assertThat(buffered.getJSONArray("result").length()).isEqualTo(ROW_COUNT);
      assertThat(buffered.getInt("returned")).isEqualTo(ROW_COUNT);
      assertThat(buffered.getBoolean("truncated")).isFalse();

      final JSONObject firstRow = buffered.getJSONArray("result").getJSONObject(0);
      assertThat(firstRow.getInt("idx")).isEqualTo(0);
      assertThat(firstRow.getString("name")).isEqualTo("row-0");
    }

    /**
     * An {@code Accept} naming anything else - including a type the server does know, and including no header at
     * all - keeps the buffered encoding. Negotiation that leaked would break every existing client.
     */
    @Test
    void anUnrelatedAcceptHeaderStillGetsTheBufferedBody() throws Exception {
      final HttpResponse<String> response = send(postRequest(
          "SELECT idx FROM " + TYPE_NAME, "query", "text/plain, application/json"));

      assertThat(response.statusCode()).isEqualTo(200);
      assertThat(response.headers().firstValue("Content-Type").orElse("")).contains("application/json");
      assertThat(new JSONObject(response.body()).getJSONArray("result").length()).isEqualTo(ROW_COUNT);
    }

    @Test
    void truncationIsReportedInTheTrailer() throws Exception {
      final List<JSONObject> events = readAllEvents(postStream(
          "SELECT idx FROM " + TYPE_NAME + " ORDER BY idx", "query", 3, null));

      assertThat(events).hasSize(4);
      final JSONObject stats = events.getLast().getJSONObject("stats");
      assertThat(stats.getInt("limit")).isEqualTo(3);
      assertThat(stats.getInt("returned")).isEqualTo(3);
      assertThat(stats.getBoolean("truncated")).isTrue();
    }

    /**
     * The two aggregating serializers have no row stream to give: they accumulate the whole result into one
     * document. Refusing with a 400 that names the alternative is the honest answer - emitting the aggregate as a
     * single line would stream nothing while claiming to.
     */
    @Test
    void theGraphAndStudioSerializersAreRefusedForStreaming() throws Exception {
      for (final String serializer : List.of("graph", "studio")) {
        final HttpResponse<String> response = send(postRequest(
            "SELECT FROM " + TYPE_NAME, "query", NDJSON, null, serializer));

        assertThat(response.statusCode()).as("serializer %s", serializer).isEqualTo(400);
        assertThat(response.body()).contains("has no row stream");
      }
    }

    /**
     * The envelope properties the stream has no room for are refused rather than silently dropped. A caller that
     * asked for the plan and got a plain row stream would have to notice the absence to find out.
     */
    @Test
    void aRequestForTheEnvelopePropertiesIsRefusedRatherThanSilentlyStripped() throws Exception {
      final HttpRequest profiled = HttpRequest.newBuilder()
          .uri(URI.create(baseUrl() + "/command/" + getDatabaseName()))
          .timeout(STREAM_OPEN_TIMEOUT)
          .header("Authorization", authorization())
          .header("Content-Type", "application/json")
          .header("Accept", NDJSON)
          .POST(HttpRequest.BodyPublishers.ofString(new JSONObject()
              .put("language", "sql")
              .put("command", "SELECT idx FROM " + TYPE_NAME)
              .put("profileExecution", "detailed").toString()))
          .build();

      final HttpResponse<String> response = send(profiled);
      assertThat(response.statusCode()).isEqualTo(400);
      assertThat(response.body()).contains("'profileExecution'");

      final HttpResponse<String> explained = send(postRequest("EXPLAIN SELECT idx FROM " + TYPE_NAME, "command", NDJSON));
      assertThat(explained.statusCode()).isEqualTo(400);
      assertThat(explained.body()).contains("EXPLAIN produces a plan");
    }

    /**
     * The ceiling refuses a request only when it actually cut the result short - the same rule
     * {@code serializeResultSetBounded} applies to the buffered encoding. It matters that this is not stricter:
     * the stated cap is raised to the query's own plan LIMIT, so a query carrying a large LIMIT that returns few
     * rows states a cap above the ceiling on every request. Refusing those would make the two encodings disagree
     * about the same query.
     */
    @Test
    void aCapAboveTheCeilingIsStreamedInFullWhenTheCeilingDoesNotActuallyTruncate() throws Exception {
      final int ceiling = ROW_COUNT + 8;
      getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_HTTP_QUERY_MAX_RESULT_ROWS, ceiling);
      try {
        // States a cap far above the ceiling, but the query only has ROW_COUNT rows to give, so nothing is cut.
        final List<JSONObject> events = readAllEvents(postStream(
            "SELECT idx FROM " + TYPE_NAME + " ORDER BY idx", "query", ceiling + 100));

        assertThat(events).hasSize(ROW_COUNT + 1);
        final JSONObject stats = events.getLast().getJSONObject("stats");
        assertThat(stats.getInt("returned")).isEqualTo(ROW_COUNT);
        assertThat(stats.getBoolean("truncated")).isFalse();
      } finally {
        resetCeiling();
      }
    }

    /**
     * When the ceiling does cut the stream short, the refusal still has to reach the caller - but a 413 cannot be
     * sent once a 200 is on the wire. It goes in band as an {@code error} event, and the {@code stats} trailer is
     * withheld, which is what distinguishes it from a stream that ended on its own.
     */
    @Test
    void aCeilingThatTruncatesIsReportedInBandWithNoTrailer() throws Exception {
      final int ceiling = 5;
      getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_HTTP_QUERY_MAX_RESULT_ROWS, ceiling);
      try {
        final List<JSONObject> events = readAllEvents(postStream(
            "SELECT idx FROM " + TYPE_NAME + " ORDER BY idx", "query", ceiling + 100));

        // The rows that fit, then the refusal - and no trailer.
        assertThat(events).hasSize(ceiling + 1);
        assertThat(events.stream().anyMatch(e -> e.has("stats"))).isFalse();

        final JSONObject error = events.getLast().getJSONObject("error");
        assertThat(error.getString("message")).contains("maximum of " + ceiling + " rows");
      } finally {
        resetCeiling();
      }
    }

    private void resetCeiling() {
      getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_HTTP_QUERY_MAX_RESULT_ROWS,
          GlobalConfiguration.SERVER_HTTP_QUERY_MAX_RESULT_ROWS.getDefValue());
    }

    /**
     * A streamed response starts before the transaction commits, so a statement that writes cannot be streamed
     * soundly: a failure part-way through cannot un-send the 200, and the auto-commit wrapper would commit
     * whatever the half-executed statement had already written. Refused up front, while a refusal can still be a
     * status code.
     */
    /**
     * BACKUP DATABASE is the one statement that answers {@code isIdempotent()} true while writing: it mutates no
     * record, so it conflicts with nothing, but it writes a whole archive to the server filesystem. Gating streaming
     * on idempotency alone let it through, where a retry of the auto-commit wrapper would re-run the whole backup
     * and stream into an exchange already closed. The gate reads the statement's declared operation types instead,
     * so this is refused for the same reason an UPDATE is (issue #7306, code review).
     */
    @Test
    void backupDatabaseIsRefusedOnTheStreamingEncodingThoughItIsIdempotent() throws Exception {
      final HttpResponse<String> response = send(postRequest("BACKUP DATABASE", "command", NDJSON));

      assertThat(response.statusCode()).isEqualTo(400);
      assertThat(response.body()).contains("read-only statement");
    }

    /**
     * The buffered encoding reports the cap the caller stated, refusing outright only when the ceiling actually cut
     * the result. The stream used to report the post-ceiling value instead, so the same untruncated query described
     * itself differently depending on how it was asked for (code review).
     */
    @Test
    void theTrailerReportsTheStatedLimitAsTheBufferedEncodingDoes() throws Exception {
      getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_HTTP_QUERY_MAX_RESULT_ROWS, 50);
      try {
        final String command = "SELECT FROM " + TYPE_NAME + " LIMIT 1000000";

        final JSONObject buffered = postBuffered(command);
        final JSONObject trailer = readAllEvents(postStream(command, "query")).getLast().getJSONObject("stats");

        // Neither was truncated - the type holds far fewer rows than the ceiling - so the two encodings must agree.
        assertThat(buffered.getBoolean("truncated")).isFalse();
        assertThat(trailer.getBoolean("truncated")).isFalse();
        assertThat(trailer.getInt("limit")).isEqualTo(buffered.getInt("limit"));
      } finally {
        resetCeiling();
      }
    }

    @Test
    void aStatementThatWritesIsRefusedOnTheStreamingEncoding() throws Exception {
      final HttpResponse<String> response = send(postRequest(
          "UPDATE " + TYPE_NAME + " SET touched = true RETURN AFTER", "command", NDJSON));

      assertThat(response.statusCode()).isEqualTo(400);
      assertThat(response.body()).contains("read-only statement");

      // And the refusal is real: nothing was written.
      final JSONArray rows = postBuffered("SELECT count(*) AS n FROM " + TYPE_NAME + " WHERE touched = true")
          .getJSONArray("result");
      assertThat(rows.getJSONObject(0).getInt("n")).isZero();
    }

    /**
     * {@code q=0} is how RFC 9110 spells "not acceptable", not a weak preference. A client that lists the stream
     * only to exclude it must get the buffered body, which a bare substring match over the header would not give.
     */
    @Test
    void anExplicitlyRejectedNdJsonTypeIsNotStreamed() throws Exception {
      final HttpResponse<String> response = send(postRequest("SELECT idx FROM " + TYPE_NAME, "query",
          "application/json, " + NDJSON + ";q=0"));

      assertThat(response.statusCode()).isEqualTo(200);
      assertThat(response.headers().firstValue("Content-Type").orElse("")).contains("application/json");
      assertThat(new JSONObject(response.body()).has("result")).isTrue();
    }

    /**
     * The counterpart: naming the type alongside another one, without excluding it, still selects the stream.
     */
    @Test
    void ndJsonListedAmongOtherAcceptedTypesIsStreamed() throws Exception {
      final HttpResponse<String> response = send(postRequest("SELECT idx FROM " + TYPE_NAME, "query",
          "application/json, " + NDJSON + ";q=0.9"));

      assertThat(response.statusCode()).isEqualTo(200);
      assertThat(response.headers().firstValue("Content-Type").orElse("")).contains(NDJSON);
    }

    // ───────────────────────────── plumbing ─────────────────────────────

    private void registerGate() throws Exception {
      getServerDatabase(0, getDatabaseName()).getSchema()
          .registerFunctionLibrary(new JavaClassFunctionLibraryDefinition(GATE_LIBRARY, StreamGate.class));
    }

    private void unregisterGate() {
      try {
        getServerDatabase(0, getDatabaseName()).getSchema().unregisterFunctionLibrary(GATE_LIBRARY);
      } catch (final Exception ignored) {
        // The library may already be gone if the test failed before registering it; nothing to undo.
      }
    }

    /**
     * The gated query carries no ORDER BY on purpose. A sort has to drain the whole result set before it can emit
     * anything, so the engine would park inside the gate before the first row could leave and the test would be
     * measuring the sort rather than the encoding. The type is created with a single bucket, so the rows come back
     * in insertion order without one.
     */
    private String gatedQuery() {
      return "SELECT idx, `" + GATE_LIBRARY + ".hold`() AS gate FROM " + TYPE_NAME;
    }

    private HttpResponse<InputStream> openGatedPostStream() throws Exception {
      return postStream(gatedQuery(), "query");
    }

    private HttpResponse<InputStream> openGatedGetStream() throws Exception {
      return getStream(gatedQuery(), null);
    }

    private String baseUrl() {
      return "http://localhost:" + getServer(0).getHttpServer().getPort() + "/api/v1";
    }

    private static String authorization() {
      return "Basic " + Base64.getEncoder()
          .encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8));
    }

    private HttpRequest postRequest(final String command, final String operation, final String accept) {
      return postRequest(command, operation, accept, null, null);
    }

    private HttpRequest postRequest(final String command, final String operation, final String accept,
        final Integer limit, final String serializer) {
      final JSONObject payload = new JSONObject().put("language", "sql").put("command", command);
      if (limit != null)
        payload.put("limit", limit);
      if (serializer != null)
        payload.put("serializer", serializer);

      final HttpRequest.Builder builder = HttpRequest.newBuilder()
          .uri(URI.create(baseUrl() + "/" + operation + "/" + getDatabaseName()))
          .timeout(STREAM_OPEN_TIMEOUT)
          .header("Authorization", authorization())
          .header("Content-Type", "application/json")
          .POST(HttpRequest.BodyPublishers.ofString(payload.toString()));
      if (accept != null)
        builder.header("Accept", accept);
      return builder.build();
    }

    private HttpResponse<InputStream> postStream(final String command, final String operation) throws Exception {
      return postStream(command, operation, null, null);
    }

    private HttpResponse<InputStream> postStream(final String command, final String operation, final Integer limit)
        throws Exception {
      return postStream(command, operation, limit, null);
    }

    private HttpResponse<InputStream> postStream(final String command, final String operation, final Integer limit,
        final String serializer) throws Exception {
      return newClient().send(postRequest(command, operation, NDJSON, limit, serializer),
          HttpResponse.BodyHandlers.ofInputStream());
    }

    private HttpResponse<InputStream> getStream(final String command, final Integer limit) throws Exception {
      // URLEncoder targets application/x-www-form-urlencoded, where a space is '+'. This is a path segment,
      // where '+' is a literal plus and the space has to be %20 - otherwise the server parses a different query
      // and answers 400.
      String url = baseUrl() + "/query/" + getDatabaseName() + "/sql/"
          + URLEncoder.encode(command, StandardCharsets.UTF_8).replace("+", "%20");
      if (limit != null)
        url += "?limit=" + limit;
      final HttpRequest request = HttpRequest.newBuilder()
          .uri(URI.create(url))
          .timeout(STREAM_OPEN_TIMEOUT)
          .header("Authorization", authorization())
          .header("Accept", NDJSON)
          .GET()
          .build();
      return newClient().send(request, HttpResponse.BodyHandlers.ofInputStream());
    }

    private JSONObject postBuffered(final String command) throws Exception {
      final HttpResponse<String> response = send(postRequest(command, "query", null));
      assertThat(response.statusCode()).isEqualTo(200);
      return new JSONObject(response.body());
    }

    private HttpResponse<String> send(final HttpRequest request) throws Exception {
      return newClient().send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static HttpClient newClient() {
      return HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(30)).build();
    }

    private List<JSONObject> readAllEvents(final HttpResponse<InputStream> response) throws Exception {
      assertThat(response.statusCode()).isEqualTo(200);
      assertThat(response.headers().firstValue("Content-Type").orElse("")).contains(NDJSON);
      try (final BufferedReader reader = new BufferedReader(
          new InputStreamReader(response.body(), StandardCharsets.UTF_8))) {
        return readAll(reader);
      }
    }

    private static List<JSONObject> readAll(final BufferedReader reader) throws Exception {
      final List<JSONObject> events = new ArrayList<>();
      String line;
      while ((line = reader.readLine()) != null)
        if (!line.isBlank())
          events.add(new JSONObject(line));
      return events;
    }
  }

  // Regression: #7306 streaming and vector search through RemoteDatabase
  /**
   * Issue #7306, client side: a feature that exists only on the wire is invisible. These tests drive both halves
   * of the issue through {@code RemoteDatabase}, which is what an application actually holds.
   */
  @Nested
  class RemoteDatabaseStreamingAndVector extends BaseGraphServerTest {
    private static final String TYPE_NAME   = "RemoteStream7306";
    private static final int    ROW_COUNT   = 25;
    private static final String DENSE_TYPE  = "RemoteVec7306";
    private static final String DENSE_INDEX = "RemoteVec7306[embedding]";
    private static final String DOC_INDEX   = "RemoteVec7306[text]";

    @Override
    protected void populateDatabase() {
      super.populateDatabase();

      final Database db = getDatabase(0);
      db.transaction(() -> {
        db.command("sql", "CREATE DOCUMENT TYPE " + TYPE_NAME + " BUCKETS 1");
        db.command("sql", "CREATE PROPERTY " + TYPE_NAME + ".idx INTEGER");
        for (int i = 0; i < ROW_COUNT; i++)
          db.newDocument(TYPE_NAME).set("idx", i).save();

        db.command("sql", "CREATE DOCUMENT TYPE " + DENSE_TYPE + " BUCKETS 1");
        db.command("sql", "CREATE PROPERTY " + DENSE_TYPE + ".name STRING");
        db.command("sql", "CREATE PROPERTY " + DENSE_TYPE + ".text STRING");
        db.command("sql", "CREATE PROPERTY " + DENSE_TYPE + ".embedding ARRAY_OF_FLOATS");
        db.command("sql", "CREATE INDEX ON " + DENSE_TYPE + " (embedding) LSM_VECTOR "
            + "METADATA { dimensions: 3, similarity: 'COSINE' }");
        db.command("sql", "CREATE INDEX ON " + DENSE_TYPE + " (text) FULL_TEXT");

        db.newDocument(DENSE_TYPE).set("name", "near").set("text", "alpha beta")
            .set("embedding", new float[] { 1.0f, 0.0f, 0.0f }).save();
        db.newDocument(DENSE_TYPE).set("name", "far").set("text", "gamma delta")
            .set("embedding", new float[] { 0.0f, 1.0f, 0.0f }).save();
      });
    }

    private RemoteDatabase remote() {
      return new RemoteDatabase("localhost", getServer(0).getHttpServer().getPort(), getDatabaseName(), "root",
          DEFAULT_PASSWORD_FOR_TESTS);
    }

    /**
     * The streamed rows must be the buffered rows. A driver whose two encodings disagree about the value of a
     * column would be worse than having only one.
     */
    @Test
    void queryStreamReturnsTheSameRowsAsTheBufferedQuery() {
      try (final RemoteDatabase database = remote()) {
        final String query = "SELECT idx FROM " + TYPE_NAME + " ORDER BY idx";

        final List<Integer> buffered = new ArrayList<>();
        try (final ResultSet rs = database.query("sql", query)) {
          while (rs.hasNext())
            buffered.add(rs.next().getProperty("idx"));
        }

        final List<Integer> streamed = new ArrayList<>();
        try (final ResultSet rs = database.queryStream("sql", query, Map.of())) {
          while (rs.hasNext())
            streamed.add(rs.next().getProperty("idx"));
        }

        assertThat(streamed).hasSize(ROW_COUNT).isEqualTo(buffered);
      }
    }

    /**
     * Parameters have to reach the streamed request, or half the API is unusable.
     */
    @Test
    void queryStreamPassesNamedParameters() {
      try (final RemoteDatabase database = remote()) {
        try (final ResultSet rs = database.queryStream("sql",
            "SELECT idx FROM " + TYPE_NAME + " WHERE idx >= :from ORDER BY idx", Map.of("from", ROW_COUNT - 3))) {
          final List<Integer> rows = new ArrayList<>();
          while (rs.hasNext())
            rows.add(rs.next().getProperty("idx"));
          assertThat(rows).containsExactly(ROW_COUNT - 3, ROW_COUNT - 2, ROW_COUNT - 1);
        }
      }
    }

    /**
     * The result set owns the connection until it is exhausted or closed. Closing early must not throw and must not
     * leave the caller unable to issue the next request on the same driver.
     */
    @Test
    void aStreamedResultSetCanBeAbandonedEarly() {
      try (final RemoteDatabase database = remote()) {
        try (final ResultSet rs = database.queryStream("sql", "SELECT idx FROM " + TYPE_NAME, Map.of())) {
          assertThat(rs.hasNext()).isTrue();
          final Result first = rs.next();
          assertThat(first.<Integer>getProperty("idx")).isNotNull();
        }

        // The driver is still usable afterwards.
        try (final ResultSet rs = database.query("sql", "SELECT count(*) AS total FROM " + TYPE_NAME)) {
          assertThat(rs.next().<Number>getProperty("total").intValue()).isEqualTo(ROW_COUNT);
        }
      }
    }

    /**
     * A failure that the server can still answer with a status code must reach the caller as the typed exception
     * the buffered path produces, not as a stream that simply ends.
     */
    @Test
    void aStreamedQueryThatCannotParseIsReportedAsAnError() {
      try (final RemoteDatabase database = remote()) {
        assertThatThrownBy(() -> database.queryStream("sql", "SELECT FROM NoSuchType7306", Map.of()))
            .hasMessageContaining("NoSuchType7306");
      }
    }

    @Test
    void commandStreamStreamsTheRowsOfACommand() {
      try (final RemoteDatabase database = remote()) {
        try (final ResultSet rs = database.commandStream("sql",
            "SELECT idx FROM " + TYPE_NAME + " ORDER BY idx", Map.of())) {
          int count = 0;
          while (rs.hasNext()) {
            rs.next();
            count++;
          }
          assertThat(count).isEqualTo(ROW_COUNT);
        }
      }
    }

    // ───────────────────────────── vector ─────────────────────────────

    @Test
    void vectorSearchReachesTheNewEndpoint() {
      try (final RemoteDatabase database = remote()) {
        final JSONObject response = database.vectorSearch(new JSONObject()
            .put("indexName", DENSE_INDEX)
            .put("queryVector", new JSONArray(List.of(1.0, 0.0, 0.0)))
            .put("k", 2));

        assertThat(response.getString("indexName")).isEqualTo(DENSE_INDEX);
        assertThat(response.getInt("count")).isEqualTo(2);
        assertThat(response.getJSONArray("results").getJSONObject(0)
            .getJSONObject("properties").getString("name")).isEqualTo("near");
      }
    }

    @Test
    void fullTextSearchReachesTheNewEndpoint() {
      try (final RemoteDatabase database = remote()) {
        final JSONObject response = database.fullTextSearch(new JSONObject()
            .put("indexName", DOC_INDEX)
            .put("queryText", "gamma"));

        assertThat(response.getInt("count")).isEqualTo(1);
        assertThat(response.getJSONArray("results").getJSONObject(0)
            .getJSONObject("properties").getString("name")).isEqualTo("far");
      }
    }

    @Test
    void hybridSearchReachesTheNewEndpoint() {
      try (final RemoteDatabase database = remote()) {
        final JSONObject response = database.hybridSearch(new JSONObject()
            .put("vectorIndexName", DENSE_INDEX)
            .put("queryVector", new JSONArray(List.of(1.0, 0.0, 0.0)))
            .put("fulltextQuery", "gamma")
            .put("fulltextIndexName", DOC_INDEX)
            .put("k", 2));

        assertThat(response.getBoolean("fused")).isTrue();
        assertThat(response.getJSONObject("legs").keySet()).contains("vector", "fulltext");
      }
    }

    /**
     * A bound crossed on the client must arrive as the server's own message, not as a generic remote failure: the
     * point of sharing the implementation is that the caller reads the same explanation on every surface.
     */
    @Test
    void aBoundCrossedOverTheDriverCarriesTheServersMessage() {
      try (final RemoteDatabase database = remote()) {
        assertThatThrownBy(() -> database.vectorSearch(new JSONObject()
            .put("indexName", DENSE_INDEX)
            .put("queryVector", new JSONArray(List.of(1.0, 0.0, 0.0)))
            .put("k", VectorLeg.MAX_K + 1)))
            .hasMessageContaining("'k' must be between 1 and " + VectorLeg.MAX_K);
      }
    }
  }

  // Regression: #7571 streamed GET /query had no read-only gate
  /**
   * Issue #7571: three operations advertise {@code application/x-ndjson} under their 200, and only two of them
   * refused a statement that is not provably read-only before it ran.
   * {@code PostCommandHandler.requireStreamableStatement()} was private to that class, and {@code GetQueryHandler}
   * is a sibling under {@code AbstractQueryHandler} rather than a subclass, so the GET operation reached
   * {@code database.query()} with nothing but {@code SQLQueryEngine}'s idempotency check standing in for the gate.
   * <p>
   * That check is strictly weaker. {@code BackupDatabaseStatement.isIdempotent()} answers true - it mutates no
   * record - while {@code getOperationTypes()} reports {@code {READ, CREATE}} for the archive it writes to the
   * server filesystem. It is the only SQL statement in that intersection, which is why it is the statement that
   * made the asymmetry observable: refused with 400 at {@code POST /command}, streamed happily at {@code GET /query}.
   * <p>
   * Every assertion below is written as a comparison between the GET operation and its POST twin rather than as a
   * bare status check, because "all three operations promise the same thing" is the property the issue is about. A
   * test that only asserted 400 on GET would still pass if the two POST operations later diverged the other way.
   */
  @Nested
  class GetQueryReadOnlyGate extends BaseGraphServerTest {
    private static final String   TYPE_NAME    = "Gate7571";
    private static final int      ROW_COUNT    = 6;
    private static final String   NDJSON       = "application/x-ndjson";
    private static final Duration TIMEOUT      = Duration.ofSeconds(30);

    @Override
    protected void populateDatabase() {
      super.populateDatabase();

      final Database db = getDatabase(0);
      db.transaction(() -> {
        db.command("sql", "CREATE DOCUMENT TYPE " + TYPE_NAME + " BUCKETS 1");
        db.command("sql", "CREATE PROPERTY " + TYPE_NAME + ".idx INTEGER");
        for (int i = 0; i < ROW_COUNT; i++)
          db.newDocument(TYPE_NAME).set("idx", i).save();
      });
    }

    /**
     * The statement from the issue. It is idempotent, so {@code SQLQueryEngine.query()} - the only thing that
     * guarded the GET operation before this fix - lets it through and the backup runs while the response streams.
     * The gate reads the declared operation types instead and refuses it, the way the POST operation always did.
     */
    @Test
    void getQueryRefusesToStreamBackupDatabaseExactlyAsPostCommandDoes() throws Exception {
      final HttpResponse<String> viaGet = send(getRequest("BACKUP DATABASE", NDJSON));
      final HttpResponse<String> viaPost = send(postRequest("BACKUP DATABASE", "command", NDJSON));

      assertThat(viaGet.statusCode())
          .as("BACKUP DATABASE writes an archive to the server filesystem; it must not stream from GET /query "
              + "when POST /command refuses it, answered %s", viaGet.body())
          .isEqualTo(400);
      assertThat(viaGet.body()).contains("read-only statement");
      assertThat(viaGet.body())
          .as("the gate has to run before the statement, not after: a body carrying 'backupFile' would mean the "
              + "archive was already on disk by the time the refusal was decided")
          .doesNotContain("backupFile");

      assertThat(viaPost.statusCode()).as("the POST twin must still refuse it").isEqualTo(400);
      assertThat(viaGet.statusCode())
          .as("the two operations advertise the same media type under their 200, so they must answer the same "
              + "statement the same way")
          .isEqualTo(viaPost.statusCode());
    }

    /**
     * A statement that writes was already refused on GET, but by {@code QueryNotIdempotentException} mapped to a
     * generic "Query is not idempotent" 400 - a different message from the one the POST operations send, for a
     * reason that has nothing to do with the encoding. After the fix the streaming gate reaches it first, so a
     * client gets the same actionable message ("request the buffered encoding") from all three operations.
     */
    @Test
    void getQueryRefusesAWritingStatementWithTheSameMessageThePostOperationsSend() throws Exception {
      final String update = "UPDATE " + TYPE_NAME + " SET touched = true RETURN AFTER";

      final HttpResponse<String> viaGet = send(getRequest(update, NDJSON));
      final HttpResponse<String> viaPost = send(postRequest(update, "query", NDJSON));

      assertThat(viaGet.statusCode()).isEqualTo(400);
      assertThat(viaGet.body())
          .as("the refusal must name the encoding as the reason and the buffered alternative as the remedy, "
              + "not merely report that the statement is not idempotent")
          .contains("read-only statement");
      assertThat(viaPost.statusCode()).isEqualTo(400);
      assertThat(viaPost.body()).contains("read-only statement");

      // And the refusal is real on the GET path too: nothing was written.
      assertThat(countTouched()).isZero();
    }

    /**
     * The gate reads the statement's declared operation types, which are a property of the parsed statement and
     * not of the command text, so the spelling of the verb cannot get past it. Checked because the cheap
     * alternative - matching the text - is what a reviewer would reach for, and it would pass a bare
     * "BACKUP DATABASE" test while admitting every one of these.
     */
    @Test
    void theGateReadsTheParsedStatementSoNoSpellingOfBackupGetsThrough() throws Exception {
      for (final String spelling : List.of("backup database", "BaCkUp   DaTaBaSe", "  BACKUP DATABASE  ")) {
        final HttpResponse<String> response = send(getRequest(spelling, NDJSON));

        assertThat(response.statusCode()).as("spelling '%s' answered %s", spelling, response.body()).isEqualTo(400);
        assertThat(response.body()).contains("read-only statement");
        assertThat(response.body()).doesNotContain("backupFile");
      }
    }

    /**
     * The gate's {@code catch (Exception e)} arm - "not provably read-only" includes "this language could not
     * analyze it". A statement the SQL parser rejects reaches it, because {@code analyze()} parses before it can
     * classify. Pinned for two reasons.
     * <p>
     * It is the one branch of the relocated method the other tests do not reach, and an uncovered catch arm in a
     * refusal gate is the branch that silently stops refusing.
     * <p>
     * And it records a real consequence of the safe reading, which a reader of the 400 would otherwise find
     * surprising: a streamed request whose statement does not parse is answered with the gate's message rather
     * than the parser's, so the caller is told the encoding is unavailable rather than where the syntax error is.
     * That is pre-existing on the two POST operations - {@code POST /command} has answered this way since #7306 -
     * and this PR extends it to GET rather than inventing it. The buffered encoding still reports the parse
     * error itself, which is asserted here so the difference is a documented contrast and not a discovery.
     */
    @Test
    void aStatementThatCannotBeAnalyzedIsRefusedByTheGateRatherThanStreamed() throws Exception {
      final String malformed = "SELCT idx FROM " + TYPE_NAME;

      final HttpResponse<String> streamed = send(getRequest(malformed, NDJSON));
      assertThat(streamed.statusCode()).as("answered %s", streamed.body()).isEqualTo(400);
      assertThat(streamed.body())
          .as("a statement whose analysis throws is not provably read-only, so the gate refuses it before the "
              + "engine is asked to run it")
          .contains("read-only statement");

      // The buffered encoding is not gated, so the same statement still reaches the parser and the caller gets
      // the actual syntax error. Asserted as a contrast: only the negotiated encoding changes the message.
      final HttpResponse<String> buffered = send(getRequest(malformed, "application/json"));
      assertThat(buffered.statusCode()).isEqualTo(400);
      assertThat(buffered.body())
          .as("the buffered encoding reports the parse failure itself, not the streaming restriction")
          .doesNotContain("read-only statement");
    }

    /**
     * The gate is scoped to the streaming encoding and must stay there. A read that was streamable before is
     * still streamed, and the buffered encoding of {@code POST /command} still runs what the stream turns away -
     * which is what makes the refusal a redirection to a working alternative rather than a loss of function.
     * {@code GET /query} answers from the database alone, so it refuses a backup in either encoding.
     */
    @Test
    void theGateChangesNothingForAReadOrForTheBufferedEncoding() throws Exception {
      final HttpResponse<String> streamedRead = send(getRequest("SELECT idx FROM " + TYPE_NAME, NDJSON));
      assertThat(streamedRead.statusCode())
          .as("a plain SELECT is provably read-only and must still stream, answered %s", streamedRead.body())
          .isEqualTo(200);
      assertThat(streamedRead.headers().firstValue("Content-Type").orElse("")).contains(NDJSON);
      assertThat(streamedRead.body().lines().filter(l -> !l.isBlank()).count())
          .as("every row plus the trailer")
          .isEqualTo(ROW_COUNT + 1);

      // The buffered encoding is not gated: BACKUP DATABASE over 'Accept: application/json' still runs with POST.
      final HttpResponse<String> bufferedBackup = send(postRequest("BACKUP DATABASE", "command", "application/json"));
      assertThat(bufferedBackup.statusCode())
          .as("the buffered encoding must keep accepting the statement the stream refuses, answered %s",
              bufferedBackup.body())
          .isEqualTo(200);

      final HttpResponse<String> getBackup = send(getRequest("BACKUP DATABASE", "application/json"));
      assertThat(getBackup.statusCode())
          .as("GET /query answers from the database alone, answered %s", getBackup.body())
          .isEqualTo(400);
    }

    private int countTouched() throws Exception {
      final HttpResponse<String> response = send(postRequest(
          "SELECT count(*) AS n FROM " + TYPE_NAME + " WHERE touched = true", "query", "application/json"));
      assertThat(response.statusCode()).isEqualTo(200);
      return new JSONObject(response.body()).getJSONArray("result").getJSONObject(0).getInt("n");
    }

    private String baseUrl() {
      return "http://localhost:" + getServer(0).getHttpServer().getPort() + "/api/v1";
    }

    private static String authorization() {
      return "Basic " + Base64.getEncoder()
          .encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8));
    }

    private HttpRequest getRequest(final String command, final String accept) {
      return getRequest(command, accept, "sql");
    }

    private HttpRequest getRequest(final String command, final String accept, final String language) {
      // URLEncoder targets application/x-www-form-urlencoded, where a space is '+'. This is a path segment, where
      // '+' is a literal plus and the space has to be %20 - otherwise the server parses a different statement and
      // answers 400 for a reason that has nothing to do with the gate under test.
      final String url = baseUrl() + "/query/" + getDatabaseName() + "/" + language + "/"
          + URLEncoder.encode(command, StandardCharsets.UTF_8).replace("+", "%20");
      return HttpRequest.newBuilder()
          .uri(URI.create(url))
          .timeout(TIMEOUT)
          .header("Authorization", authorization())
          .header("Accept", accept)
          .GET()
          .build();
    }

    private HttpRequest postRequest(final String command, final String operation, final String accept) {
      return HttpRequest.newBuilder()
          .uri(URI.create(baseUrl() + "/" + operation + "/" + getDatabaseName()))
          .timeout(TIMEOUT)
          .header("Authorization", authorization())
          .header("Content-Type", "application/json")
          .header("Accept", accept)
          .POST(HttpRequest.BodyPublishers.ofString(
              new JSONObject().put("language", "sql").put("command", command).toString()))
          .build();
    }

    private HttpResponse<String> send(final HttpRequest request) throws Exception {
      return HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(30)).build()
          .send(request, HttpResponse.BodyHandlers.ofString());
    }
  }
}
