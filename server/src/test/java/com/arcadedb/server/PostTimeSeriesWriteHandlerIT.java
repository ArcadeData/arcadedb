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
package com.arcadedb.server;

import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.zip.DeflaterOutputStream;
import java.util.zip.GZIPOutputStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration test for InfluxDB Line Protocol ingestion via HTTP.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class PostTimeSeriesWriteHandlerIT extends BaseGraphServerTest {

  @Test
  void ingestLineProtocol() throws Exception {
    testEachServer(serverIndex -> {
      // Create a TimeSeries type
      command(serverIndex,
          "CREATE TIMESERIES TYPE weather TIMESTAMP ts TAGS (location STRING) FIELDS (temperature DOUBLE)");

      // Post InfluxDB Line Protocol data
      final String lineProtocol = """
          weather,location=us-east temperature=22.5 1000
          weather,location=us-west temperature=18.3 2000
          weather,location=us-east temperature=23.1 3000
          """;

      final int statusCode = postLineProtocol(serverIndex, lineProtocol, "ms");
      assertThat(statusCode).isEqualTo(204);

      // Verify data was inserted
      final JSONObject result = executeCommand(serverIndex, "sql", "SELECT FROM weather");
      assertThat(result).isNotNull();
      final JSONArray records = result.getJSONObject("result").getJSONArray("records");
      assertThat(records.length()).isEqualTo(3);
    });
  }

  @Test
  void ingestWithNanoPrecision() throws Exception {
    testEachServer(serverIndex -> {
      command(serverIndex,
          "CREATE TIMESERIES TYPE cpu TIMESTAMP ts TAGS (host STRING) FIELDS (usage DOUBLE)");

      // Nanosecond timestamps
      final String lineProtocol = "cpu,host=server1 usage=55.3 1000000000\ncpu,host=server2 usage=72.1 2000000000\n";

      final int statusCode = postLineProtocol(serverIndex, lineProtocol, "ns");
      assertThat(statusCode).isEqualTo(204);

      final JSONObject result = executeCommand(serverIndex, "sql", "SELECT FROM cpu");
      assertThat(result).isNotNull();
      final JSONArray records = result.getJSONObject("result").getJSONArray("records");
      assertThat(records.length()).isEqualTo(2);
    });
  }

  /** Issue #16151: the backslashes of a Windows path were removed from the stored value behind a 204. */
  @Test
  void theBackslashesOfAPathAreStored() throws Exception {
    testEachServer(serverIndex -> {
      command(serverIndex, "CREATE TIMESERIES TYPE disk16151 TIMESTAMP ts TAGS (path STRING) FIELDS (note STRING, free LONG)");

      assertThat(postLineProtocol(serverIndex, "disk16151,path=C:\\Users\\foo note=\"D:\\Temp\",free=1i 1000\n", "ms")).isEqualTo(204);

      final JSONArray records = executeCommand(serverIndex, "sql", "SELECT FROM disk16151").getJSONObject("result")
          .getJSONArray("records");
      assertThat(records.length()).isEqualTo(1);
      assertThat(records.getJSONObject(0).getString("path")).isEqualTo("C:\\Users\\foo");
      assertThat(records.getJSONObject(0).getString("note")).isEqualTo("D:\\Temp");
    });
  }

  @Test
  void emptyBody() throws Exception {
    testEachServer(serverIndex -> {
      final int statusCode = postLineProtocol(serverIndex, "", "ms");
      assertThat(statusCode).isEqualTo(400);
    });
  }

  /**
   * Issue #11875: an unknown precision was logged and read as nanoseconds, so 'precision=sec' answered 204 and stored a
   * timestamp in seconds as one in 1970.
   */
  @Test
  void anUnknownPrecisionIsRefusedAndWritesNothing() throws Exception {
    testEachServer(serverIndex -> {
      command(serverIndex, "CREATE TIMESERIES TYPE precisioncheck TIMESTAMP ts TAGS (host STRING) FIELDS (v DOUBLE)");

      for (final String precision : new String[] { "sec", "seconds", "h", "nanoseconds" })
        assertThat(postLineProtocol(serverIndex, "precisioncheck,host=a v=1 1700000000", precision)).as(precision).isEqualTo(400);

      final JSONArray records = executeCommand(serverIndex, "sql", "SELECT FROM precisioncheck").getJSONObject("result")
          .getJSONArray("records");
      assertThat(records.length()).isZero();

      // the accepted spellings, in any case, still write
      for (final String precision : new String[] { "s", "S", "ms", "us", "u", "ns" })
        assertThat(postLineProtocol(serverIndex, "precisioncheck,host=" + precision + " v=1 1700000000", precision)).as(precision)
            .isEqualTo(204);
    });
  }

  @Test
  void unknownMeasurementTypeReturnsError() throws Exception {
    // When all samples reference measurement types that have no matching TIMESERIES TYPE,
    // the handler must NOT silently return 204 - that hides data loss from the caller.
    testEachServer(serverIndex -> {
      final String lineProtocol = "ghost_metric,host=srv1 value=1.0 1000\n";
      final int statusCode = postLineProtocol(serverIndex, lineProtocol, "ms");
      assertThat(statusCode).isEqualTo(400);
    });
  }

  @Test
  void nonTimeSeriesTypeReturnsError() throws Exception {
    // When all samples reference a type that exists but is NOT a TIMESERIES type,
    // the handler must return 400 - not silently return 204 with zero rows written.
    testEachServer(serverIndex -> {
      command(serverIndex, "CREATE DOCUMENT TYPE plain_doc");
      final String lineProtocol = "plain_doc,host=srv1 value=1.0 1000\n";
      final int statusCode = postLineProtocol(serverIndex, lineProtocol, "ms");
      assertThat(statusCode).isEqualTo(400);
    });
  }

  /**
   * Regression for issue #6356's follow-up (code review on PR #6779): a TimeSeries type IS the right kind of
   * type, it just failed to load its storage - conflating that with "wrong type" sent an operator debugging via
   * this endpoint chasing the wrong cause. Reuses the {@code flipByteAt} + close/reopen reproduction already
   * established at the engine level in {@code TimeSeriesCheckDatabaseTest}, driven through the actual
   * HTTP write path this time.
   */
  @Test
  void engineUnavailableTypeIsReportedDistinctlyFromNonTimeSeriesType() throws Exception {
    testEachServer(serverIndex -> {
      command(serverIndex,
          "CREATE TIMESERIES TYPE broken TIMESTAMP ts TAGS (host STRING) FIELDS (usage DOUBLE)");
      command(serverIndex, "INSERT INTO broken SET ts = 1700000000000, host = 'h', usage = 1.0");

      corruptSealedStoreAndReopen(serverIndex, "broken");

      final HttpURLConnection connection = openWriteConnection(serverIndex, "ms");
      try (final OutputStream os = connection.getOutputStream()) {
        os.write("broken,host=h2 usage=2.0 2000\n".getBytes(StandardCharsets.UTF_8));
        os.flush();
      }
      assertThat(connection.getResponseCode()).isEqualTo(400);

      final JSONObject error = new JSONObject(readError(connection));
      assertThat(error.getString("error")).as("must be distinguishable from \"is not a TimeSeries type\"")
          .contains("no storage engine available");
      assertThat(error.getJSONArray("unavailableTypes").getString(0)).isEqualTo("broken");
      assertThat(error.has("nonTimeSeriesTypes")).as("a broken type must not also be reported as the wrong type")
          .isFalse();
    });
  }

  @Test
  void partialWriteReportsDroppedMeasurements() throws Exception {
    // Regression for issue #5036: an ingest mixing a valid TIMESERIES measurement with an unknown one
    // must NOT return 204. The valid sample is persisted (partial write) but the response must be a
    // 400 partial-write payload naming the dropped measurement, so the client knows data was discarded.
    testEachServer(serverIndex -> {
      command(serverIndex,
          "CREATE TIMESERIES TYPE pw_known TIMESTAMP ts TAGS (location STRING) FIELDS (temperature DOUBLE)");

      final String lineProtocol = """
          pw_known,location=us temperature=22.5 1000
          pw_unknown,location=us value=1.0 2000
          """;

      final HttpURLConnection connection = openWriteConnection(serverIndex, "ms");
      try (final OutputStream os = connection.getOutputStream()) {
        os.write(lineProtocol.getBytes(StandardCharsets.UTF_8));
        os.flush();
      }

      assertThat(connection.getResponseCode()).isEqualTo(400);

      final JSONObject error = new JSONObject(readError(connection));
      assertThat(error.getString("error")).contains("pw_unknown");
      assertThat(error.getInt("written")).isEqualTo(1);
      assertThat(error.getInt("dropped")).isEqualTo(1);

      // The valid sample must have been persisted despite the partial-write error.
      final JSONObject result = executeCommand(serverIndex, "sql", "SELECT FROM pw_known");
      final JSONArray records = result.getJSONObject("result").getJSONArray("records");
      assertThat(records.length()).isEqualTo(1);
    });
  }

  /**
   * Issue #8302: a line the parser rejects (here truncated after a field key) is reported as a partial write naming
   * its line number, not answered 204 alongside the valid line that was stored.
   */
  @Test
  void malformedLineIsReportedAsPartialWrite() throws Exception {
    testEachServer(serverIndex -> {
      command(serverIndex,
          "CREATE TIMESERIES TYPE pw_malformed TIMESTAMP ts TAGS (city STRING) FIELDS (temp DOUBLE, hum DOUBLE)");

      final String lineProtocol = """
          pw_malformed,city=rome temp=21.5 1000
          # a comment still counts as a line
          pw_malformed,city=rome temp=22.5,hum
          """;

      final HttpURLConnection connection = openWriteConnection(serverIndex, "ms");
      try (final OutputStream os = connection.getOutputStream()) {
        os.write(lineProtocol.getBytes(StandardCharsets.UTF_8));
        os.flush();
      }

      assertThat(connection.getResponseCode()).isEqualTo(400);

      final JSONObject error = new JSONObject(readError(connection));
      assertThat(error.getString("error")).contains("unable to parse 1 line");
      assertThat(error.getInt("written")).isEqualTo(1);
      assertThat(error.getInt("dropped")).isEqualTo(1);
      assertThat(error.getJSONArray("malformedLines").getInt(0)).isEqualTo(3);

      final JSONObject result = executeCommand(serverIndex, "sql", "SELECT FROM pw_malformed");
      assertThat(result.getJSONObject("result").getJSONArray("records").length()).isEqualTo(1);
    });
  }

  /**
   * Issue #8563: a line with an empty tag key was stored with that tag dropped - under a different series than the one
   * the client sent - and the write answered 204. It must be reported as malformed and nothing stored for it.
   */
  @Test
  void emptyTagKeyIsReportedAsMalformedNotStoredUnderAnotherSeries() throws Exception {
    testEachServer(serverIndex -> {
      command(serverIndex,
          "CREATE TIMESERIES TYPE pw_emptytag TIMESTAMP ts TAGS (city STRING, host STRING) FIELDS (value DOUBLE)");

      final HttpURLConnection connection = openWriteConnection(serverIndex, "ms");
      try (final OutputStream os = connection.getOutputStream()) {
        os.write("pw_emptytag,=east,host=a value=1 1700000000000\n".getBytes(StandardCharsets.UTF_8));
        os.flush();
      }

      assertThat(connection.getResponseCode()).isEqualTo(400);

      final JSONObject error = new JSONObject(readError(connection));
      assertThat(error.getString("error")).contains("unable to parse 1 line");
      assertThat(error.getInt("written")).isEqualTo(0);
      assertThat(error.getInt("dropped")).isEqualTo(1);
      assertThat(error.getJSONArray("malformedLines").getInt(0)).isEqualTo(1);

      final JSONObject result = executeCommand(serverIndex, "sql", "SELECT FROM pw_emptytag");
      assertThat(result.getJSONObject("result").getJSONArray("records").length()).isEqualTo(0);
    });
  }

  /**
   * Issue #8646: a tag or field key the type does not declare used to be ignored, so a misspelled tag stored the
   * point with the declared tag null - under another series than the one sent - and answered 204. It must be
   * reported as a partial write naming the key, and the sample not stored.
   */
  @Test
  void undeclaredTagAndFieldKeysAreReportedNotStoredUnderAnotherSeries() throws Exception {
    testEachServer(serverIndex -> {
      command(serverIndex, "CREATE TIMESERIES TYPE pw_undeclared TIMESTAMP ts TAGS (city STRING) FIELDS (temp DOUBLE)");

      final HttpURLConnection connection = openWriteConnection(serverIndex, "ms");
      try (final OutputStream os = connection.getOutputStream()) {
        os.write("""
            pw_undeclared,city=rome temp=21.5 1700000000000
            pw_undeclared,citty=rome temp=21.5 1700000000001
            pw_undeclared,city=rome tmp=21.5 1700000000002
            """.getBytes(StandardCharsets.UTF_8));
        os.flush();
      }

      assertThat(connection.getResponseCode()).isEqualTo(400);

      final JSONObject error = new JSONObject(readError(connection));
      assertThat(error.getString("error")).contains("undeclared tag/field key(s)").contains("pw_undeclared.citty (tag)")
          .contains("arcadedb.timeSeriesUndeclaredKeys");
      assertThat(error.getInt("written")).isEqualTo(1);
      assertThat(error.getInt("dropped")).isEqualTo(2);
      final JSONArray undeclared = error.getJSONArray("undeclaredKeys");
      assertThat(undeclared.length()).isEqualTo(2);
      assertThat(undeclared.getString(0)).isEqualTo("pw_undeclared.citty (tag)");
      assertThat(undeclared.getString(1)).isEqualTo("pw_undeclared.tmp (field)");

      final JSONObject result = executeCommand(serverIndex, "sql", "SELECT FROM pw_undeclared");
      final JSONArray records = result.getJSONObject("result").getJSONArray("records");
      assertThat(records.length()).isEqualTo(1);
      assertThat(records.getJSONObject(0).getString("city")).isEqualTo("rome");
    });
  }

  /**
   * Issue #9809: a quoted datetime sent to a DATETIME field used to fail with a raw ClassCastException answered as a server
   * error. A readable one is stored, an unreadable one is reported as a partial write naming the column, like any other drop.
   */
  @Test
  void aDatetimeFieldReadsQuotedTextAndNamesWhatItCannotRead() throws Exception {
    testEachServer(serverIndex -> {
      command(serverIndex, "CREATE TIMESERIES TYPE pw_datetime TIMESTAMP ts FIELDS (seen DATETIME) SHARDS 1");

      final HttpURLConnection connection = openWriteConnection(serverIndex, "ms");
      try (final OutputStream os = connection.getOutputStream()) {
        os.write("""
            pw_datetime seen="2023-11-14 22:15:23" 1700000000000
            pw_datetime seen="not a date" 1700000000001
            pw_datetime seen=1700000002000i 1700000000002
            """.getBytes(StandardCharsets.UTF_8));
        os.flush();
      }

      assertThat(connection.getResponseCode()).isEqualTo(400);

      final JSONObject error = new JSONObject(readError(connection));
      assertThat(error.getString("error")).contains("unreadable value(s)").contains("pw_datetime.seen (field)");
      assertThat(error.getInt("written")).isEqualTo(2);
      assertThat(error.getInt("dropped")).isEqualTo(1);
      final JSONArray unreadable = error.getJSONArray("unreadableValues");
      assertThat(unreadable.length()).isEqualTo(1);
      assertThat(unreadable.getString(0)).startsWith("pw_datetime.seen (field)").contains("'seen'").contains("DATETIME");

      final JSONObject result = executeCommand(serverIndex, "sql", "SELECT FROM pw_datetime");
      assertThat(result.getJSONObject("result").getJSONArray("records").length()).isEqualTo(2);
    });
  }

  /**
   * Issue #8646: a schema-less producer such as Telegraf sends extra tags the type was never meant to hold. With the
   * database set to {@code ignore} it keeps the pre-#8646 behaviour - the sample stored, the extra keys discarded.
   */
  @Test
  void undeclaredKeysAreDiscardedWhenTheDatabaseIgnoresThem() throws Exception {
    testEachServer(serverIndex -> {
      command(serverIndex, "CREATE TIMESERIES TYPE pw_ignore TIMESTAMP ts TAGS (city STRING) FIELDS (temp DOUBLE)");
      command(serverIndex, "ALTER DATABASE `arcadedb.timeSeriesUndeclaredKeys` 'ignore'");
      try {
        assertThat(postLineProtocol(serverIndex, "pw_ignore,city=rome,host=telegraf-1 temp=21.5,uptime=3i 1700000000000\n",
            "ms")).isEqualTo(204);

        final JSONObject result = executeCommand(serverIndex, "sql", "SELECT FROM pw_ignore");
        final JSONArray records = result.getJSONObject("result").getJSONArray("records");
        assertThat(records.length()).isEqualTo(1);
        assertThat(records.getJSONObject(0).getString("city")).isEqualTo("rome");
      } finally {
        command(serverIndex, "ALTER DATABASE `arcadedb.timeSeriesUndeclaredKeys` 'reject'");
      }
    });
  }

  /**
   * Issue #8647: a line with an empty tag value ({@code host=}) was stored with {@code host=""} and answered 204. The
   * InfluxDB line protocol rejects it, so it must be reported as malformed and nothing stored for it.
   */
  @Test
  void emptyTagValueIsReportedAsMalformedNotStored() throws Exception {
    testEachServer(serverIndex -> {
      command(serverIndex,
          "CREATE TIMESERIES TYPE pw_emptytagvalue TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE)");

      final HttpURLConnection connection = openWriteConnection(serverIndex, "ms");
      try (final OutputStream os = connection.getOutputStream()) {
        os.write("pw_emptytagvalue,host= value=1 1700000000000\n".getBytes(StandardCharsets.UTF_8));
        os.flush();
      }

      assertThat(connection.getResponseCode()).isEqualTo(400);

      final JSONObject error = new JSONObject(readError(connection));
      assertThat(error.getString("error")).contains("unable to parse 1 line");
      assertThat(error.getInt("written")).isEqualTo(0);
      assertThat(error.getInt("dropped")).isEqualTo(1);
      assertThat(error.getJSONArray("malformedLines").getInt(0)).isEqualTo(1);

      final JSONObject result = executeCommand(serverIndex, "sql", "SELECT FROM pw_emptytagvalue");
      assertThat(result.getJSONObject("result").getJSONArray("records").length()).isEqualTo(0);
    });
  }

  @Test
  void onlyMalformedLinesAreReportedNot204() throws Exception {
    testEachServer(serverIndex -> {
      final HttpURLConnection connection = openWriteConnection(serverIndex, "ms");
      try (final OutputStream os = connection.getOutputStream()) {
        os.write("pw_nothing,city=rome temp\n".getBytes(StandardCharsets.UTF_8));
        os.flush();
      }

      assertThat(connection.getResponseCode()).isEqualTo(400);

      final JSONObject error = new JSONObject(readError(connection));
      assertThat(error.getInt("written")).isEqualTo(0);
      assertThat(error.getInt("dropped")).isEqualTo(1);
      assertThat(error.getJSONArray("malformedLines").getInt(0)).isEqualTo(1);
    });
  }

  @Test
  void allDroppedReportsPartialWritePayloadShape() throws Exception {
    // Regression for issue #5036: the all-dropped case (written=0) keeps returning 400 and now carries
    // the same partial-write payload shape (written/dropped/unknownTypes) as the mixed case.
    testEachServer(serverIndex -> {
      final String lineProtocol = "ghost_only,host=srv1 value=1.0 1000\n";

      final HttpURLConnection connection = openWriteConnection(serverIndex, "ms");
      try (final OutputStream os = connection.getOutputStream()) {
        os.write(lineProtocol.getBytes(StandardCharsets.UTF_8));
        os.flush();
      }

      assertThat(connection.getResponseCode()).isEqualTo(400);

      final JSONObject error = new JSONObject(readError(connection));
      assertThat(error.getInt("written")).isEqualTo(0);
      assertThat(error.getInt("dropped")).isEqualTo(1);
      assertThat(error.getJSONArray("unknownTypes").getString(0)).isEqualTo("ghost_only");
    });
  }

  @Test
  void gzipCompressedBodyIsAccepted() throws Exception {
    // Telegraf's [[outputs.influxdb]] plugin sends Content-Encoding: gzip by default.
    // The write handler must decompress the body before parsing it.
    testEachServer(serverIndex -> {
      command(serverIndex,
          "CREATE TIMESERIES TYPE disk TIMESTAMP ts TAGS (host STRING) FIELDS (used DOUBLE)");

      final String lineProtocol = "disk,host=server1 used=42.0 1000000000\ndisk,host=server2 used=77.5 2000000000\n";

      final byte[] compressed;
      try (final ByteArrayOutputStream baos = new ByteArrayOutputStream();
          final GZIPOutputStream gzip = new GZIPOutputStream(baos)) {
        gzip.write(lineProtocol.getBytes(StandardCharsets.UTF_8));
        gzip.finish();
        compressed = baos.toByteArray();
      }

      final int statusCode = postLineProtocolGzip(serverIndex, compressed, "ns");
      assertThat(statusCode).isEqualTo(204);

      final JSONObject result = executeCommand(serverIndex, "sql", "SELECT FROM disk");
      assertThat(result).isNotNull();
      final JSONArray records = result.getJSONObject("result").getJSONArray("records");
      assertThat(records.length()).isEqualTo(2);
    });
  }

  // Issue #11509: only the first Content-Encoding line was compared with "gzip", and a body under any other coding was handed
  // to the line-protocol parser still encoded. The plain-text bodies below are the sharp case: mislabelled, they were INGESTED
  @Test
  void aContentEncodingOtherThanGzipIsRefusedAndWritesNothing() throws Exception {
    testEachServer(serverIndex -> {
      command(serverIndex, "CREATE TIMESERIES TYPE enc_refused TIMESTAMP ts TAGS (host STRING) FIELDS (used DOUBLE)");

      final byte[] plain = "enc_refused,host=server1 used=42.0 1000000000\n".getBytes(StandardCharsets.UTF_8);

      final byte[] deflated;
      try (final ByteArrayOutputStream baos = new ByteArrayOutputStream()) {
        try (final DeflaterOutputStream deflate = new DeflaterOutputStream(baos)) {
          deflate.write(plain);
        }
        deflated = baos.toByteArray();
      }

      assertRefusedEncoding(postEncoded(serverIndex, deflated, "deflate"), "deflate");
      assertRefusedEncoding(postEncoded(serverIndex, plain, "br"), "br");
      assertRefusedEncoding(postEncoded(serverIndex, plain, "zstd"), "zstd");
      assertRefusedEncoding(postEncoded(serverIndex, plain, "identity, snappy"), "identity, snappy");
      // Two layers of gzip, as one header line and as two: only one layer is ever removed
      assertRefusedEncoding(postEncoded(serverIndex, gzip(gzip(plain)), "gzip, gzip"), "gzip, gzip");
      assertRefusedEncoding(postEncoded(serverIndex, gzip(gzip(plain)), "gzip", "gzip"), "gzip, gzip");
      // The second line used to be ignored, so this body was gunzipped and ingested
      assertRefusedEncoding(postEncoded(serverIndex, gzip(plain), "gzip", "br"), "gzip, br");

      final JSONArray records = executeCommand(serverIndex, "sql", "SELECT FROM enc_refused").getJSONObject("result")
          .getJSONArray("records");
      assertThat(records.length()).isZero();
    });
  }

  @Test
  void theSpellingsOfGzipAndOfNoEncodingAreStillAccepted() throws Exception {
    testEachServer(serverIndex -> {
      command(serverIndex, "CREATE TIMESERIES TYPE enc_accepted TIMESTAMP ts TAGS (host STRING) FIELDS (used DOUBLE)");

      int sample = 0;
      for (final String encoding : new String[] { "GZIP", " gzip ", "x-gzip", "identity, gzip", "gzip," }) {
        final byte[] body = gzip(("enc_accepted,host=server1 used=42.0 " + (++sample) + "000000000\n").getBytes(StandardCharsets.UTF_8));
        assertThat(postEncoded(serverIndex, body, encoding).status()).as("Content-Encoding: %s", encoding).isEqualTo(204);
      }
      for (final String encoding : new String[] { "identity", "Identity", "" }) {
        final byte[] body = ("enc_accepted,host=server1 used=42.0 " + (++sample) + "000000000\n").getBytes(StandardCharsets.UTF_8);
        assertThat(postEncoded(serverIndex, body, encoding).status()).as("Content-Encoding: %s", encoding).isEqualTo(204);
      }

      final JSONArray records = executeCommand(serverIndex, "sql", "SELECT FROM enc_accepted").getJSONObject("result")
          .getJSONArray("records");
      assertThat(records.length()).isEqualTo(sample);
    });
  }

  private static void assertRefusedEncoding(final EncodedResponse response, final String declared) {
    assertThat(response.status()).as("Content-Encoding: %s (body=%s)", declared, response.body()).isEqualTo(415);
    final JSONObject error = new JSONObject(response.body());
    // The label and exceptionArgs, not 'detail': those are what production mode still sends
    assertThat(error.getString("error")).contains("Content-Encoding").contains("gzip");
    assertThat(error.getString("exceptionArgs")).isEqualTo(declared);
  }

  private static byte[] gzip(final byte[] content) throws Exception {
    try (final ByteArrayOutputStream baos = new ByteArrayOutputStream()) {
      try (final GZIPOutputStream gzip = new GZIPOutputStream(baos)) {
        gzip.write(content);
      }
      return baos.toByteArray();
    }
  }

  private record EncodedResponse(int status, String body) {
  }

  /** Posts {@code body} with one {@code Content-Encoding} header line per element of {@code encodings}. */
  private EncodedResponse postEncoded(final int serverIndex, final byte[] body, final String... encodings) throws Exception {
    final HttpURLConnection connection = openWriteConnection(serverIndex, "ns");
    for (final String encoding : encodings)
      connection.addRequestProperty("Content-Encoding", encoding);

    try (final OutputStream os = connection.getOutputStream()) {
      os.write(body);
      os.flush();
    }

    final int status = connection.getResponseCode();
    try (final InputStream in = status >= 400 ? connection.getErrorStream() : connection.getInputStream()) {
      return new EncodedResponse(status, in == null ? "" : new String(in.readAllBytes(), StandardCharsets.UTF_8));
    }
  }

  private int postLineProtocol(final int serverIndex, final String body, final String precision) throws Exception {
    final HttpURLConnection connection = openWriteConnection(serverIndex, precision);

    try (final OutputStream os = connection.getOutputStream()) {
      os.write(body.getBytes(StandardCharsets.UTF_8));
      os.flush();
    }

    return connection.getResponseCode();
  }

  private HttpURLConnection openWriteConnection(final int serverIndex, final String precision) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URI(
        "http://127.0.0.1:" + getServerHttpPort(serverIndex) + "/api/v1/ts/graph/write?precision=" + precision)
        .toURL()
        .openConnection();

    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
    connection.setRequestProperty("Content-Type", "text/plain");
    connection.setDoOutput(true);
    return connection;
  }

  private int postLineProtocolGzip(final int serverIndex, final byte[] compressedBody, final String precision) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URI(
        "http://127.0.0.1:" + getServerHttpPort(serverIndex) + "/api/v1/ts/graph/write?precision=" + precision)
        .toURL()
        .openConnection();

    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
    connection.setRequestProperty("Content-Type", "text/plain");
    connection.setRequestProperty("Content-Encoding", "gzip");
    connection.setDoOutput(true);

    try (final OutputStream os = connection.getOutputStream()) {
      os.write(compressedBody);
      os.flush();
    }

    return connection.getResponseCode();
  }
}
