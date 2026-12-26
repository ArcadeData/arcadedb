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
package com.arcadedb.server.security;

import com.arcadedb.engine.timeseries.LineProtocolParser;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.http.handler.prometheus.PrometheusTypes.Label;
import com.arcadedb.server.http.handler.prometheus.PrometheusTypes.Sample;
import com.arcadedb.server.http.handler.prometheus.PrometheusTypes.TimeSeries;
import com.arcadedb.server.http.handler.prometheus.PrometheusTypes.WriteRequest;
import org.junit.jupiter.api.Test;
import org.xerial.snappy.Snappy;

import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The line protocol write answers a body in bounded pieces: the per-type permission is applied to the names the body carries
 * before any of its lines is parsed, a body of several pieces is stored whole, and the report of a body made of lines that are
 * not stored keeps its shape while holding a bounded number of entries.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class TimeSeriesLineProtocolBoundedBodyIT extends BaseGraphServerTest {

  private static final String RESTRICTED_USER = "ts-bounded-user";
  private static final String RESTRICTED_PWD  = "tsboundeduser1";

  /** A logger that counts what the line protocol parser logs and forwards everything to the one it replaced. */
  private static final class ParserLogCounter implements Logger {
    private final Logger        previous       = LogManager.instance().getLogger();
    private final AtomicInteger parserWarnings = new AtomicInteger();

    ParserLogCounter install() {
      LogManager.instance().setLogger(this);
      return this;
    }

    void restore() {
      LogManager.instance().setLogger(previous);
    }

    int parserWarnings() {
      return parserWarnings.get();
    }

    private void count(final Object requester, final Level level) {
      if (requester == LineProtocolParser.class && level == Level.WARNING)
        parserWarnings.incrementAndGet();
    }

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
        final Object arg1, final Object arg2, final Object arg3, final Object arg4, final Object arg5, final Object arg6,
        final Object arg7, final Object arg8, final Object arg9, final Object arg10, final Object arg11, final Object arg12,
        final Object arg13, final Object arg14, final Object arg15, final Object arg16, final Object arg17) {
      count(requester, level);
      previous.log(requester, level, message, exception, context, arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9, arg10, arg11,
          arg12, arg13, arg14, arg15, arg16, arg17);
    }

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
        final Object... args) {
      count(requester, level);
      previous.log(requester, level, message, exception, context, args);
    }

    @Override
    public void flush() {
      previous.flush();
    }
  }

  @Test
  void aRefusedMeasurementIsAnsweredBeforeAnyLineOfTheBodyIsParsed() throws Exception {
    testEachServer(serverIndex -> {
      command(serverIndex, "CREATE TIMESERIES TYPE BoundedPublic TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE)");
      command(serverIndex, "CREATE TIMESERIES TYPE BoundedRestricted TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE)");
      createRestrictedUser(serverIndex);
      try {
        final StringBuilder unreadable = new StringBuilder();
        for (int i = 0; i < 3_000; i++)
          unreadable.append("garbage").append(i).append('\n');

        final String refused = "BoundedPublic,host=a value=1 1\nBoundedRestricted,host=a value=1 2\n" + unreadable;

        final ParserLogCounter logs = new ParserLogCounter().install();
        final int status;
        try {
          status = postStatus(serverIndex, RESTRICTED_USER, RESTRICTED_PWD, refused);
        } finally {
          logs.restore();
        }

        assertThat(status).isEqualTo(403);
        assertThat(logs.parserWarnings()).as("no line of the body was parsed").isZero();
        assertThat(count(serverIndex, "BoundedPublic")).as("nothing of the body is stored").isZero();
        assertThat(count(serverIndex, "BoundedRestricted")).isZero();

        // the same user, a body naming only what it may write: answered, with the unreadable lines reported and a bounded number
        // of them logged
        final ParserLogCounter allowedLogs = new ParserLogCounter().install();
        final int allowedStatus;
        try {
          allowedStatus = postStatus(serverIndex, RESTRICTED_USER, RESTRICTED_PWD, "BoundedPublic,host=a value=1 1\n" + unreadable);
        } finally {
          allowedLogs.restore();
        }
        assertThat(allowedStatus).isEqualTo(400);
        assertThat(allowedLogs.parserWarnings()).as("one log line per unreadable line would be 3000").isLessThanOrEqualTo(20);
        assertThat(count(serverIndex, "BoundedPublic")).isEqualTo(1);
      } finally {
        deleteUser(serverIndex, RESTRICTED_USER);
      }
    });
  }

  /**
   * The remote write names its series in a message of its own, which is read for the names first: a series the user may not write is
   * answered 403 before the rest of the body is turned into objects, so a body that is malformed after it is still answered 403.
   */
  @Test
  void aRefusedMetricIsAnsweredBeforeTheRemoteWriteBodyIsDecoded() throws Exception {
    testEachServer(serverIndex -> {
      command(serverIndex, "CREATE TIMESERIES TYPE BoundedRestricted TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE)");
      createRestrictedUser(serverIndex);
      try {
        final byte[] refused = new WriteRequest(List.of(new TimeSeries(List.of(new Label("__name__", "BoundedRestricted")),
            List.of(new Sample(1.0, 1_000))))).encode();
        // a length-delimited field that declares more bytes than the message holds
        final byte[] malformedAfterIt = Arrays.copyOf(refused, refused.length + 2);
        malformedAfterIt[refused.length] = 0x0A;
        malformedAfterIt[refused.length + 1] = 0x7F;

        assertThat(postRemoteWrite(serverIndex, refused)).isEqualTo(403);
        assertThat(postRemoteWrite(serverIndex, malformedAfterIt)).isEqualTo(403);
        assertThat(count(serverIndex, "BoundedRestricted")).isZero();
      } finally {
        deleteUser(serverIndex, RESTRICTED_USER);
      }
    });
  }

  @Test
  void aBodyOfSeveralPiecesIsStoredWhole() throws Exception {
    testEachServer(serverIndex -> {
      command(serverIndex, "CREATE TIMESERIES TYPE BoundedMetrics TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE)");

      final int lines = 120_000;
      final StringBuilder body = new StringBuilder(lines * 40);
      for (int i = 0; i < lines; i++)
        body.append("BoundedMetrics,host=h").append(i % 10).append(" value=").append(i).append(' ').append(1_000_000 + i).append('\n');

      assertThat(postStatus(serverIndex, "root", DEFAULT_PASSWORD_FOR_TESTS, body.toString())).isEqualTo(204);
      assertThat(count(serverIndex, "BoundedMetrics")).isEqualTo(lines);
    });
  }

  @Test
  void aBodyWithUnstoredLinesIsReportedWithBoundedEntries() throws Exception {
    testEachServer(serverIndex -> {
      command(serverIndex, "CREATE TIMESERIES TYPE BoundedReport TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE)");

      final StringBuilder body = new StringBuilder("BoundedReport,host=a value=1 1\n");
      for (int i = 0; i < 500; i++)
        body.append("garbage").append(i).append('\n');
      for (int i = 0; i < 500; i++)
        body.append("NoSuchType").append(i).append(",host=a value=1 ").append(i).append('\n');

      final HttpURLConnection connection = open(serverIndex, "root", DEFAULT_PASSWORD_FOR_TESTS);
      try (final OutputStream out = connection.getOutputStream()) {
        out.write(body.toString().getBytes(StandardCharsets.UTF_8));
      }
      assertThat(connection.getResponseCode()).isEqualTo(400);
      final JSONObject report = new JSONObject(new String(connection.getErrorStream().readAllBytes(), StandardCharsets.UTF_8));
      connection.disconnect();

      assertThat(report.getInt("written")).isEqualTo(1);
      assertThat(report.getInt("dropped")).isEqualTo(1_000);
      final JSONArray malformedLines = report.getJSONArray("malformedLines");
      assertThat(malformedLines.length()).isEqualTo(100);
      assertThat(malformedLines.getInt(0)).isEqualTo(2);
      assertThat(malformedLines.getInt(99)).isEqualTo(101);
      assertThat(report.getString("error")).startsWith("partial write: unable to parse 500 line(s)");
      assertThat(report.getJSONArray("unknownTypes").length()).isEqualTo(100);
      assertThat(count(serverIndex, "BoundedReport")).isEqualTo(1);
    });
  }

  private long count(final int serverIndex, final String type) throws Exception {
    final JSONArray result = new JSONObject(command(serverIndex, "SELECT count(*) AS c FROM " + type)).getJSONArray("result");
    return result.isEmpty() ? 0 : result.getJSONObject(0).getLong("c");
  }

  private int postStatus(final int serverIndex, final String user, final String password, final String body) throws Exception {
    final HttpURLConnection connection = open(serverIndex, user, password);
    try (final OutputStream out = connection.getOutputStream()) {
      out.write(body.getBytes(StandardCharsets.UTF_8));
    }
    try {
      return connection.getResponseCode();
    } finally {
      connection.disconnect();
    }
  }

  private int postRemoteWrite(final int serverIndex, final byte[] message) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URI(
        "http://127.0.0.1:" + getServerHttpPort(serverIndex) + "/api/v1/ts/" + getDatabaseName() + "/prom/write").toURL()
        .openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization", basicAuth(RESTRICTED_USER, RESTRICTED_PWD));
    connection.setRequestProperty("Content-Type", "application/x-protobuf");
    connection.setRequestProperty("Content-Encoding", "snappy");
    connection.setDoOutput(true);
    try (final OutputStream out = connection.getOutputStream()) {
      out.write(Snappy.compress(message));
    }
    try {
      return connection.getResponseCode();
    } finally {
      connection.disconnect();
    }
  }

  private HttpURLConnection open(final int serverIndex, final String user, final String password) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URI(
        "http://127.0.0.1:" + getServerHttpPort(serverIndex) + "/api/v1/ts/" + getDatabaseName() + "/write?precision=ms").toURL()
        .openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization", basicAuth(user, password));
    connection.setRequestProperty("Content-Type", "text/plain");
    connection.setDoOutput(true);
    return connection;
  }

  /** A user that may do everything on every type but create a record of {@code BoundedRestricted}. */
  private void createRestrictedUser(final int serverIndex) throws Exception {
    final ServerSecurity security = getServer(serverIndex).getSecurity();

    security.getDatabaseGroupsConfiguration(getDatabaseName()).put("tsBounded",
        new JSONObject().put("access", new JSONArray().put("updateSecurity").put("updateSchema"))
            .put("types", new JSONObject()
                .put("*", new JSONObject().put("access",
                    new JSONArray().put("readRecord").put("createRecord").put("updateRecord").put("deleteRecord")))
                .put("BoundedRestricted", new JSONObject().put("access", new JSONArray()))));
    security.saveGroups();

    if (security.existsUser(RESTRICTED_USER))
      security.dropUser(RESTRICTED_USER);

    final JSONObject payload = new JSONObject()
        .put("name", RESTRICTED_USER)
        .put("password", RESTRICTED_PWD)
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put("tsBounded")));

    final HttpURLConnection connection = (HttpURLConnection) new URI(
        "http://127.0.0.1:" + getServerHttpPort(serverIndex) + "/api/v1/server/users").toURL().openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization", basicAuth("root", DEFAULT_PASSWORD_FOR_TESTS));
    connection.setRequestProperty("Content-Type", "application/json");
    connection.setDoOutput(true);
    connection.getOutputStream().write(payload.toString().getBytes(StandardCharsets.UTF_8));
    try {
      assertThat(connection.getResponseCode()).isEqualTo(201);
    } finally {
      connection.disconnect();
    }
  }

  private void deleteUser(final int serverIndex, final String name) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URI("http://127.0.0.1:" + getServerHttpPort(serverIndex)
        + "/api/v1/server/users?name=" + URLEncoder.encode(name, StandardCharsets.UTF_8)).toURL().openConnection();
    connection.setRequestMethod("DELETE");
    connection.setRequestProperty("Authorization", basicAuth("root", DEFAULT_PASSWORD_FOR_TESTS));
    try {
      connection.getResponseCode();
    } finally {
      connection.disconnect();
    }
  }

  private static String basicAuth(final String user, final String password) {
    return "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8));
  }
}
