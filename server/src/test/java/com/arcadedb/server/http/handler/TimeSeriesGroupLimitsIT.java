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
package com.arcadedb.server.http.handler;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.engine.timeseries.AggregationType;
import com.arcadedb.remote.RemoteDatabase;
import com.arcadedb.remote.timeseries.TimeSeriesQuery;
import com.arcadedb.remote.timeseries.TimeSeriesQuery.Aggregation;
import com.arcadedb.remote.timeseries.TimeSeriesQueryResult;
import com.arcadedb.schema.LocalTimeSeriesType;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.http.handler.prometheus.PrometheusTypes.LabelMatcher;
import com.arcadedb.server.http.handler.prometheus.PrometheusTypes.MatchType;
import com.arcadedb.server.http.handler.prometheus.PrometheusTypes.Query;
import com.arcadedb.server.http.handler.prometheus.PrometheusTypes.ReadRequest;
import com.arcadedb.server.http.handler.prometheus.PrometheusTypes.ReadResponse;
import com.arcadedb.server.http.handler.prometheus.PrometheusTypes.TimeSeries;
import com.arcadedb.server.security.ServerSecurity;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.xerial.snappy.Snappy;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The {@code resultSetLimit} and the {@code readTimeout} of a user's groups on the time-series endpoints: the first cuts the answer and
 * the answer says so, as for a SQL query, while the ceiling of the server keeps refusing; the second ends the read.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class TimeSeriesGroupLimitsIT extends BaseGraphServerTest {
  private static final int    CEILING    = 20;
  private static final int    LIMIT      = 7;
  private static final int    TOTAL_ROWS = 30;
  private static final int    MANY_ROWS  = 300_000;
  private static final String GROUP      = "timeSeriesReaders";
  private static final String USER       = "timeSeriesReader";
  private static final String PASSWORD   = "timeSeriesPwd";

  private final HttpClient client = HttpClient.newHttpClient();

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    config.setValue(GlobalConfiguration.SERVER_HTTP_QUERY_MAX_RESULT_ROWS, CEILING);
  }

  @BeforeEach
  void createSeries() {
    createType("cpu_usage", TOTAL_ROWS);
  }

  @AfterEach
  void dropUser() {
    final ServerSecurity security = getServer(0).getSecurity();
    if (security.existsUser(USER))
      security.dropUser(USER);
    security.deleteGroup(getDatabaseName(), GROUP);
  }

  @Test
  void theRowsOfAQueryAreCutToTheLimitOfTheGroup() throws Exception {
    useGroup(new JSONObject().put("resultSetLimit", LIMIT));

    // more than the ceiling of the server match, and more are asked for: the tighter limit cuts, it does not refuse
    for (final int limit : new int[] { 0, 10, 100 }) {
      final JSONObject answer = tsQuery(new JSONObject().put("type", "cpu_usage").put("limit", limit));
      assertThat(timestampsOf(answer.getJSONArray("rows"))).containsExactlyElementsOf(oldest(LIMIT));
      assertThat(answer.getInt("count")).isEqualTo(LIMIT);
      assertThat(answer.getInt("limit")).isEqualTo(LIMIT);
      assertThat(answer.getBoolean("truncated")).isTrue();
    }

    final JSONObject lower = tsQuery(new JSONObject().put("type", "cpu_usage").put("limit", 3));
    assertThat(lower.getInt("count")).isEqualTo(3);
    assertThat(lower.getInt("limit")).isEqualTo(3);

    final JSONObject whole = tsQuery(new JSONObject().put("type", "cpu_usage").put("to", LIMIT * 1000L));
    assertThat(whole.getInt("count")).isEqualTo(LIMIT);
    assertThat(whole.getBoolean("truncated")).isFalse();
  }

  @Test
  void theBucketsOfAQueryAreCutToTheLimitOfTheGroup() throws Exception {
    useGroup(new JSONObject().put("resultSetLimit", LIMIT));

    final JSONObject answer = tsQuery(new JSONObject().put("type", "cpu_usage").put("to", 15_000L).put("aggregation", aggregation(1)));
    assertThat(answer.getInt("count")).isEqualTo(LIMIT);
    assertThat(answer.getBoolean("truncated")).isTrue();
    final JSONArray buckets = answer.getJSONArray("buckets");
    assertThat(buckets.length()).isEqualTo(LIMIT);
    for (int i = 0; i < LIMIT; i++) {
      assertThat(buckets.getJSONObject(i).getLong("timestamp")).isEqualTo((i + 1) * 1000L);
      assertThat(buckets.getJSONObject(i).getJSONArray("values").getDouble(0)).isEqualTo(i + 1.0);
    }

    final JSONObject whole = tsQuery(new JSONObject().put("type", "cpu_usage").put("to", 5_000L).put("aggregation", aggregation(1)));
    assertThat(whole.getInt("count")).isEqualTo(5);
    assertThat(whole.getBoolean("truncated")).isFalse();
  }

  @Test
  void theRemoteDatabaseSaysWhenTheBucketsWereCut() {
    useGroup(new JSONObject().put("resultSetLimit", LIMIT));

    final Aggregation average = new Aggregation("value", AggregationType.AVG, "average");
    try (final RemoteDatabase remote = new RemoteDatabase("127.0.0.1", getServerHttpPort(0), getDatabaseName(), USER, PASSWORD)) {
      final TimeSeriesQueryResult cut = remote.timeSeriesQuery(new TimeSeriesQuery("cpu_usage").to(15_000L).aggregate(1000L, average));
      assertThat(cut.buckets()).hasSize(LIMIT);
      assertThat(cut.truncated()).isTrue();
      assertThat(remote.timeSeriesQuery(new TimeSeriesQuery("cpu_usage").to(5_000L).aggregate(1000L, average)).truncated()).isFalse();
    }
  }

  @Test
  void theCeilingOfTheServerStillRefuses() throws Exception {
    useGroup(new JSONObject().put("resultSetLimit", CEILING + 5));

    assertThat(post("query", new JSONObject().put("type", "cpu_usage").put("limit", 100)).statusCode()).isEqualTo(413);
    assertThat(post("query", new JSONObject().put("type", "cpu_usage").put("aggregation", aggregation(1))).statusCode()).isEqualTo(413);
    assertThat(post("grafana/query", grafana(null, "A")).statusCode()).isEqualTo(413);
    assertThat(promRead().statusCode()).isEqualTo(413);
  }

  @Test
  void aLimitOfZeroAnswersNoRow() throws Exception {
    useGroup(new JSONObject().put("resultSetLimit", 0));

    final JSONObject rows = tsQuery(new JSONObject().put("type", "cpu_usage"));
    assertThat(rows.getInt("count")).isZero();
    assertThat(rows.getBoolean("truncated")).isTrue();
    assertThat(new JSONObject(get("latest?type=cpu_usage").body()).isNull("latest")).isTrue();
    assertThat(prom("query?query=" + "cpu_usage&time=30").getJSONArray("result").length()).isZero();
  }

  @Test
  void theLimitOfTheGroupIsSpreadAcrossTheTargetsOfAPanel() throws Exception {
    useGroup(new JSONObject().put("resultSetLimit", LIMIT));

    for (final JSONObject aggregation : new JSONObject[] { null, aggregation(1) }) {
      final HttpResponse<String> response = post("grafana/query", grafana(aggregation, "A", "B").put("to", 5_000L));
      assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
      final JSONObject results = new JSONObject(response.body()).getJSONObject("results");

      final JSONObject first = results.getJSONObject("A");
      assertThat(timesOfFrame(first)).containsExactlyElementsOf(oldest(5));
      assertThat(first.getBoolean("truncated", false)).isFalse();
      final JSONObject second = results.getJSONObject("B");
      assertThat(timesOfFrame(second)).containsExactlyElementsOf(oldest(LIMIT - 5));
      assertThat(second.getBoolean("truncated")).isTrue();
    }
  }

  @Test
  void aRemoteReadAnswersTheOldestSamples() throws Exception {
    useGroup(new JSONObject().put("resultSetLimit", LIMIT));

    final HttpResponse<byte[]> response = promRead();
    assertThat(response.statusCode()).isEqualTo(200);
    final List<Long> timestamps = new ArrayList<>();
    for (final TimeSeries series : ReadResponse.decode(Snappy.uncompress(response.body())).getResults().getFirst().getTimeSeries())
      series.getSamples().forEach(sample -> timestamps.add(sample.timestampMs()));
    assertThat(timestamps).containsExactlyInAnyOrderElementsOf(oldest(LIMIT));
    // the message has no member that says it was cut
    assertThat(response.headers().firstValue("X-ArcadeDB-Truncated")).hasValue("true");
  }

  @Test
  void aRemoteReadThatIsNotCutSaysNothing() throws Exception {
    createType("cpu_few", LIMIT);
    useGroup(new JSONObject().put("resultSetLimit", LIMIT));

    final HttpResponse<byte[]> response = promRead("cpu_few");
    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(ReadResponse.decode(Snappy.uncompress(response.body())).getResults().getFirst().getTimeSeries()).isNotEmpty();
    assertThat(response.headers().firstValue("X-ArcadeDB-Truncated")).isEmpty();
  }

  @Test
  void theSamplesOfAPromQLAnswerAreCutToTheLimitOfTheGroup() throws Exception {
    useGroup(new JSONObject().put("resultSetLimit", LIMIT));

    for (final String query : new String[] { "query?query=" + encode("cpu_usage[30s]") + "&time=30",
        "query_range?query=cpu_usage&start=1&end=30&step=1" }) {
      final JSONObject answer = promAnswer(query);
      int samples = 0;
      final JSONArray series = answer.getJSONObject("data").getJSONArray("result");
      for (int i = 0; i < series.length(); i++)
        samples += series.getJSONObject(i).getJSONArray("values").length();
      assertThat(samples).as(query).isEqualTo(LIMIT);
      assertThat(answer.getBoolean("truncated")).isTrue();
      assertThat(answer.getJSONArray("warnings").getString(0)).contains("resultSetLimit of " + LIMIT);
    }

    final JSONObject whole = promAnswer("query?query=cpu_usage&time=30");
    assertThat(whole.getJSONObject("data").getJSONArray("result").length()).isEqualTo(2);
    assertThat(whole.has("truncated")).isFalse();
    assertThat(whole.has("warnings")).isFalse();
  }

  @Test
  void theSeriesAndTheLabelValuesAreCutToTheLimitOfTheGroup() throws Exception {
    useGroup(new JSONObject().put("resultSetLimit", 1));

    for (final String query : new String[] { "series?" + encode("match[]") + "=cpu_usage", "label/host/values" }) {
      final JSONObject answer = promAnswer(query);
      assertThat(answer.getJSONArray("data").length()).as(query).isEqualTo(1);
      assertThat(answer.getBoolean("truncated")).isTrue();
    }
    assertThat(prom("query?query=cpu_usage&time=30").getJSONArray("result").length()).isEqualTo(1);
  }

  @Test
  void everyReadEndsWithTheTimeoutOfTheGroup() throws Exception {
    createType("cpu_history", MANY_ROWS);
    useGroup(new JSONObject().put("readTimeout", 1));
    // few buckets, or a host that has the oldest sample alone: the ceiling of the server must not end the scan first
    final JSONObject wide = aggregation(1).put("bucketInterval", 86_400_000L);

    assertTimedOut(post("query", new JSONObject().put("type", "cpu_history").put("aggregation", wide)));
    assertTimedOut(post("query", new JSONObject().put("type", "cpu_history").put("tags", new JSONObject().put("host", "web3"))));
    assertTimedOut(post("grafana/query", new JSONObject().put("targets",
        new JSONArray().put(new JSONObject().put("refId", "A").put("type", "cpu_history").put("aggregation", wide)))));
    assertTimedOut(get("latest?type=cpu_history&tag=host:web3"));
    assertTimedOut(get("prom/api/v1/query?query=" + encode("cpu_history[7d]") + "&time=" + MANY_ROWS));
    assertTimedOut(get("prom/api/v1/query_range?query=" + encode("sum_over_time(cpu_history[1d])") + "&start=0&end=" + MANY_ROWS + "&step=60"));
    assertTimedOut(get("prom/api/v1/series?" + encode("match[]") + "=cpu_history"));
    assertTimedOut(get("prom/api/v1/label/host/values"));
  }

  @Test
  void anAggregationNamesNoMoreThanTheAggregationsOfTheType() throws Exception {
    useGroup(new JSONObject());

    // three columns, five kinds of aggregation; the same one can be asked for more than once
    assertThat(tsQuery(new JSONObject().put("type", "cpu_usage").put("to", 5_000L).put("aggregation", aggregation(15))).getInt("count"))
        .isEqualTo(5);

    final HttpResponse<String> refused = post("query",
        new JSONObject().put("type", "cpu_usage").put("to", 5_000L).put("aggregation", aggregation(16)));
    assertThat(refused.statusCode()).isEqualTo(400);
    assertThat(refused.body()).contains("aggregation.requests").contains("at most 15");

    final HttpResponse<String> frames = post("grafana/query", grafana(aggregation(16), "A"));
    assertThat(frames.statusCode()).isEqualTo(200);
    assertThat(new JSONObject(frames.body()).getJSONObject("results").getJSONObject("A").getString("error")).contains("at most 15");
  }

  private static void assertTimedOut(final HttpResponse<String> response) {
    assertThat(response.statusCode()).as(response.body()).isEqualTo(400);
    assertThat(response.body()).contains("group readTimeout of 1ms");
  }

  private static List<Long> oldest(final int count) {
    final List<Long> timestamps = new ArrayList<>(count);
    for (int i = 1; i <= count; i++)
      timestamps.add(i * 1000L);
    return timestamps;
  }

  private static List<Long> timestampsOf(final JSONArray rows) {
    final List<Long> timestamps = new ArrayList<>(rows.length());
    for (int i = 0; i < rows.length(); i++)
      timestamps.add(rows.getJSONArray(i).getLong(0));
    return timestamps;
  }

  private static List<Long> timesOfFrame(final JSONObject target) {
    final JSONArray times = target.getJSONArray("frames").getJSONObject(0).getJSONObject("data").getJSONArray("values").getJSONArray(0);
    final List<Long> timestamps = new ArrayList<>(times.length());
    for (int i = 0; i < times.length(); i++)
      timestamps.add(times.getLong(i));
    return timestamps;
  }

  /** One bucket per second, {@code requests} times the average of the value. */
  private static JSONObject aggregation(final int requests) {
    final JSONArray list = new JSONArray();
    for (int i = 0; i < requests; i++)
      list.put(new JSONObject().put("field", "value").put("type", "AVG").put("alias", "a" + i));
    return new JSONObject().put("bucketInterval", 1000L).put("requests", list);
  }

  private static JSONObject grafana(final JSONObject aggregation, final String... refIds) {
    final JSONArray targets = new JSONArray();
    for (final String refId : refIds) {
      final JSONObject target = new JSONObject().put("refId", refId).put("type", "cpu_usage");
      if (aggregation != null)
        target.put("aggregation", aggregation);
      targets.put(target);
    }
    return new JSONObject().put("targets", targets);
  }

  private JSONObject tsQuery(final JSONObject request) throws Exception {
    final HttpResponse<String> response = post("query", request);
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return new JSONObject(response.body());
  }

  private JSONObject promAnswer(final String path) throws Exception {
    final HttpResponse<String> response = get("prom/api/v1/" + path);
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return new JSONObject(response.body());
  }

  private JSONObject prom(final String path) throws Exception {
    return promAnswer(path).getJSONObject("data");
  }

  private HttpResponse<byte[]> promRead() throws Exception {
    return promRead("cpu_usage");
  }

  private HttpResponse<byte[]> promRead(final String metric) throws Exception {
    final ReadRequest request = new ReadRequest(
        List.of(new Query(0, TOTAL_ROWS * 1000L, List.of(new LabelMatcher(MatchType.EQ, "__name__", metric)))));
    return client.send(request("prom/read").header("Content-Type", "application/x-protobuf")
        .POST(HttpRequest.BodyPublishers.ofByteArray(Snappy.compress(request.encode()))).build(), BodyHandlers.ofByteArray());
  }

  private HttpResponse<String> post(final String path, final JSONObject body) throws Exception {
    return client.send(request(path).header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(body.toString())).build(), BodyHandlers.ofString());
  }

  private HttpResponse<String> get(final String path) throws Exception {
    return client.send(request(path).GET().build(), BodyHandlers.ofString());
  }

  private HttpRequest.Builder request(final String path) {
    return HttpRequest.newBuilder(URI.create(getServerHttpUrl(0, "/api/v1/ts/" + getDatabaseName() + "/" + path)))
        .header("Authorization", "Basic " + Base64.getEncoder().encodeToString((USER + ":" + PASSWORD).getBytes(StandardCharsets.UTF_8)));
  }

  private static String encode(final String value) {
    return URLEncoder.encode(value, StandardCharsets.UTF_8);
  }

  /** The user the requests are sent by, in one group with the given settings that may read every type. */
  private void useGroup(final JSONObject group) {
    final ServerSecurity security = getServer(0).getSecurity();
    security.saveGroup(getDatabaseName(), GROUP,
        group.put("types", new JSONObject().put("*", new JSONObject().put("access", new JSONArray().put("readRecord")))));
    security.createUser(new JSONObject().put("name", USER).put("password", security.encodePassword(PASSWORD))
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put(GROUP))));
  }

  /** One sample per second from the first one on, the odd ones of {@code web1} and the even ones of {@code web2}; the first of many is of {@code web3}. */
  private void createType(final String name, final int rows) {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.command("sql", "CREATE TIMESERIES TYPE " + name + " TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE) SHARDS 2");
    final long[] timestamps = new long[rows];
    final Object[] hosts = new Object[rows];
    final Object[] values = new Object[rows];
    for (int i = 0; i < rows; i++) {
      timestamps[i] = (i + 1) * 1000L;
      hosts[i] = i == 0 && rows == MANY_ROWS ? "web3" : i % 2 == 0 ? "web1" : "web2";
      values[i] = i + 1.0;
    }
    database.transaction(() -> {
      try {
        ((LocalTimeSeriesType) database.getSchema().getType(name)).getEngine().appendSamples(timestamps, hosts, values);
      } catch (final Exception e) {
        throw new IllegalStateException(e);
      }
    });
  }
}
