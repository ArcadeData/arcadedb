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

import com.arcadedb.database.Database;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.http.handler.prometheus.PrometheusTypes.Label;
import com.arcadedb.server.http.handler.prometheus.PrometheusTypes.Sample;
import com.arcadedb.server.http.handler.prometheus.PrometheusTypes.TimeSeries;
import com.arcadedb.server.http.handler.prometheus.PrometheusTypes.WriteRequest;
import org.junit.jupiter.api.Test;
import org.xerial.snappy.Snappy;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for PromQL HTTP API endpoints.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class PromQLHttpHandlerIT extends BaseGraphServerTest {

  private void ingestTestData(final int serverIndex) throws Exception {
    // Metric: prom_cpu with host label
    postPromWrite(serverIndex, new WriteRequest(List.of(
        new TimeSeries(
            List.of(new Label("__name__", "prom_cpu"), new Label("host", "server1")),
            List.of(new Sample(10.0, 1000), new Sample(20.0, 2000), new Sample(30.0, 3000),
                new Sample(40.0, 4000), new Sample(50.0, 5000))
        ),
        new TimeSeries(
            List.of(new Label("__name__", "prom_cpu"), new Label("host", "server2")),
            List.of(new Sample(60.0, 1000), new Sample(70.0, 2000), new Sample(80.0, 3000))
        )
    )));

    // Metric: prom_http_total (counter-like) with method label
    postPromWrite(serverIndex, new WriteRequest(List.of(
        new TimeSeries(
            List.of(new Label("__name__", "prom_http_total"), new Label("method", "GET")),
            List.of(new Sample(100.0, 1000), new Sample(150.0, 2000), new Sample(200.0, 3000),
                new Sample(250.0, 4000), new Sample(300.0, 5000))
        )
    )));
  }

  @Test
  void instantQuery() throws Exception {
    testEachServer(serverIndex -> {
      ingestTestData(serverIndex);
      final JSONObject result = getPromQL(serverIndex, "query", "query=" + encode("prom_cpu") + "&time=5");
      assertThat(result.getString("status")).isEqualTo("success");
      final JSONObject data = result.getJSONObject("data");
      assertThat(data.getString("resultType")).isEqualTo("vector");
      final JSONArray resultArr = data.getJSONArray("result");
      assertThat(resultArr.length()).isGreaterThan(0);
    });
  }

  @Test
  void instantQueryWithLabelFilter() throws Exception {
    testEachServer(serverIndex -> {
      ingestTestData(serverIndex);
      final JSONObject result = getPromQL(serverIndex, "query",
          "query=" + encode("prom_cpu{host=\"server1\"}") + "&time=5");
      assertThat(result.getString("status")).isEqualTo("success");
      final JSONArray resultArr = result.getJSONObject("data").getJSONArray("result");
      assertThat(resultArr.length()).isEqualTo(1);
      assertThat(resultArr.getJSONObject(0).getJSONObject("metric").getString("host")).isEqualTo("server1");
    });
  }

  @Test
  void rangeQuery() throws Exception {
    testEachServer(serverIndex -> {
      ingestTestData(serverIndex);
      final JSONObject result = getPromQL(serverIndex, "query_range",
          "query=" + encode("prom_cpu") + "&start=1&end=5&step=1");
      assertThat(result.getString("status")).isEqualTo("success");
      final JSONObject data = result.getJSONObject("data");
      assertThat(data.getString("resultType")).isEqualTo("matrix");
      final JSONArray resultArr = data.getJSONArray("result");
      assertThat(resultArr.length()).isGreaterThan(0);
      // Each series should have "values" array
      assertThat(resultArr.getJSONObject(0).has("values")).isTrue();
    });
  }

  @Test
  void rangeQueryWithRate() throws Exception {
    testEachServer(serverIndex -> {
      ingestTestData(serverIndex);
      final JSONObject result = getPromQL(serverIndex, "query_range",
          "query=" + encode("rate(prom_http_total[5s])") + "&start=1&end=5&step=1");
      assertThat(result.getString("status")).isEqualTo("success");
      assertThat(result.getJSONObject("data").getString("resultType")).isEqualTo("matrix");
    });
  }

  @Test
  void labels() throws Exception {
    testEachServer(serverIndex -> {
      ingestTestData(serverIndex);
      final JSONObject result = getPromQL(serverIndex, "labels", "");
      assertThat(result.getString("status")).isEqualTo("success");
      final JSONArray data = result.getJSONArray("data");
      boolean hasName = false;
      for (int i = 0; i < data.length(); i++)
        if ("__name__".equals(data.getString(i)))
          hasName = true;
      assertThat(hasName).isTrue();
    });
  }

  @Test
  void labelValuesForName() throws Exception {
    testEachServer(serverIndex -> {
      ingestTestData(serverIndex);
      final JSONObject result = getPromQLLabelValues(serverIndex, "__name__");
      assertThat(result.getString("status")).isEqualTo("success");
      final JSONArray data = result.getJSONArray("data");
      assertThat(data.length()).isGreaterThanOrEqualTo(2);
      boolean hasCpu = false;
      boolean hasHttp = false;
      for (int i = 0; i < data.length(); i++) {
        if ("prom_cpu".equals(data.getString(i)))
          hasCpu = true;
        if ("prom_http_total".equals(data.getString(i)))
          hasHttp = true;
      }
      assertThat(hasCpu).isTrue();
      assertThat(hasHttp).isTrue();
    });
  }

  @Test
  void labelValuesForHost() throws Exception {
    testEachServer(serverIndex -> {
      ingestTestData(serverIndex);
      final JSONObject result = getPromQLLabelValues(serverIndex, "host");
      assertThat(result.getString("status")).isEqualTo("success");
      final JSONArray data = result.getJSONArray("data");
      assertThat(data.length()).isGreaterThanOrEqualTo(2);
    });
  }

  @Test
  void series() throws Exception {
    testEachServer(serverIndex -> {
      ingestTestData(serverIndex);
      final JSONObject result = getPromQL(serverIndex, "series",
          "match%5B%5D=" + encode("prom_cpu") + "&start=0&end=10");
      assertThat(result.getString("status")).isEqualTo("success");
      final JSONArray data = result.getJSONArray("data");
      assertThat(data.length()).isGreaterThan(0);
      assertThat(data.getJSONObject(0).getString("__name__")).isEqualTo("prom_cpu");
    });
  }

  /**
   * Issue #7354: the label-values endpoint answers an O(cardinality) question, and used to do it by materialising
   * and timestamp-sorting every sample of every type carrying the column. It now folds the rows through a bounded
   * visitor instead, so what is pinned here is that the ANSWER did not move: the distinct set, sorted, and nothing
   * else - one entry per distinct value however many samples carry it.
   */
  @Test
  void labelValuesAreTheDistinctSetInSortedOrder() throws Exception {
    testEachServer(serverIndex -> {
      ingestTestData(serverIndex);
      final JSONArray data = getPromQLLabelValues(serverIndex, "host").getJSONArray("data");

      final List<String> values = new ArrayList<>();
      for (int i = 0; i < data.length(); i++)
        values.add(data.getString(i));

      assertThat(values)
          .as("eight samples over two hosts are two values, and the endpoint sorts what it returns")
          .containsExactly("server1", "server2");
    });
  }

  /** A label no type carries is an empty list, not an error and not a partial scan of something else. */
  @Test
  void labelValuesForAnUnknownLabelIsEmpty() throws Exception {
    testEachServer(serverIndex -> {
      ingestTestData(serverIndex);
      final JSONObject result = getPromQLLabelValues(serverIndex, "no_such_label");
      assertThat(result.getString("status")).isEqualTo("success");
      assertThat(result.getJSONArray("data").length()).isZero();
    });
  }

  /**
   * Issue #7354: {@code start}/{@code end} default to the full range on this endpoint, so the no-range form used to
   * read the whole series to enumerate a handful of label sets. The combinations it enumerates are what must not
   * change - one per distinct set of tags, deduplicated across every sample that carries it.
   */
  @Test
  void seriesEnumeratesEachLabelCombinationOnceWithOrWithoutATimeRange() throws Exception {
    testEachServer(serverIndex -> {
      ingestTestData(serverIndex);

      for (final String range : new String[] { "&start=0&end=10", "" }) {
        final JSONArray data = getPromQL(serverIndex, "series", "match%5B%5D=" + encode("prom_cpu") + range)
            .getJSONArray("data");

        final List<String> hosts = new ArrayList<>();
        for (int i = 0; i < data.length(); i++) {
          assertThat(data.getJSONObject(i).getString("__name__")).isEqualTo("prom_cpu");
          hosts.add(data.getJSONObject(i).getString("host"));
        }
        assertThat(hosts)
            .as("eight samples over two hosts are two series, with or without a time range (range='" + range + "')")
            .containsExactlyInAnyOrder("server1", "server2");
      }
    });
  }

  /**
   * Issue #7354: {@code query()} handed this endpoint its rows already sorted by timestamp, so the response came
   * out ordered by when each series first appears. {@code forEachRow} visits shard by shard, which would have
   * reordered it silently - the handler now carries each combination's earliest timestamp and orders by it.
   * <p>
   * The later series is INGESTED FIRST, in its own write, so a handler that answered in traversal order would put
   * it first and this assertion would catch it.
   */
  @Test
  void seriesAreOrderedByTheTimestampEachWasFirstObservedAt() throws Exception {
    testEachServer(serverIndex -> {
      postPromWrite(serverIndex, new WriteRequest(List.of(
          new TimeSeries(
              List.of(new Label("__name__", "prom_ordered"), new Label("host", "later")),
              List.of(new Sample(1.0, 5000), new Sample(2.0, 6000))))));
      postPromWrite(serverIndex, new WriteRequest(List.of(
          new TimeSeries(
              List.of(new Label("__name__", "prom_ordered"), new Label("host", "earlier")),
              List.of(new Sample(3.0, 1000), new Sample(4.0, 2000))))));

      final JSONArray data = getPromQL(serverIndex, "series", "match%5B%5D=" + encode("prom_ordered"))
          .getJSONArray("data");

      final List<String> hosts = new ArrayList<>();
      for (int i = 0; i < data.length(); i++)
        hosts.add(data.getJSONObject(i).getString("host"));

      assertThat(hosts)
          .as("earliest sample first, whatever order the rows were written or are traversed in")
          .containsExactly("earlier", "later");
    });
  }

  /**
   * Issue #7712: a null tag reads back as {@code ""} on every layer - {@code TimeSeriesBucket} returns it for a
   * zero-length STRING, the tag dictionary maps null and {@code ""} onto one id, and the sealed store writes a
   * null tag as {@code ""} - and {@code ""} was then offered as a label VALUE. In Prometheus an empty label value
   * means the label is ABSENT, so a Grafana picker fed this showed a blank entry that selects nothing.
   * <p>
   * The type is created by the FIRST series, which is the one carrying the label: a later series that omits it
   * leaves the column null, which is how a real remote-write client produces this.
   */
  @Test
  void labelValuesDoNotOfferTheEmptyStringForASeriesMissingTheLabel() throws Exception {
    testEachServer(serverIndex -> {
      ingestSeriesWithAndWithoutTheLabel(serverIndex);

      final JSONArray data = getPromQLLabelValues(serverIndex, "absent_host").getJSONArray("data");

      final List<String> values = new ArrayList<>();
      for (int i = 0; i < data.length(); i++)
        values.add(data.getString(i));

      assertThat(values).as("the empty string is not one of a label's values in Prometheus")
          .containsExactly("h1");
    });
  }

  /**
   * Issue #7712: the other half. A series is identified by its NON-empty labels, so it is one series whether the
   * label arrived empty or did not arrive at all, and it is never reported carrying an empty label.
   */
  @Test
  void seriesReportsNoEmptyLabelAndMergesTheSeriesThatOnlyDifferByOne() throws Exception {
    testEachServer(serverIndex -> {
      ingestSeriesWithAndWithoutTheLabel(serverIndex);

      final JSONArray data = getPromQL(serverIndex, "series",
          "match%5B%5D=" + encode("prom_absent_label")).getJSONArray("data");

      final List<String> hosts = new ArrayList<>();
      for (int i = 0; i < data.length(); i++) {
        final JSONObject series = data.getJSONObject(i);
        assertThat(series.getString("__name__")).isEqualTo("prom_absent_label");
        assertThat(series.has("absent_host") && series.getString("absent_host").isEmpty())
            .as("an empty label value is an absent label, so it must not be reported at all").isFalse();
        hosts.add(series.has("absent_host") ? series.getString("absent_host") : "<absent>");
      }

      assertThat(hosts).as("the explicitly empty label and the missing one are the SAME series")
          .containsExactlyInAnyOrder("h1", "<absent>");
    });
  }

  /**
   * Three writes of one metric: one series carrying the label, one carrying it EMPTY, and one not carrying it at
   * all. The last two are the same series in the Prometheus data model.
   */
  private void ingestSeriesWithAndWithoutTheLabel(final int serverIndex) throws Exception {
    postPromWrite(serverIndex, new WriteRequest(List.of(
        new TimeSeries(
            List.of(new Label("__name__", "prom_absent_label"), new Label("absent_host", "h1")),
            List.of(new Sample(1.0, 1000), new Sample(2.0, 2000))))));
    postPromWrite(serverIndex, new WriteRequest(List.of(
        new TimeSeries(
            List.of(new Label("__name__", "prom_absent_label"), new Label("absent_host", "")),
            List.of(new Sample(3.0, 3000))))));
    postPromWrite(serverIndex, new WriteRequest(List.of(
        new TimeSeries(
            List.of(new Label("__name__", "prom_absent_label")),
            List.of(new Sample(4.0, 4000))))));
  }

  @Test
  void errorMissingQuery() throws Exception {
    testEachServer(serverIndex -> {
      final JSONObject result = getPromQL(serverIndex, "query", "time=5");
      assertThat(result.getString("status")).isEqualTo("error");
      assertThat(result.getString("errorType")).isEqualTo("bad_data");
    });
  }

  @Test
  void errorNonexistentMetric() throws Exception {
    testEachServer(serverIndex -> {
      final JSONObject result = getPromQL(serverIndex, "query",
          "query=" + encode("nonexistent_metric") + "&time=5");
      assertThat(result.getString("status")).isEqualTo("success");
      assertThat(result.getJSONObject("data").getJSONArray("result").length()).isEqualTo(0);
    });
  }

  @Test
  void errorMalformedPromQL() throws Exception {
    testEachServer(serverIndex -> {
      final JSONObject result = getPromQL(serverIndex, "query",
          "query=" + encode("sum(") + "&time=5");
      assertThat(result.getString("status")).isEqualTo("error");
    });
  }

  @Test
  void binaryExpression() throws Exception {
    testEachServer(serverIndex -> {
      ingestTestData(serverIndex);
      final JSONObject result = getPromQL(serverIndex, "query",
          "query=" + encode("prom_cpu * 2") + "&time=5");
      assertThat(result.getString("status")).isEqualTo("success");
      final JSONArray resultArr = result.getJSONObject("data").getJSONArray("result");
      assertThat(resultArr.length()).isGreaterThan(0);
    });
  }

  // Regression: #16263
  @Test
  void comparisonWithInf() throws Exception {
    testEachServer(serverIndex -> {
      ingestTestData(serverIndex);
      final JSONObject result = getPromQL(serverIndex, "query",
          "query=" + encode("prom_cpu / (prom_cpu - 50) < Inf") + "&time=5");
      assertThat(result.getString("status")).isEqualTo("success");
      final JSONArray resultArr = result.getJSONObject("data").getJSONArray("result");
      assertThat(resultArr.length()).isEqualTo(1);
      assertThat(resultArr.getJSONObject(0).getJSONObject("metric").getString("host")).isEqualTo("server2");
    });
  }

  @Test
  void aggregationSum() throws Exception {
    testEachServer(serverIndex -> {
      ingestTestData(serverIndex);
      final JSONObject result = getPromQL(serverIndex, "query",
          "query=" + encode("sum(prom_cpu)") + "&time=5");
      assertThat(result.getString("status")).isEqualTo("success");
      final JSONArray resultArr = result.getJSONObject("data").getJSONArray("result");
      assertThat(resultArr.length()).isEqualTo(1);
    });
  }

  @Test
  void emptyResultSet() throws Exception {
    testEachServer(serverIndex -> {
      // Query a metric that has no data ingested
      final JSONObject result = getPromQL(serverIndex, "query",
          "query=" + encode("completely_nonexistent_metric") + "&time=5");
      assertThat(result.getString("status")).isEqualTo("success");
      final JSONArray resultArr = result.getJSONObject("data").getJSONArray("result");
      assertThat(resultArr.length()).isEqualTo(0);
    });
  }

  @Test
  void topkWithKGreaterThanSeriesCount() throws Exception {
    testEachServer(serverIndex -> {
      ingestTestData(serverIndex);
      // prom_cpu has 2 series (server1, server2); ask for topk(10) — should return all 2
      final JSONObject result = getPromQL(serverIndex, "query",
          "query=" + encode("topk(10, prom_cpu)") + "&time=5");
      assertThat(result.getString("status")).isEqualTo("success");
      final JSONArray resultArr = result.getJSONObject("data").getJSONArray("result");
      // Should return all available series (2), not error
      assertThat(resultArr.length()).isLessThanOrEqualTo(2);
      assertThat(resultArr.length()).isGreaterThan(0);
    });
  }

  @Test
  void bottomkWithKGreaterThanSeriesCount() throws Exception {
    testEachServer(serverIndex -> {
      ingestTestData(serverIndex);
      // Ask for bottomk(100) — should return all available series
      final JSONObject result = getPromQL(serverIndex, "query",
          "query=" + encode("bottomk(100, prom_cpu)") + "&time=5");
      assertThat(result.getString("status")).isEqualTo("success");
      final JSONArray resultArr = result.getJSONObject("data").getJSONArray("result");
      assertThat(resultArr.length()).isGreaterThan(0);
    });
  }

  @Test
  void rangeQueryEmptyResult() throws Exception {
    testEachServer(serverIndex -> {
      // Range query on nonexistent metric
      final JSONObject result = getPromQL(serverIndex, "query_range",
          "query=" + encode("nonexistent_range_metric") + "&start=1&end=5&step=1");
      assertThat(result.getString("status")).isEqualTo("success");
      final JSONObject data = result.getJSONObject("data");
      assertThat(data.getString("resultType")).isEqualTo("matrix");
      assertThat(data.getJSONArray("result").length()).isEqualTo(0);
    });
  }

  @Test
  void rangeQueryOverARangeVectorOrAStringIsRefused() throws Exception {
    testEachServer(serverIndex -> {
      ingestTestData(serverIndex);
      // issue #9922: both used to answer 200 with an empty matrix
      final JSONObject rangeVector = getPromQL(serverIndex, "query_range",
          "query=" + encode("prom_cpu[5m]") + "&start=1&end=5&step=1");
      assertThat(rangeVector.getString("status")).isEqualTo("error");
      assertThat(rangeVector.getString("errorType")).isEqualTo("bad_data");
      assertThat(rangeVector.getString("error"))
          .isEqualTo("invalid expression type \"range vector\" for range query, must be Scalar or instant Vector");

      final JSONObject string = getPromQL(serverIndex, "query_range", "query=" + encode("\"a\"") + "&start=1&end=5&step=1");
      assertThat(string.getString("status")).isEqualTo("error");
      assertThat(string.getString("error"))
          .isEqualTo("invalid expression type \"string\" for range query, must be Scalar or instant Vector");
    });
  }

  @Test
  void instantQueryOfARangeSelectorAnswersTheMatrixOfTheWindowSamples() throws Exception {
    testEachServer(serverIndex -> {
      // issue #11982: the evaluator answers a range vector, which the formatter had no branch for, so the endpoint answered
      // {"status":"success","data":{}}. Prometheus answers the raw samples of the window as a matrix.
      postPromWrite(serverIndex, new WriteRequest(List.of(
          new TimeSeries(List.of(new Label("__name__", "prom_cnt_11982"), new Label("host", "a")),
              List.of(new Sample(10.0, 1_700_000_000_000L), new Sample(40.0, 1_700_000_030_000L))),
          new TimeSeries(List.of(new Label("__name__", "prom_cnt_11982"), new Label("host", "b")),
              List.of(new Sample(5.0, 1_700_000_010_000L))))));

      final JSONArray plain = matrixOf(
          getPromQL(serverIndex, "query", "query=" + encode("prom_cnt_11982[1m]") + "&time=1700000040"));
      assertThat(plain.length()).isEqualTo(2);
      assertThat(valuesOfHost(plain, "a")).isEqualTo("1700000000=10 1700000030=40");
      assertThat(valuesOfHost(plain, "b")).isEqualTo("1700000010=5");

      // parenthesised: the same range vector
      final JSONArray parenthesised = matrixOf(
          getPromQL(serverIndex, "query", "query=" + encode("(prom_cnt_11982[1m])") + "&time=1700000040"));
      assertThat(parenthesised.length()).isEqualTo(2);
      assertThat(valuesOfHost(parenthesised, "a")).isEqualTo("1700000000=10 1700000030=40");
      assertThat(valuesOfHost(parenthesised, "b")).isEqualTo("1700000010=5");

      // matcher and offset: the window moves to (1700000000, 1700000030], left-open, and the samples keep their own timestamps
      final JSONArray shifted = matrixOf(getPromQL(serverIndex, "query",
          "query=" + encode("prom_cnt_11982{host=\"a\"}[30s] offset 10s") + "&time=1700000040"));
      assertThat(shifted.length()).isEqualTo(1);
      assertThat(valuesOfHost(shifted, "a")).isEqualTo("1700000030=40");

      // a window holding no sample is an empty matrix, not an empty 'data'
      final JSONArray empty = matrixOf(
          getPromQL(serverIndex, "query", "query=" + encode("prom_cnt_11982[1m]") + "&time=1600000000"));
      assertThat(empty.length()).isEqualTo(0);
    });
  }

  private static JSONArray matrixOf(final JSONObject response) {
    assertThat(response.getString("status")).isEqualTo("success");
    final JSONObject data = response.getJSONObject("data");
    assertThat(data.getString("resultType")).isEqualTo("matrix");
    return data.getJSONArray("result");
  }

  /**
   * The samples of the series of that host as {@code seconds=value} pairs; the series order is the scan's, so it is looked up.
   */
  private static String valuesOfHost(final JSONArray matrix, final String host) {
    for (int i = 0; i < matrix.length(); i++) {
      final JSONObject series = matrix.getJSONObject(i);
      final JSONObject metric = series.getJSONObject("metric");
      if (host.equals(metric.getString("host"))) {
        assertThat(metric.getString("__name__")).isEqualTo("prom_cnt_11982");
        final JSONArray values = series.getJSONArray("values");
        final StringBuilder samples = new StringBuilder();
        for (int v = 0; v < values.length(); v++) {
          final JSONArray pair = values.getJSONArray(v);
          if (v > 0)
            samples.append(' ');
          samples.append(pair.getLong(0)).append('=').append(pair.getString(1));
        }
        return samples.toString();
      }
    }
    return null;
  }

  @Test
  void lookbackDeltaParameter() throws Exception {
    testEachServer(serverIndex -> {
      ingestTestData(serverIndex);
      // Query with a custom lookback_delta
      final JSONObject result = getPromQL(serverIndex, "query",
          "query=" + encode("prom_cpu") + "&time=5&lookback_delta=10m");
      assertThat(result.getString("status")).isEqualTo("success");
      assertThat(result.getJSONObject("data").getJSONArray("result").length()).isGreaterThan(0);
    });
  }

  // --- Helpers ---

  private JSONObject getPromQL(final int serverIndex, final String endpoint, final String queryString) throws Exception {
    final String separator = queryString.isEmpty() ? "" : "?";
    final HttpURLConnection connection = (HttpURLConnection) new URI(
        "http://127.0.0.1:" + getServerHttpPort(serverIndex) + "/api/v1/ts/graph/prom/api/v1/" + endpoint + separator + queryString)
        .toURL()
        .openConnection();
    connection.setRequestMethod("GET");
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));

    final int responseCode = connection.getResponseCode();
    final InputStream is = responseCode >= 400 ? connection.getErrorStream() : connection.getInputStream();
    final String body = readResponse(is);
    return new JSONObject(body);
  }

  private JSONObject getPromQLLabelValues(final int serverIndex, final String labelName) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URI(
        "http://127.0.0.1:" + getServerHttpPort(serverIndex) + "/api/v1/ts/graph/prom/api/v1/label/" + labelName + "/values")
        .toURL()
        .openConnection();
    connection.setRequestMethod("GET");
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));

    final int responseCode = connection.getResponseCode();
    final InputStream is = responseCode >= 400 ? connection.getErrorStream() : connection.getInputStream();
    final String body = readResponse(is);
    return new JSONObject(body);
  }

  private void postPromWrite(final int serverIndex, final WriteRequest writeRequest) throws Exception {
    final byte[] protobufBytes = writeRequest.encode();
    final byte[] compressed = Snappy.compress(protobufBytes);

    final HttpURLConnection connection = (HttpURLConnection) new URI(
        "http://127.0.0.1:" + getServerHttpPort(serverIndex) + "/api/v1/ts/graph/prom/write")
        .toURL()
        .openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
    connection.setRequestProperty("Content-Type", "application/x-protobuf");
    connection.setRequestProperty("Content-Encoding", "snappy");
    connection.setDoOutput(true);
    try (final OutputStream os = connection.getOutputStream()) {
      os.write(compressed);
      os.flush();
    }
    assertThat(connection.getResponseCode()).isEqualTo(204);
  }

  private String readResponse(final InputStream is) throws Exception {
    if (is == null)
      return "{}";
    final ByteArrayOutputStream baos = new ByteArrayOutputStream();
    final byte[] buf = new byte[4096];
    int n;
    while ((n = is.read(buf)) != -1)
      baos.write(buf, 0, n);
    return baos.toString(StandardCharsets.UTF_8);
  }

  private String encode(final String value) {
    return URLEncoder.encode(value, StandardCharsets.UTF_8);
  }

  /**
   * Issue #9386: {@code GET /prom/api/v1/series} must apply the label matchers of {@code match[]}, so it answers the
   * same series {@code /query} answers for the same selector.
   */
  @Test
  void seriesEndpointAppliesTheLabelMatchers() throws Exception {
    testEachServer(serverIndex -> {
      final Database db = getServerDatabase(serverIndex, getDatabaseName());
      db.command("sql", "CREATE TIMESERIES TYPE m9386 TIMESTAMP ts TAGS (host STRING, zone STRING) FIELDS (value DOUBLE)");
      db.transaction(() -> {
        db.command("sql", "INSERT INTO m9386 SET ts = 1000, host = 'h1', zone = 'z1', value = 1.0");
        db.command("sql", "INSERT INTO m9386 SET ts = 1000, host = 'h2', zone = 'z1', value = 2.0");
        db.command("sql", "INSERT INTO m9386 SET ts = 1000, host = 'h3', zone = 'z2', value = 3.0");
      });

      assertThat(hosts(serverIndex, "m9386")).containsExactlyInAnyOrder("h1", "h2", "h3");
      assertThat(hosts(serverIndex, "m9386{host=\"h2\"}")).containsExactly("h2");
      assertThat(hosts(serverIndex, "m9386{host!=\"h2\"}")).containsExactlyInAnyOrder("h1", "h3");
      assertThat(hosts(serverIndex, "m9386{host=~\"h[12]\"}")).containsExactlyInAnyOrder("h1", "h2");
      assertThat(hosts(serverIndex, "m9386{host!~\"h[12]\"}")).containsExactly("h3");
      assertThat(hosts(serverIndex, "m9386{zone=\"z2\"}")).containsExactly("h3");
      assertThat(hosts(serverIndex, "m9386{zone=\"z1\",host=\"h1\"}")).containsExactly("h1");
      assertThat(hosts(serverIndex, "m9386{host=\"nobody\"}")).isEmpty();
      // a label the type does not declare is absent from every series
      assertThat(hosts(serverIndex, "m9386{nolabel=\"x\"}")).isEmpty();
      assertThat(hosts(serverIndex, "m9386{nolabel=\"\"}")).containsExactlyInAnyOrder("h1", "h2", "h3");
      assertThat(hosts(serverIndex, "m9386{nolabel!=\"x\"}")).containsExactlyInAnyOrder("h1", "h2", "h3");
    });
  }

  private List<String> hosts(final int serverIndex, final String selector) throws Exception {
    final String url = getServerHttpUrl(serverIndex,
        "/api/v1/ts/" + getDatabaseName() + "/prom/api/v1/series?match[]=" + URLEncoder.encode(selector, StandardCharsets.UTF_8));
    final HttpURLConnection connection = (HttpURLConnection) new URI(url).toURL().openConnection();
    connection.setRequestMethod("GET");
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
    assertThat(connection.getResponseCode()).isEqualTo(200);
    final JSONObject response;
    try (final InputStream is = connection.getInputStream()) {
      final ByteArrayOutputStream baos = new ByteArrayOutputStream();
      is.transferTo(baos);
      response = new JSONObject(baos.toString(StandardCharsets.UTF_8));
    }
    final JSONArray data = response.getJSONArray("data");
    final List<String> hosts = new ArrayList<>();
    for (int i = 0; i < data.length(); i++)
      hosts.add(data.getJSONObject(i).getString("host"));
    return hosts;
  }
}
