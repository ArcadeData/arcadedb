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
package com.arcadedb.server.grpc;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.schema.LocalTimeSeriesType;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.security.ServerSecurity;
import io.grpc.ClientInterceptors;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * The {@code resultSetLimit} and the {@code readTimeout} of a user's groups on the time-series RPCs, as {@code TimeSeriesGroupLimitsIT}
 * has them for the HTTP endpoints.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public class GrpcTimeSeriesGroupLimitsIT extends BaseGrpcServerTest {
  private static final String TYPE_NAME = "reading";
  private static final int    CEILING   = 20;
  private static final int    LIMIT     = 5;
  private static final int    SAMPLES   = 40;
  private static final String GROUP     = "timeSeriesReaders";
  private static final String USER      = "timeSeriesReader";
  private static final String PASSWORD  = "timeSeriesPwd";

  private ManagedChannel                                  channel;
  private ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub stub;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GrpcServer:com.arcadedb.server.grpc.GrpcServerPlugin");
    GlobalConfiguration.SERVER_GRPC_TIMESERIES_MAX_RESULT_ROWS.setValue(CEILING);
  }

  @BeforeEach
  void setUpClient() {
    channel = ManagedChannelBuilder.forAddress("localhost", getServerGrpcPort()).usePlaintext().build();
    stub = ArcadeDbServiceGrpc.newBlockingStub(
        ClientInterceptors.intercept(channel, new GrpcTestAuthInterceptor(USER, PASSWORD, getDatabaseName())));
    createType(TYPE_NAME, SAMPLES);
  }

  @AfterEach
  void shutdownClient() throws InterruptedException {
    try {
      final ServerSecurity security = getServer(0).getSecurity();
      if (security.existsUser(USER))
        security.dropUser(USER);
      security.deleteGroup(getDatabaseName(), GROUP);
      channel.shutdown();
      channel.awaitTermination(5, TimeUnit.SECONDS);
    } finally {
      GlobalConfiguration.SERVER_GRPC_TIMESERIES_MAX_RESULT_ROWS.reset();
      GlobalConfiguration.SERVER_PLUGINS.setValue("");
    }
  }

  @Test
  void theRowsAreCutToTheLimitOfTheGroup() {
    useGroup(new JSONObject().put("resultSetLimit", LIMIT));

    for (final int limit : new int[] { 0, CEILING }) {
      final Answer answer = read(query(TYPE_NAME).setLimit(limit));
      assertThat(answer.timestamps).containsExactlyElementsOf(oldest(LIMIT));
      assertThat(answer.truncated).isTrue();
    }

    final Answer whole = read(query(TYPE_NAME).setToTimestamp(LIMIT * 1000L));
    assertThat(whole.timestamps).containsExactlyElementsOf(oldest(LIMIT));
    assertThat(whole.truncated).isFalse();
  }

  @Test
  void theBucketsAreCutToTheLimitOfTheGroup() {
    useGroup(new JSONObject().put("resultSetLimit", LIMIT));

    final Answer answer = read(aggregated(TYPE_NAME, 1).setToTimestamp(CEILING * 1000L));
    assertThat(answer.timestamps).containsExactlyElementsOf(oldest(LIMIT));
    assertThat(answer.truncated).isTrue();
  }

  @Test
  void theCeilingOfTheServerStillRefuses() {
    useGroup(new JSONObject().put("resultSetLimit", CEILING + 5));

    assertFails(query(TYPE_NAME), Status.Code.RESOURCE_EXHAUSTED, "the result exceeds the maximum of " + CEILING);
    assertFails(aggregated(TYPE_NAME, 1), Status.Code.RESOURCE_EXHAUSTED, "grpcTimeSeriesMaxResultRows");
    // a group limit above the ceiling refuses nothing the ceiling lets through
    assertThat(read(query(TYPE_NAME).setToTimestamp(CEILING * 1000L)).timestamps).hasSize(CEILING);
  }

  @Test
  void aLimitOfZeroAnswersNoRow() {
    useGroup(new JSONObject().put("resultSetLimit", 0));

    final Answer answer = read(query(TYPE_NAME));
    assertThat(answer.timestamps).isEmpty();
    assertThat(answer.truncated).isTrue();
    assertThat(stub.timeSeriesLatest(TimeSeriesLatestRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
        .setType(TYPE_NAME).build()).getFound()).isFalse();
  }

  @Test
  void aReadEndsWithTheTimeoutOfTheGroup() {
    createType("history", 300_000);
    useGroup(new JSONObject().put("readTimeout", 1));

    // few buckets, or a host that has the oldest sample alone: the ceiling of the server must not end the scan first
    final TimeSeriesTagFilter oneSample = TimeSeriesTagFilter.newBuilder().putEquals("host", GrpcValue.newBuilder().setStringValue("web2").build())
        .build();
    assertFails(query("history").setTags(oneSample), Status.Code.DEADLINE_EXCEEDED, "group readTimeout of 1ms");
    final TimeSeriesQueryRequest.Builder wide = aggregated("history", 1);
    wide.getAggregationBuilder().setBucketIntervalMs(86_400_000L);
    assertFails(wide, Status.Code.DEADLINE_EXCEEDED, "group readTimeout of 1ms");
  }

  @Test
  void anAggregationNamesNoMoreThanTheAggregationsOfTheType() {
    useGroup(new JSONObject());

    assertThat(read(aggregated(TYPE_NAME, 15).setToTimestamp(5_000L)).timestamps).hasSize(5);
    assertFails(aggregated(TYPE_NAME, 16).setToTimestamp(5_000L), Status.Code.INVALID_ARGUMENT, "at most 15");
  }

  private record Answer(List<Long> timestamps, boolean truncated) {
  }

  private Answer read(final TimeSeriesQueryRequest.Builder request) {
    final List<Long> timestamps = new ArrayList<>();
    boolean truncated = false;
    final Iterator<TimeSeriesQueryResult> stream = stub.timeSeriesQuery(request.build());
    while (stream.hasNext()) {
      final TimeSeriesQueryResult message = stream.next();
      message.getRowsList().forEach(row -> timestamps.add(row.getValues(0).getInt64Value()));
      message.getBucketsList().forEach(bucket -> timestamps.add(bucket.getTimestamp()));
      if (message.getLast())
        truncated = message.getTruncated();
    }
    return new Answer(timestamps, truncated);
  }

  private void assertFails(final TimeSeriesQueryRequest.Builder request, final Status.Code code, final String message) {
    final StatusRuntimeException failure = catchThrowableOfType(StatusRuntimeException.class, () -> read(request));
    assertThat(failure).isNotNull();
    assertThat(failure.getStatus().getCode()).as(failure.getMessage()).isEqualTo(code);
    assertThat(failure.getStatus().getDescription()).contains(message);
  }

  private static List<Long> oldest(final int count) {
    final List<Long> timestamps = new ArrayList<>(count);
    for (int i = 1; i <= count; i++)
      timestamps.add(i * 1000L);
    return timestamps;
  }

  private TimeSeriesQueryRequest.Builder query(final String type) {
    return TimeSeriesQueryRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setType(type).setBatchSize(2);
  }

  private TimeSeriesQueryRequest.Builder aggregated(final String type, final int requests) {
    final TimeSeriesAggregation.Builder aggregation = TimeSeriesAggregation.newBuilder().setBucketIntervalMs(1_000L);
    for (int i = 0; i < requests; i++)
      aggregation.addRequests(
          TimeSeriesAggregationRequest.newBuilder().setField("value").setType(TimeSeriesAggregationType.TS_AGG_AVG).setAlias("a" + i));
    return query(type).setAggregation(aggregation);
  }

  private static DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder().setUsername(USER).setPassword(PASSWORD).build();
  }

  /** The user the calls are made by, in one group with the given settings that may read every type. */
  private void useGroup(final JSONObject group) {
    final ServerSecurity security = getServer(0).getSecurity();
    security.saveGroup(getDatabaseName(), GROUP,
        group.put("types", new JSONObject().put("*", new JSONObject().put("access", new JSONArray().put("readRecord")))));
    security.createUser(new JSONObject().put("name", USER).put("password", security.encodePassword(PASSWORD))
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put(GROUP))));
  }

  /** One sample per second from the first one on. */
  private void createType(final String name, final int rows) {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.command("sql", "CREATE TIMESERIES TYPE " + name + " TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE) SHARDS 2");
    final long[] timestamps = new long[rows];
    final Object[] hosts = new Object[rows];
    final Object[] values = new Object[rows];
    for (int i = 0; i < rows; i++) {
      timestamps[i] = (i + 1) * 1000L;
      hosts[i] = i == 0 ? "web2" : "web1";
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
