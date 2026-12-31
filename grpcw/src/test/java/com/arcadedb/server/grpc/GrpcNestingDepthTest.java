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

import com.arcadedb.database.Database;
import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.MutableEmbeddedDocument;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.grpc.ArcadeDbGrpcService.ProjectionConfig;
import com.arcadedb.server.grpc.ProjectionSettings.ProjectionEncoding;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;
import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ServerCallStreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntFunction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * A protobuf decoder refuses a message nested more than 100 levels deep, and a map costs three levels (GrpcMap, its entry, the GrpcValue
 * of the value), so a document with a map nested 33 levels deep was encoded into a response that no client can read: the call
 * succeeded on the server and failed on the client with {@code CANCELLED: Failed to read message}, after the statement of an
 * auto-commit command had been committed. The server now answers {@code RESOURCE_EXHAUSTED}, as it does for a result larger than
 * its message size (issue #14141).
 */
class GrpcNestingDepthTest extends BaseGraphServerTest {
  private static final String TYPE = "NestingDepth";

  private ArcadeDbGrpcService service;

  @BeforeEach
  void setupService() {
    final String databasePath = getServer(0).getRootPath() + File.separator + "databases";
    service = new ArcadeDbGrpcService(databasePath, getServer(0), 0L, 0L, 0L);
    final Database db = database();
    db.getSchema().createDocumentType(TYPE);
    db.getSchema().createDocumentType("NestingEmbedded");
    db.transaction(() -> {
      for (final int depth : new int[] { 10, 31, 32, 33, 100 })
        store(db, "map", depth, maps(1, depth));
      for (final int depth : new int[] { 48, 49 })
        store(db, "list", depth, lists(1, depth));
      // a decimal is a message of its own, one level below the innermost list
      store(db, "decimals", 48, lists(new BigDecimal("1.5"), 48));
    });
  }

  @AfterEach
  void teardownService() {
    if (service != null)
      service.close();
  }

  private Database database() {
    return getServerDatabase(0, getDatabaseName());
  }

  private static void store(final Database db, final String shape, final int depth, final Object value) {
    db.newDocument(TYPE).set("shape", shape).set("depth", depth).set("p", value).save();
  }

  private static Object maps(final Object leaf, final int depth) {
    Object value = leaf;
    for (int i = 0; i < depth; i++) {
      final Map<String, Object> map = new LinkedHashMap<>();
      map.put("a", value);
      value = map;
    }
    return value;
  }

  private static Object lists(final Object leaf, final int depth) {
    Object value = leaf;
    for (int i = 0; i < depth; i++)
      value = List.of(value);
    return value;
  }

  private DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build();
  }

  private static String where(final String shape, final int depth) {
    return " where shape = '" + shape + "' and depth = " + depth;
  }

  private Outcome<ExecuteQueryResponse> executeQuery(final String shape, final int depth) {
    final Outcome<ExecuteQueryResponse> outcome = new Outcome<>();
    service.executeQuery(ExecuteQueryRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
        .setQuery("select p from " + TYPE + where(shape, depth)).build(), outcome);
    return outcome;
  }

  private Outcome<QueryResult> streamQuery(final String shape, final int depth, final StreamQueryRequest.RetrievalMode mode) {
    final Outcome<QueryResult> outcome = new Outcome<>();
    service.streamQuery(StreamQueryRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
        .setRetrievalMode(mode).setQuery("select p from " + TYPE + where(shape, depth)).build(), outcome);
    return outcome;
  }

  private Outcome<ExecuteCommandResponse> executeCommand(final String command) {
    final Outcome<ExecuteCommandResponse> outcome = new Outcome<>();
    service.executeCommand(ExecuteCommandRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
        .setCommand(command).setReturnRows(true).build(), outcome);
    return outcome;
  }

  private Outcome<LookupByRidResponse> lookupByRid(final String shape, final int depth) {
    final String rid;
    try (final ResultSet rows = database().query("sql", "select from " + TYPE + where(shape, depth))) {
      rid = rows.next().getIdentity().orElseThrow().toString();
    }
    final Outcome<LookupByRidResponse> outcome = new Outcome<>();
    service.lookupByRid(LookupByRidRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setRid(rid).build(),
        outcome);
    return outcome;
  }

  @Test
  void aResponseTheServerSendsIsOneAClientCanParse() throws Exception {
    for (final int depth : new int[] { 10, 32 }) {
      // what a client does with the bytes: its parser stops at 100 levels
      final ExecuteQueryResponse parsed = ExecuteQueryResponse.parseFrom(executeQuery("map", depth).answer().toByteArray());
      assertThat(parsed.getResults(0).getRecordsCount()).as("depth %d", depth).isEqualTo(1);
    }
    final ExecuteQueryResponse parsed = ExecuteQueryResponse.parseFrom(executeQuery("list", 48).answer().toByteArray());
    assertThat(parsed.getResults(0).getRecordsCount()).isEqualTo(1);
  }

  @Test
  void aMapNestedBeyondWhatAClientCanParseIsRefusedInsteadOfSentUnreadable() {
    for (final int depth : new int[] { 33, 100 })
      executeQuery("map", depth).assertRefusedAsTooDeep();
  }

  @Test
  void aListNestedBeyondWhatAClientCanParseIsRefused() {
    executeQuery("list", 49).assertRefusedAsTooDeep();
  }

  @Test
  void streamQueryRefusesWhatAClientCannotParseAndSendsWhatItCan() throws Exception {
    for (final StreamQueryRequest.RetrievalMode mode : StreamQueryRequest.RetrievalMode.values()) {
      if (mode == StreamQueryRequest.RetrievalMode.UNRECOGNIZED)
        continue;
      streamQuery("map", 33, mode).assertRefusedAsTooDeep();
      streamQuery("list", 49, mode).assertRefusedAsTooDeep();

      for (final String shape : new String[] { "list", "decimals" }) {
        final Outcome<QueryResult> sent = streamQuery(shape, 48, mode);
        assertThat(sent.error).as("%s, %s", mode, shape).isNull();
        int records = 0;
        for (final QueryResult batch : sent.messages)
          records += QueryResult.parseFrom(batch.toByteArray()).getRecordsCount();
        assertThat(records).as("%s, %s", mode, shape).isEqualTo(1);
      }
    }
  }

  @Test
  void lookupByRidRefusesWhatAClientCannotParseAndSendsWhatItCan() throws Exception {
    lookupByRid("map", 33).assertRefusedAsTooDeep();
    lookupByRid("list", 49).assertRefusedAsTooDeep();

    for (final String shape : new String[] { "list", "decimals" })
      assertThat(LookupByRidResponse.parseFrom(lookupByRid(shape, 48).answer().toByteArray()).getFound()).as(shape).isTrue();
    assertThat(LookupByRidResponse.parseFrom(lookupByRid("map", 32).answer().toByteArray()).getFound()).isTrue();
  }

  @Test
  void executeCommandRefusesWhatAClientCannotParseAndSendsWhatItCan() throws Exception {
    executeCommand("select p from " + TYPE + where("map", 33)).assertRefusedAsTooDeep();
    executeCommand("select p from " + TYPE + where("list", 49)).assertRefusedAsTooDeep();

    for (final String shape : new String[] { "list", "decimals" }) {
      final ExecuteCommandResponse parsed = ExecuteCommandResponse.parseFrom(
          executeCommand("select p from " + TYPE + where(shape, 48)).answer().toByteArray());
      assertThat(parsed.getRecordsCount()).as(shape).isEqualTo(1);
    }
  }

  @Test
  void theWriteOfAnAutoCommitCommandIsNotCommittedWhenItsRowsAreRefused() {
    // the rows are encoded before the commit: a client told RESOURCE_EXHAUSTED must not find the statement applied
    executeCommand("update " + TYPE + " set touched = true return after" + where("map", 33)).assertRefusedAsTooDeep();

    try (final ResultSet rows = database().query("sql", "select from " + TYPE + " where touched = true")) {
      assertThat(rows.hasNext()).as("the refused update must be rolled back").isFalse();
    }

    // the same statement on a row a client can read is answered and committed
    assertThat(executeCommand("update " + TYPE + " set touched = true return after" + where("map", 32)).answer().getRecordsCount())
        .isEqualTo(1);
    try (final ResultSet rows = database().query("sql", "select from " + TYPE + " where touched = true")) {
      assertThat(rows.stream().count()).isEqualTo(1);
    }
  }

  /**
   * The value of a facet bucket sits one message deeper than the value of a row's property (GrpcFacets, the entry of the facet,
   * GrpcFacetResult, GrpcFacetBucket, GrpcValue), so a value a row may still carry is one level too deep for a bucket: counted
   * from the depth of a row, it went out in facets no client could read.
   */
  @Test
  void aFacetValueIsRefusedWhenAClientCannotParseItAndSentWhenItCan() throws Exception {
    // a terms facet counts a map as one value and a list by its items, so the list of 49 levels gives a value of 48
    for (final String facetOf : new String[] { where("map", 32), where("list", 49) }) {
      final String query = "select shape from " + TYPE + facetOf + " FACETS p TERMS";

      final Outcome<ExecuteQueryResponse> queried = new Outcome<>();
      service.executeQuery(ExecuteQueryRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setQuery(query)
          .build(), queried);
      queried.assertRefusedAsTooDeep();

      executeCommand(query).assertRefusedAsTooDeep();

      for (final StreamQueryRequest.RetrievalMode mode : StreamQueryRequest.RetrievalMode.values()) {
        if (mode == StreamQueryRequest.RetrievalMode.UNRECOGNIZED)
          continue;
        final Outcome<QueryResult> streamed = new Outcome<>();
        service.streamQuery(StreamQueryRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
            .setRetrievalMode(mode).setQuery(query).build(), streamed);
        assertThat(streamed.error).as("%s, %s", mode, facetOf).isInstanceOf(StatusRuntimeException.class);
        final Status status = ((StatusRuntimeException) streamed.error).getStatus();
        assertThat(status.getCode()).as("%s, %s", mode, facetOf).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
        assertThat(status.getDescription()).contains("nested too deeply");
        // the facets go out on the terminal batch: whatever went out ahead of the refusal is a batch a client reads
        for (final QueryResult batch : streamed.messages)
          assertThat(QueryResult.parseFrom(batch.toByteArray()).hasFacets()).as("%s, %s", mode, facetOf).isFalse();
      }
    }

    // one level less is a value a client reads, and it is sent: the limit is the decoder's, not one level short of it
    for (final String facetOf : new String[] { where("map", 31), where("list", 48) }) {
      final String query = "select shape from " + TYPE + facetOf + " FACETS p TERMS";

      final Outcome<ExecuteQueryResponse> queried = new Outcome<>();
      service.executeQuery(ExecuteQueryRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setQuery(query)
          .build(), queried);
      assertThat(ExecuteQueryResponse.parseFrom(queried.answer().toByteArray()).getFacets().getResultsOrThrow("p").getBucketsCount())
          .as(facetOf).isEqualTo(1);

      assertThat(ExecuteCommandResponse.parseFrom(executeCommand(query).answer().toByteArray()).getFacets().getResultsOrThrow("p")
          .getBucketsCount()).as(facetOf).isEqualTo(1);

      for (final StreamQueryRequest.RetrievalMode mode : StreamQueryRequest.RetrievalMode.values()) {
        if (mode == StreamQueryRequest.RetrievalMode.UNRECOGNIZED)
          continue;
        final Outcome<QueryResult> streamed = new Outcome<>();
        service.streamQuery(StreamQueryRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
            .setRetrievalMode(mode).setQuery(query).build(), streamed);
        assertThat(streamed.error).as("%s, %s", mode, facetOf).isNull();
        int buckets = 0;
        for (final QueryResult batch : streamed.messages)
          buckets += QueryResult.parseFrom(batch.toByteArray()).getFacets().getResultsMap().values().stream()
              .mapToInt(GrpcFacetResult::getBucketsCount).sum();
        assertThat(buckets).as("%s, %s", mode, facetOf).isEqualTo(1);
      }
    }
  }

  /**
   * The shapes only the record-aware encoder of the service writes, each nested until the decoder refuses it: the encoder must
   * refuse exactly the levels that do not parse, counting what it writes rather than the Java class of the value.
   */
  @Test
  void theServiceEncoderRefusesExactlyWhatAClientCannotParse() {
    final Database db = database();
    final Document stored;
    try (final ResultSet rows = db.query("sql", "select from " + TYPE + where("map", 10))) {
      stored = rows.next().toElement();
    }

    final Map<String, IntFunction<Object>> shapes = new LinkedHashMap<>();
    // the Gson encoder
    shapes.put("gson objects", levels -> {
      JsonElement json = new JsonPrimitive(1);
      for (int i = 0; i < levels; i++) {
        final JsonObject object = new JsonObject();
        object.add("a", json);
        json = object;
      }
      return json;
    });
    shapes.put("gson arrays around a decimal", levels -> {
      JsonElement json = new JsonPrimitive(new BigDecimal("1.5"));
      for (int i = 0; i < levels; i++) {
        final JsonArray array = new JsonArray();
        array.add(json);
        json = array;
      }
      return json;
    });
    // a row with columns of its own is a map
    shapes.put("rows", levels -> {
      Object value = 1;
      for (int i = 0; i < levels; i++) {
        final ResultInternal row = new ResultInternal();
        row.setProperty("a", value);
        value = row;
      }
      return value;
    });
    // a row that is just its record is that record, written once: a link, a map or JSON bytes as the request asks
    shapes.put("maps around a row that is a record", levels -> maps(new ResultInternal(stored), levels));
    shapes.put("lists around a record", levels -> lists(stored, levels));
    shapes.put("embedded documents", levels -> {
      final MutableDocument root = db.newDocument(TYPE);
      MutableEmbeddedDocument embedded = root.newEmbeddedDocument("NestingEmbedded", "e");
      for (int i = 1; i < levels; i++)
        embedded = embedded.newEmbeddedDocument("NestingEmbedded", "e");
      embedded.set("v", 1);
      return root.get("e");
    });
    shapes.put("rows, maps and lists in each other", levels -> {
      Object value = new BigDecimal("1.5");
      for (int i = 0; i < levels; i++) {
        if (i % 3 == 0) {
          final ResultInternal row = new ResultInternal();
          row.setProperty("a", value);
          value = row;
        } else if (i % 3 == 1)
          value = maps(value, 1);
        else
          value = lists(value, 1);
      }
      return value;
    });

    final List<ProjectionConfig> projections = new ArrayList<>();
    projections.add(null);
    for (final ProjectionEncoding encoding : new ProjectionEncoding[] { ProjectionEncoding.PROJECTION_AS_LINK,
        ProjectionEncoding.PROJECTION_AS_MAP, ProjectionEncoding.PROJECTION_AS_JSON })
      projections.add(new ProjectionConfig(true, encoding, 0));

    db.transaction(() -> {
      for (final Map.Entry<String, IntFunction<Object>> shape : shapes.entrySet())
        for (int p = 0; p < projections.size(); p++) {
          final ProjectionEncoding encoding = projections.get(p) == null ? null : projections.get(p).enc;
          int sent = 0;
          int refused = 0;
          for (int levels = 20; levels <= 55; levels++) {
            final ResultInternal row = new ResultInternal();
            row.setProperty("p", shape.getValue().apply(levels));

            // the authority: the row as the encoder writes it when nothing stops it, parsed as a client parses it
            final boolean readable = isReadable(
                service.convertResultToGrpcRecord(row, db, projection(encoding), GrpcEncodingBudget.ofDefault().valuesAt(-1_000_000)));
            final StatusRuntimeException refusal = catchThrowableOfType(StatusRuntimeException.class,
                () -> service.convertResultToGrpcRecord(row, db, projection(encoding), GrpcEncodingBudget.ofDefault()));
            assertThat(refusal == null).as("%d levels of %s, projection %s", levels, shape.getKey(), encoding).isEqualTo(readable);
            if (refusal != null) {
              assertThat(refusal.getStatus().getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
              assertThat(refusal.getStatus().getDescription()).contains("nested too deeply");
              refused++;
            } else
              sent++;
          }
          // the scan still reaches both sides of the decoder's limit
          assertThat(sent).as("%s, projection %s: levels a client reads", shape.getKey(), encoding).isPositive();
          assertThat(refused).as("%s, projection %s: levels a client cannot read", shape.getKey(), encoding).isPositive();
        }
    });
  }

  private static ProjectionConfig projection(final ProjectionEncoding encoding) {
    return encoding == null ? null : new ProjectionConfig(true, encoding, 0);
  }

  private static boolean isReadable(final GrpcRecord record) {
    try {
      ExecuteQueryResponse.parseFrom(
          ExecuteQueryResponse.newBuilder().addResults(QueryResult.newBuilder().addRecords(record)).build().toByteArray());
      return true;
    } catch (final InvalidProtocolBufferException tooDeep) {
      assertThat(tooDeep).hasMessageContaining("too many levels of nesting");
      return false;
    }
  }

  @Test
  void aRowThatIsItsRecordIsCountedOnce() throws Exception {
    final Database db = database();
    // 31 maps around a sub-query row that is a stored record: the record goes out as a link, at level 98 of the response. Counting
    // the row and its record as a map each refused it, though a client reads it
    final Result[] row = new Result[1];
    db.transaction(() -> {
      try (final ResultSet rows = db.query("sql", "select from " + TYPE + where("map", 10))) {
        final ResultInternal outer = new ResultInternal();
        outer.setProperty("p", maps(new ResultInternal(rows.next().toElement()), 31));
        row[0] = outer;
      }
      final GrpcRecord record = service.convertResultToGrpcRecord(row[0], db, null);
      assertThat(isReadable(record)).isTrue();
    });
  }

  /** What the client of a call sees: its messages, its end and its failure. */
  private static final class Outcome<T> extends ServerCallStreamObserver<T> {
    final List<T> messages = new ArrayList<>();
    Throwable     error;
    boolean       completed;

    T answer() {
      assertThat(error).as("the call must be answered").isNull();
      assertThat(messages).hasSize(1);
      assertThat(completed).isTrue();
      return messages.getFirst();
    }

    void assertRefusedAsTooDeep() {
      assertThat(error).as("the call must be refused").isInstanceOf(StatusRuntimeException.class);
      final Status status = ((StatusRuntimeException) error).getStatus();
      assertThat(status.getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
      assertThat(status.getDescription()).contains("nested too deeply");
      // nothing unreadable went out ahead of the refusal
      assertThat(messages).isEmpty();
      assertThat(completed).isFalse();
    }

    @Override
    public void onNext(final T value) {
      messages.add(value);
    }

    @Override
    public void onError(final Throwable t) {
      error = t;
    }

    @Override
    public void onCompleted() {
      completed = true;
    }

    @Override
    public boolean isCancelled() {
      return false;
    }

    @Override
    public void setOnCancelHandler(final Runnable onCancelHandler) {
    }

    @Override
    public void setCompression(final String compression) {
    }

    @Override
    public boolean isReady() {
      return true;
    }

    @Override
    public void setOnReadyHandler(final Runnable onReadyHandler) {
    }

    @Override
    public void request(final int count) {
    }

    @Override
    public void setMessageCompression(final boolean enable) {
    }

    @Override
    public void disableAutoInboundFlowControl() {
    }
  }
}
