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
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.ServerDatabase;
import com.arcadedb.server.security.ServerSecurity;
import com.arcadedb.utility.FileUtils;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What a {@code GraphBatchLoad} stream holds before it writes: the batch of the database is opened only for a user who may create
 * records, and the records and temporary ids a stream keeps are bounded by their size as well as by their number.
 * <p>
 * The service is driven in process, one callback at a time, so what is asserted is the state while the stream is still open.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GraphBatchLoadBufferTest extends BaseGraphServerTest {
  private static final String NAME   = "GraphBatchLoadBuffer";
  private static final String WRITER = "graphloadwriter";
  private static final String READER = "graphloadreader";
  private static final String ANYONE = "graphloadanytype";
  private static final String PWD    = "graphload-pwd-1";
  private static final int    MB     = 1024 * 1024;

  private ArcadeDbGrpcService service;
  private ServerDatabase      database;

  @BeforeEach
  void createDatabase() {
    service = new ArcadeDbGrpcService(getDatabaseName(), getServer(0));
    database = getServer(0).createDatabase(NAME, ComponentFile.MODE.READ_WRITE);

    final JSONArray write = new JSONArray().put("createRecord").put("readRecord").put("updateRecord");
    createUser(WRITER, new JSONObject().put("*", access("readRecord")).put("Open", new JSONObject().put("access", write))
        .put("OpenLink", new JSONObject().put("access", write)).put("Note", new JSONObject().put("access", write)));
    createUser(READER, new JSONObject().put("*", access("readRecord")).put("Note", new JSONObject().put("access", write)));
    createUser(ANYONE, new JSONObject().put("*", access("createRecord")));
  }

  @AfterEach
  void dropDatabase() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
    if (service != null)
      service.close();
    final ServerSecurity security = getServer(0).getSecurity();
    for (final String user : new String[] { WRITER, READER, ANYONE }) {
      if (security.existsUser(user))
        security.dropUser(user);
      security.deleteGroup(NAME, user);
    }
    if (getServer(0).existsDatabase(NAME))
      getServer(0).dropLocalDatabase(getServer(0).getDatabaseForOperator(NAME).getEmbedded(), NAME);
    FileUtils.deleteRecursively(
        new File(getServer(0).getConfiguration().getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY), NAME));
  }

  @Test
  void aUserWhoCreatesNoGraphRecordOpensNoBatch() throws Exception {
    createSchema();
    final Outcome<GraphBatchResult> refused = new Outcome<>();
    final StreamObserver<GraphBatchChunk> open = service.graphBatchLoad(refused);
    run(() -> open.onNext(firstChunk(READER).build()));

    assertStatus(refused, Status.Code.PERMISSION_DENIED);
    // the first stream was not ended by its client: the database takes another load at once
    loadOneVertex(WRITER);
    assertThat(database.countType("Open", false)).isEqualTo(1);
  }

  @Test
  void aDatabaseWithNoTypesIsAnsweredByTheDefaultAccess() throws Exception {
    final Outcome<GraphBatchResult> refused = new Outcome<>();
    final StreamObserver<GraphBatchChunk> open = service.graphBatchLoad(refused);
    run(() -> open.onNext(firstChunk(READER).build()));
    assertStatus(refused, Status.Code.PERMISSION_DENIED);

    final Outcome<GraphBatchResult> accepted = new Outcome<>();
    final StreamObserver<GraphBatchChunk> empty = service.graphBatchLoad(accepted);
    run(() -> empty.onNext(firstChunk(ANYONE).build()));
    run(empty::onCompleted);
    assertThat(accepted.error).isNull();
    assertThat(accepted.completed).isTrue();
  }

  @Test
  void largeVerticesAreWrittenBeforeTheirNumberFillsTheBuffer() throws Exception {
    createSchema();
    final Outcome<GraphBatchResult> outcome = new Outcome<>();
    final StreamObserver<GraphBatchChunk> stream = service.graphBatchLoad(outcome);
    final GrpcValue text = text(MB);

    run(() -> stream.onNext(firstChunk(WRITER).build()));
    for (int i = 0; i < 40; i++)
      run(() -> stream.onNext(GraphBatchChunk.newBuilder().addRecords(vertex("Open", null, text)).build()));

    assertThat(outcome.error).isNull();
    final long written = database.countType("Open", false);
    assertThat(written).as("vertices written while the stream is open").isBetween(30L, 32L);

    run(stream::onCompleted);
    assertThat(outcome.error).isNull();
    assertThat(outcome.last.getVerticesCreated()).isEqualTo(40);
    assertThat(database.countType("Open", false)).isEqualTo(40);
  }

  @Test
  void largeVerticesOfATypeTheUserMayNotCreateEndTheStreamEarly() throws Exception {
    createSchema();
    final Outcome<GraphBatchResult> outcome = new Outcome<>();
    final StreamObserver<GraphBatchChunk> stream = service.graphBatchLoad(outcome);
    final GrpcValue text = text(MB);

    run(() -> stream.onNext(firstChunk(WRITER).build()));
    for (int i = 0; i < 40 && outcome.error == null; i++)
      run(() -> stream.onNext(GraphBatchChunk.newBuilder().addRecords(vertex("Closed", null, text)).build()));

    assertStatus(outcome, Status.Code.PERMISSION_DENIED);
    assertThat(database.countType("Closed", false)).isZero();
    loadOneVertex(WRITER);
  }

  @Test
  void largeEdgesAreWrittenBeforeTheirNumberFillsTheBuffer() throws Exception {
    createSchema();
    final Outcome<GraphBatchResult> outcome = new Outcome<>();
    final StreamObserver<GraphBatchChunk> stream = service.graphBatchLoad(outcome);
    final GrpcValue text = text(MB);

    run(() -> stream.onNext(
        firstChunk(WRITER).addRecords(vertex("Open", "a", text(1))).addRecords(vertex("Open", "b", text(1))).build()));
    for (int i = 0; i < 40; i++)
      run(() -> stream.onNext(GraphBatchChunk.newBuilder().addRecords(
          GraphBatchRecord.newBuilder().setKind(GraphBatchRecord.Kind.EDGE).setTypeName("OpenLink").setFromRef("a").setToRef("b")
              .putProperties("text", text)).build()));

    assertThat(outcome.error).isNull();
    assertThat(database.countType("OpenLink", false)).as("edges written while the stream is open").isBetween(30L, 32L);

    run(stream::onCompleted);
    assertThat(outcome.error).isNull();
    assertThat(outcome.last.getEdgesCreated()).isEqualTo(40);
    assertThat(database.countType("OpenLink", false)).isEqualTo(40);
  }

  @Test
  void theLengthOfATempIdIsBounded() throws Exception {
    createSchema();
    final String longest = "i".repeat(ArcadeDbGrpcService.GRAPH_BATCH_MAX_TEMP_ID_LENGTH);

    final Outcome<GraphBatchResult> accepted = new Outcome<>();
    final StreamObserver<GraphBatchChunk> stream = service.graphBatchLoad(accepted);
    run(() -> stream.onNext(firstChunk(WRITER).addRecords(vertex("Open", longest, text(1))).build()));
    run(stream::onCompleted);
    assertThat(accepted.error).isNull();
    assertThat(accepted.last.getIdMappingMap()).containsOnlyKeys(longest);

    final Outcome<GraphBatchResult> refused = new Outcome<>();
    final StreamObserver<GraphBatchChunk> next = service.graphBatchLoad(refused);
    run(() -> next.onNext(firstChunk(WRITER).addRecords(vertex("Open", longest + "i", text(1))).build()));
    assertStatus(refused, Status.Code.INVALID_ARGUMENT);
    assertThat(database.countType("Open", false)).isEqualTo(1);
  }

  @Test
  void theTempIdsAreChargedToTheHeapBudgetUntilTheLoadEnds() throws Exception {
    createSchema();
    final long before = QueryHeapBudget.getReservedBytes();
    final Outcome<GraphBatchResult> outcome = new Outcome<>();
    final StreamObserver<GraphBatchChunk> stream = service.graphBatchLoad(outcome);

    run(() -> stream.onNext(tempIds(firstChunk(WRITER, 100), 0, 1_000)));
    assertThat(outcome.error).isNull();
    assertThat(QueryHeapBudget.getReservedBytes()).isGreaterThan(before + 2L * MB);

    run(stream::onCompleted);
    assertThat(outcome.error).isNull();
    assertThat(outcome.last.getVerticesCreated()).isEqualTo(1_000);
    assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(before);
  }

  @Test
  void theTempIdsOfALoadEndedByItsClientAreGivenBack() throws Exception {
    createSchema();
    final long before = QueryHeapBudget.getReservedBytes();
    final StreamObserver<GraphBatchChunk> stream = service.graphBatchLoad(new Outcome<>());

    run(() -> stream.onNext(tempIds(firstChunk(WRITER, 100), 0, 1_000)));
    assertThat(QueryHeapBudget.getReservedBytes()).isGreaterThan(before);
    run(() -> stream.onError(Status.CANCELLED.asRuntimeException()));
    assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(before);
  }

  @Test
  void aLoadWhoseTempIdsPassTheHeapBudgetIsRefused() throws Exception {
    createSchema();
    final long before = QueryHeapBudget.getReservedBytes();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1L);
    final Outcome<GraphBatchResult> outcome = new Outcome<>();
    final StreamObserver<GraphBatchChunk> stream = service.graphBatchLoad(outcome);

    run(() -> stream.onNext(firstChunk(WRITER, 100).build()));
    for (int i = 0; i < 10 && outcome.error == null; i++) {
      final int from = i * 100;
      run(() -> stream.onNext(tempIds(GraphBatchChunk.newBuilder(), from, 100)));
    }

    assertStatus(outcome, Status.Code.RESOURCE_EXHAUSTED);
    assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(before);
    // the ids that fitted named vertices that were written, and the batch gave its slot back
    assertThat(database.countType("Open", false)).isBetween(100L, 900L);
    loadOneVertex(WRITER);
  }

  @Test
  void everyValueOfAContainerIsCounted() {
    final GrpcValue emptyMap = GrpcValue.newBuilder().setMapValue(GrpcMap.newBuilder()).build();
    final GrpcList.Builder list = GrpcList.newBuilder();
    // the first elements take nothing and the others do: none of them stands for the rest
    for (int i = 0; i < 100; i++)
      list.addValues(GrpcValue.newBuilder().setBoolValue(true));
    for (int i = 0; i < 1_000; i++)
      list.addValues(emptyMap);
    final GrpcValue value = GrpcValue.newBuilder().setListValue(list).build();

    assertThat(value.getSerializedSize()).isLessThan(8_000);
    assertThat(GrpcTypeConverter.heapSizeOf(Map.of("list", value))).isGreaterThan(64_000);
    assertThat(GrpcTypeConverter.heapSizeOf(Map.of("text", text(MB)))).isBetween((long) MB, MB + 256L);
  }

  // ---------------------------------------------------------------------------------------------------------------

  private void createSchema() {
    database.getSchema().createDocumentType("Note");
    database.getSchema().createVertexType("Open");
    database.getSchema().createVertexType("Closed");
    database.getSchema().createEdgeType("OpenLink");
  }

  private void createUser(final String name, final JSONObject types) {
    final ServerSecurity security = getServer(0).getSecurity();
    security.saveGroup(NAME, name, new JSONObject().put("access", new JSONArray()).put("types", types));
    if (security.existsUser(name))
      security.dropUser(name);
    security.createUser(new JSONObject().put("name", name).put("password", security.encodePassword(PWD))
        .put("databases", new JSONObject().put(NAME, new JSONArray().put(name))));
  }

  private static JSONObject access(final String name) {
    return new JSONObject().put("access", new JSONArray().put(name));
  }

  private void loadOneVertex(final String user) throws InterruptedException {
    final Outcome<GraphBatchResult> outcome = new Outcome<>();
    final StreamObserver<GraphBatchChunk> stream = service.graphBatchLoad(outcome);
    run(() -> stream.onNext(firstChunk(user).addRecords(vertex("Open", null, text(1))).build()));
    run(stream::onCompleted);
    assertThat(outcome.error).isNull();
    assertThat(outcome.completed).isTrue();
  }

  private static void assertStatus(final Outcome<?> outcome, final Status.Code code) {
    assertThat(outcome.error).as("the stream must be refused").isNotNull();
    assertThat(Status.fromThrowable(outcome.error).getCode()).as(outcome.error.toString()).isEqualTo(code);
  }

  private static GraphBatchChunk.Builder firstChunk(final String user) {
    return firstChunk(user, 0);
  }

  private static GraphBatchChunk.Builder firstChunk(final String user, final int vertexBatchSize) {
    return GraphBatchChunk.newBuilder().setDatabase(NAME)
        .setCredentials(DatabaseCredentials.newBuilder().setUsername(user).setPassword(PWD))
        .setOptions(GraphBatchOptions.newBuilder().setReturnIdMapping(true).setVertexBatchSize(vertexBatchSize));
  }

  /** {@code count} vertices with a temporary id of 3,000 characters each. */
  private static GraphBatchChunk tempIds(final GraphBatchChunk.Builder chunk, final int from, final int count) {
    final String filler = "i".repeat(3_000);
    for (int i = from; i < from + count; i++)
      chunk.addRecords(vertex("Open", filler + i, text(1)));
    return chunk.build();
  }

  private static GraphBatchRecord vertex(final String type, final String tempId, final GrpcValue text) {
    final GraphBatchRecord.Builder record = GraphBatchRecord.newBuilder().setKind(GraphBatchRecord.Kind.VERTEX).setTypeName(type)
        .putProperties("text", text);
    if (tempId != null)
      record.setTempId(tempId);
    return record.build();
  }

  private static GrpcValue text(final int length) {
    return GrpcValue.newBuilder().setStringValue("x".repeat(length)).build();
  }

  /** Runs one callback of a stream on a thread of its own, as gRPC may do. */
  private static void run(final Runnable callback) throws InterruptedException {
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread thread = new Thread(() -> {
      try {
        callback.run();
      } catch (final Throwable e) {
        failure.set(e);
      }
    }, "graph-batch-load-callback");
    thread.start();
    thread.join(60_000);
    assertThat(thread.isAlive()).as("the callback must return").isFalse();
    assertThat(failure.get()).as("a callback reports its failures through the observer").isNull();
  }

  /** What the client of a stream sees: the last message, the end of the call and its failure. */
  private static final class Outcome<T> extends ServerCallStreamObserver<T> {
    volatile T         last;
    volatile Throwable error;
    volatile boolean   completed;

    @Override
    public void onNext(final T value) {
      last = value;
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
