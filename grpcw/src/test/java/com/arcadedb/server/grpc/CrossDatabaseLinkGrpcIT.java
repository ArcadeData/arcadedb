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
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.RID;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.server.ServerDatabase;
import io.grpc.ClientInterceptor;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Over gRPC too, a linked RID goes only to a client that sent {@code x-arcade-linked-rids: true} (issue #15819).
 */
public class CrossDatabaseLinkGrpcIT extends BaseGrpcServerTest {
  private static final String TARGET = "linkgrpctarget";

  private Database source;
  private Database target;
  private RID      bike;
  private RID      linked;

  private ManagedChannel                                  channel;
  private ClientInterceptor                               headersOfTheUser;
  private ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub older;
  private ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub current;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GrpcServer:com.arcadedb.server.grpc.GrpcServerPlugin");
  }

  @BeforeEach
  void linkDatabases() {
    source = getServerDatabase(0, getDatabaseName());
    target = getServer(0).createDatabase(TARGET, ComponentFile.MODE.READ_WRITE);
    target.getSchema().createVertexType("Bike");
    target.getSchema().createEdgeType("Has");
    target.transaction(() -> {
      final MutableVertex b = target.newVertex("Bike").set("name", "bike").save();
      b.newEdge("Has", target.newVertex("Bike").set("name", "wheel").save());
      bike = b.getIdentity();
    });
    source.getSchema().createVertexType("Order");
    source.getSchema().createVertexType("Audit");
    source.getSchema().buildEdgeType().withName("Contains").withBidirectional(false).create();
    DatabaseLinks.createUnidirectional(source, TARGET);
    linked = DatabaseLinks.newRID(source, TARGET, bike);
    source.transaction(() -> source.newVertex("Order").set("note", "local").save().newEdge("Contains", linked));
    channel = ManagedChannelBuilder.forAddress("localhost", getServerGrpcPort()).usePlaintext().build();
    final Metadata headers = new Metadata();
    headers.put(Metadata.Key.of("x-arcade-user", Metadata.ASCII_STRING_MARSHALLER), "root");
    headers.put(Metadata.Key.of("x-arcade-password", Metadata.ASCII_STRING_MARSHALLER), DEFAULT_PASSWORD_FOR_TESTS);
    headers.put(Metadata.Key.of("x-arcade-database", Metadata.ASCII_STRING_MARSHALLER), getDatabaseName());
    headersOfTheUser = MetadataUtils.newAttachHeadersInterceptor(headers);
    older = ArcadeDbServiceGrpc.newBlockingStub(channel).withInterceptors(headersOfTheUser);
    final Metadata declares = new Metadata();
    declares.put(GrpcLinkedRIDs.HEADER, "true");
    current = older.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(declares));
  }

  @AfterEach
  void dropTarget() {
    if (channel != null)
      channel.shutdownNow();
    if (target != null && target.isOpen())
      ((ServerDatabase) target).getEmbedded().drop();
    getServer(0).removeDatabase(TARGET);
  }

  @Test
  void queryAnswersALinkedRidOnlyToAClientThatDeclaredIt() {
    for (final String sql : new String[] { "SELECT FROM Contains", "SELECT @in AS i FROM Contains", "SELECT expand(out('Contains')) FROM Order" }) {
      assertThatThrownBy(() -> query(older, sql, null)).as(sql).hasMessageContaining(GrpcLinkedRIDs.HEADER_NAME);
      assertThat(query(current, sql, null).toString()).as(sql).contains(linked.toString());
    }
    assertThat(query(older, "SELECT out('Contains').name AS names FROM Order", null).toString()).contains("bike");
  }

  @Test
  void theDeclarationReachesTheThreadOfATransaction() {
    final TransactionContext transaction = TransactionContext.newBuilder().setTransactionId(current.beginTransaction(
        BeginTransactionRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).build()).getTransactionId()).build();
    assertThat(query(current, "SELECT FROM Contains", transaction).toString()).contains(linked.toString());
    assertThatThrownBy(() -> query(older, "SELECT FROM Contains", transaction)).hasMessageContaining(GrpcLinkedRIDs.HEADER_NAME);
  }

  /** The records of a projection are sent as JSON: a text is not taken for a RID, a link in it is. */
  @Test
  void aTextThatLooksLikeALinkedRidIsNotOne() {
    source.transaction(() -> source.command("sql", "UPDATE Order SET note = '#1:2:3'").close());
    assertThat(query(older, "SELECT @this AS o, 1 AS marker FROM Order", null).toString()).contains("#1:2:3");
    source.transaction(() -> source.command("sql", "UPDATE Order SET links = [" + linked + "]").close());
    assertThatThrownBy(() -> query(older, "SELECT @this AS o, 1 AS marker FROM Order", null)).hasMessageContaining(GrpcLinkedRIDs.HEADER_NAME);
    assertThat(query(current, "SELECT @this AS o, 1 AS marker FROM Order", null).toString()).contains(linked.toString());
  }

  @Test
  void lookupByRidIsCheckedToo() {
    final LookupByRidRequest request = LookupByRidRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
        .setRid(linked.toString()).build();
    assertThat(current.lookupByRid(request).getRecord().getRid()).isEqualTo(linked.toString());
    assertThatThrownBy(() -> older.lookupByRid(request)).hasMessageContaining(GrpcLinkedRIDs.HEADER_NAME);
  }

  @Test
  void aBatchLoadsEdgesIntoTheLinkedDatabase() throws Exception {
    source.getSchema().createEdgeType("Holds");
    DatabaseLinks.createUnidirectional(target, getDatabaseName());
    final CompletableFuture<GraphBatchResult> loaded = new CompletableFuture<>();
    final StreamObserver<GraphBatchChunk> stream = ArcadeDbServiceGrpc.newStub(channel).withInterceptors(headersOfTheUser)
        .graphBatchLoad(new StreamObserver<>() {
          private GraphBatchResult last;

          @Override
          public void onNext(final GraphBatchResult result) {
            last = result;
          }

          @Override
          public void onError(final Throwable error) {
            loaded.completeExceptionally(error);
          }

          @Override
          public void onCompleted() {
            loaded.complete(last);
          }
        });
    stream.onNext(GraphBatchChunk.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
        .addRecords(GraphBatchRecord.newBuilder().setKind(GraphBatchRecord.Kind.VERTEX).setTypeName("Order").setTempId("o"))
        .addRecords(edge("Holds")).addRecords(edge("Contains")).build());
    stream.onCompleted();
    assertThat(loaded.get(60, TimeUnit.SECONDS).getEdgesCreated()).isEqualTo(2);
    target.transaction(() -> assertThat(bike.asVertex(true).countEdges(Vertex.DIRECTION.IN, "Holds")).isEqualTo(1));
  }

  private GraphBatchRecord edge(final String type) {
    return GraphBatchRecord.newBuilder().setKind(GraphBatchRecord.Kind.EDGE).setTypeName(type).setFromRef("o").setToRef(linked.toString()).build();
  }

  private ExecuteQueryResponse query(final ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub stub, final String sql,
      final TransactionContext transaction) {
    final ExecuteQueryRequest.Builder request = ExecuteQueryRequest.newBuilder().setDatabase(getDatabaseName())
        .setCredentials(credentials()).setQuery(sql);
    if (transaction != null)
      request.setTransaction(transaction);
    return stub.executeQuery(request.build());
  }

  private DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build();
  }
}
