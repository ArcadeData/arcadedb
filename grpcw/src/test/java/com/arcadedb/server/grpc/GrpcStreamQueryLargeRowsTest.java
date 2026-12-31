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
import io.grpc.ClientInterceptors;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A streamed batch of {@code batch_size} rows is one message, and a message holds at most {@code arcadedb.grpc.maxMessageSize}. A
 * result of large rows failed the whole stream with RESOURCE_EXHAUSTED as soon as the rows of one batch together passed the limit,
 * although every row fits a message: the batch is now cut where the next row does not fit.
 */
class GrpcStreamQueryLargeRowsTest extends BaseGrpcServerTest {
  private ManagedChannel                                  channel;
  private ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub stub;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GrpcServer:com.arcadedb.server.grpc.GrpcServerPlugin");
    GlobalConfiguration.GRPC_MAX_MESSAGE_SIZE.setValue(1);
  }

  @BeforeEach
  void setUp() {
    channel = ManagedChannelBuilder.forAddress("localhost", getServerGrpcPort()).usePlaintext().maxInboundMessageSize(16 << 20).build();
    stub = ArcadeDbServiceGrpc.newBlockingStub(
        ClientInterceptors.intercept(channel, new GrpcTestAuthInterceptor("root", DEFAULT_PASSWORD_FOR_TESTS, getDatabaseName())));
    final Database db = getServerDatabase(0, getDatabaseName());
    db.getSchema().createDocumentType("LargeRows");
    db.transaction(() -> {
      for (int i = 0; i < 5; i++)
        db.newDocument("LargeRows").set("i", i).set("s", "x".repeat(400_000)).save();
      db.newDocument("LargeRows").set("i", 99).set("s", "y".repeat(3_000_000)).save();
      // 48 lists around a decimal: the deepest value a batch of StreamQuery can hold, one level too deep counted from anywhere deeper
      db.newDocument("LargeRows").set("i", 50).set("s", "x".repeat(400_000)).set("p", lists(new BigDecimal("1.5"), 48)).save();
      db.newDocument("LargeRows").set("i", 51).set("p", lists(1, 49)).save();
    });
  }

  @AfterEach
  void tearDown() throws InterruptedException {
    channel.shutdown();
    channel.awaitTermination(5, TimeUnit.SECONDS);
  }

  private static Object lists(final Object leaf, final int depth) {
    Object value = leaf;
    for (int i = 0; i < depth; i++)
      value = List.of(value);
    return value;
  }

  private int[] stream(final String query, final int batchSize) {
    final Iterator<QueryResult> it = stub.streamQuery(
        StreamQueryRequest.newBuilder().setDatabase(getDatabaseName()).setQuery(query).setBatchSize(batchSize).build());
    int rows = 0, messages = 0;
    long lastRunningTotal = 0;
    boolean lastSeen = false;
    while (it.hasNext()) {
      final QueryResult batch = it.next();
      rows += batch.getRecordsCount();
      messages++;
      lastRunningTotal = batch.getRunningTotalEmitted();
      lastSeen = batch.getIsLastBatch();
      assertThat(batch.getTotalRecordsInBatch()).isEqualTo(batch.getRecordsCount());
    }
    assertThat(lastSeen).as("the last message is marked last").isTrue();
    assertThat(lastRunningTotal).as("running total of the last message").isEqualTo(rows);
    return new int[] { rows, messages };
  }

  @Test
  void aBatchOfLargeRowsIsCutWhereTheNextRowDoesNotFit() {
    final int[] result = stream("select from LargeRows where i < 5 order by i", 100);
    assertThat(result[0]).isEqualTo(5);
    assertThat(result[1]).as("5 rows of 400 KB do not fit one 1 MB message").isGreaterThan(1);
  }

  @Test
  void theRowThatOpensACutBatchIsHeldToTheDepthOfEveryOtherRow() {
    // alone, the row is one a batch holds
    assertThat(stream("select from LargeRows where i = 50", 100)).containsExactly(1, 1);
    // behind two rows that leave it no room, it opens the next batch: the same row, the same answer
    final int[] result = stream("select from LargeRows where i in [0, 1, 50] order by i", 100);
    assertThat(result).containsExactly(3, 2);
  }

  @Test
  void aRowNestedTooDeeplyFailsWithoutABatchSentAheadOfIt() {
    final Iterator<QueryResult> it = stub.streamQuery(StreamQueryRequest.newBuilder().setDatabase(getDatabaseName())
        .setQuery("select from LargeRows where i in [0, 51] order by i").setBatchSize(100).build());
    int messages = 0;
    StatusRuntimeException refusal = null;
    try {
      while (it.hasNext()) {
        it.next();
        messages++;
      }
    } catch (final StatusRuntimeException e) {
      refusal = e;
    }
    assertThat(refusal).isNotNull();
    assertThat(refusal.getStatus().getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
    assertThat(refusal.getStatus().getDescription()).contains("nested too deeply");
    assertThat(messages).as("no room would have helped the row, so no batch is cut for it").isZero();
  }

  @Test
  void smallRowsStillTravelInBatchesOfBatchSize() {
    final int[] result = stream("select i from LargeRows where i < 5 order by i", 2);
    assertThat(result).containsExactly(5, 3);
  }

  @Test
  void aRowThatDoesNotFitAMessageOnItsOwnStillFails() {
    assertThatThrownBy(() -> stream("select from LargeRows where i = 99", 100)).isInstanceOf(StatusRuntimeException.class)
        .extracting(e -> ((StatusRuntimeException) e).getStatus().getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
  }
}
