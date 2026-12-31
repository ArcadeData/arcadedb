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
package com.arcadedb.bolt;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.bolt.message.BoltMessage;
import com.arcadedb.database.Database;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A stream that waits for its next PULL keeps its rows while there is room in the heap budget the queries share
 * ({@link GlobalConfiguration#QUERY_MAX_HEAP_RAM}), and gives them up to a query that runs when there is none.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public class BoltSuspendedStreamIT extends BaseBoltServerTest {
  private static final long   MB        = 1024 * 1024;
  // More than a step hands on at once: the sort still holds rows after its first ones are read
  private static final int    ROWS      = 400;
  private static final String TYPE      = "WaitingNode";
  private static final String QUERY     = "MATCH (n:" + TYPE + ") RETURN n.id AS id, n.payload AS payload ORDER BY payload";
  // A write holds the rows it answers, and commits at RUN outside a transaction
  private static final String WRITE     = "MATCH (n:" + TYPE + ") SET n.touched = true RETURN n.id AS id, n.payload AS payload";

  private long baseline;
  private long sortBytes;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("Bolt:com.arcadedb.bolt.BoltProtocolPlugin");
  }

  @BeforeEach
  void createRowsAndLimitTheBudget() {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.getSchema().createVertexType(TYPE);
    database.transaction(() -> {
      for (int i = 0; i < ROWS; i++)
        database.newVertex(TYPE).set("id", i).set("payload", String.format("%03d", i) + "x".repeat(10_000)).save();
    });
    baseline = QueryHeapBudget.getReservedBytes();
    // Room for three sorts, and not for a fourth
    try (final ResultSet result = database.query("opencypher", QUERY)) {
      result.next();
      sortBytes = QueryHeapBudget.getReservedBytes() - baseline;
    }
    assertThat(sortBytes).isGreaterThan(3 * MB);
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue((baseline + sortBytes * 7 / 2) / MB);
  }

  @AfterEach
  @Override
  public void endTest() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
    GlobalConfiguration.SERVER_PLUGINS.setValue("");
    super.endTest();
  }

  @Test
  void waitingStreamsGiveTheirRowsUpToTheQueriesThatRun() throws Exception {
    try (final BoltWireConnection connection = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      connection.begin(getDatabaseName());
      int open = 0;
      while (open < 50) {
        connection.run(QUERY);
        if (connection.readSummary().signature() != BoltMessage.SUCCESS)
          break;
        ++open;
      }
      assertThat(open).isBetween(2, 5);

      assertThat(sortElsewhere()).isEqualTo(ROWS);

      connection.sendNoFields(BoltMessage.RESET);
      assertThat(connection.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);
      assertReleased();
      assertServesTheWholeAnswer(connection);
    }
  }

  @Test
  void theNextPullOfAClosedStreamSaysSo() throws Exception {
    for (final byte request : new byte[] { BoltMessage.PULL, BoltMessage.DISCARD })
      try (final BoltWireConnection connection = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
        connection.begin(getDatabaseName());
        for (int i = 0; i < 3; i++) {
          connection.run(QUERY);
          assertThat(connection.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);
          connection.sendMap(BoltMessage.PULL, Map.of("n", 1L, "qid", (long) i));
          assertThat(connection.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);
        }
        assertThat(sortElsewhere()).isEqualTo(ROWS);

        // Only the one that waited for the longest had to go
        connection.sendMap(BoltMessage.PULL, Map.of("n", -1L, "qid", 2L));
        assertThat(connection.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);

        connection.sendMap(request, Map.of("n", -1L, "qid", 0L));
        final BoltWireConnection.Summary refused = connection.readSummary();
        assertThat(refused.signature()).isEqualTo(BoltMessage.FAILURE);
        assertThat(refused.metadata().get("code")).isEqualTo(BoltErrorCodes.TRANSIENT_CONFLICT_ERROR);
        assertThat((String) refused.metadata().get("message")).contains("stream was closed", GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());

        connection.sendNoFields(BoltMessage.RESET);
        assertThat(connection.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);
        assertReleased();
        assertServesTheWholeAnswer(connection);
      }
  }

  /** The write is committed: its driver must not take the answer for one to run again. */
  @Test
  void aCommittedWriteWhoseRowsAreGoneIsNotAnsweredAsOneToRunAgain() throws Exception {
    try (final BoltWireConnection connection = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      connection.run(WRITE, Map.of("db", getDatabaseName()));
      assertThat(connection.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);
      final long held = QueryHeapBudget.getReservedBytes() - baseline;
      assertThat(held).isGreaterThan(2 * MB);

      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue((baseline + sortBytes + held / 2) / MB);
      assertThat(sortElsewhere()).isEqualTo(ROWS);

      connection.sendMap(BoltMessage.PULL, Map.of("n", -1L));
      final BoltWireConnection.Summary refused = connection.readSummary();
      assertThat(refused.signature()).isEqualTo(BoltMessage.FAILURE);
      assertThat(refused.metadata().get("code")).isEqualTo(BoltErrorCodes.TRANSACTION_TERMINATED_ERROR);
      assertThat((String) refused.metadata().get("message")).contains("is committed");
    }
  }

  /** The batches are committed on their own, in a transaction of the driver's auto-commit type too. */
  @Test
  void batchesCommittedInAnImplicitTransactionAreNotAnsweredAsOnesToRunAgain() throws Exception {
    try (final BoltWireConnection connection = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      connection.sendMap(BoltMessage.BEGIN, Map.of("db", getDatabaseName(), "tx_type", "IMPLICIT"));
      assertThat(connection.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);
      connection.run("MATCH (n:" + TYPE + ") CALL { WITH n SET n.touched = true } IN TRANSACTIONS OF 100 ROWS "
          + "RETURN n.id AS id, n.payload AS payload");
      assertThat(connection.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);
      final long held = QueryHeapBudget.getReservedBytes() - baseline;
      assertThat(held).isGreaterThan(2 * MB);

      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue((baseline + sortBytes + held / 2) / MB);
      assertThat(sortElsewhere()).isEqualTo(ROWS);

      connection.sendMap(BoltMessage.PULL, Map.of("n", -1L));
      final BoltWireConnection.Summary refused = connection.readSummary();
      assertThat(refused.signature()).isEqualTo(BoltMessage.FAILURE);
      assertThat(refused.metadata().get("code")).isEqualTo(BoltErrorCodes.TRANSACTION_TERMINATED_ERROR);
      assertThat((String) refused.metadata().get("message")).contains("is committed");
    }
  }

  @Test
  void aStatementAskedToStopEndsWhileItsStreamWaits() throws Exception {
    try (final BoltWireConnection connection = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      connection.run(QUERY, Map.of("db", getDatabaseName()));
      assertThat(connection.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);
      connection.sendMap(BoltMessage.PULL, Map.of("n", 1L));
      assertThat(connection.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);
      assertThat(QueryHeapBudget.getReservedBytes()).isGreaterThan(baseline);

      final RunningQuery statement = getServer(0).getRunningQueries().getRunning().stream().filter(q -> QUERY.equals(q.getText())).findFirst()
          .orElseThrow();
      assertThat(statement.terminate("test")).isTrue();
      assertThat(statement.awaitEnd(20_000)).isTrue();
      assertThat(statement.getOutcome()).isEqualTo(RunningQuery.Outcome.TERMINATED);
      assertReleased();

      connection.sendMap(BoltMessage.PULL, Map.of("n", 1L));
      final BoltWireConnection.Summary refused = connection.readSummary();
      assertThat(refused.signature()).isEqualTo(BoltMessage.FAILURE);
      assertThat(refused.metadata().get("code")).isEqualTo(BoltErrorCodes.TRANSACTION_TERMINATED_ERROR);
    }
  }

  private void assertServesTheWholeAnswer(final BoltWireConnection connection) throws Exception {
    connection.run(QUERY, Map.of("db", getDatabaseName()));
    assertThat(connection.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);
    for (int i = 0; i < ROWS; i++) {
      connection.sendMap(BoltMessage.PULL, Map.of("n", 1L));
      final BoltWireConnection.Summary summary = connection.readSummary();
      assertThat(summary.signature()).as("row " + i).isEqualTo(BoltMessage.SUCCESS);
      assertThat(summary.metadata().get("has_more")).isEqualTo(i < ROWS - 1);
    }
    assertReleased();
  }

  private int sortElsewhere() {
    int rows = 0;
    try (final ResultSet result = getServerDatabase(0, getDatabaseName()).query("opencypher", QUERY)) {
      while (result.hasNext()) {
        result.next();
        ++rows;
      }
    }
    return rows;
  }

  private void assertReleased() {
    await().atMost(Duration.ofSeconds(20)).until(() -> QueryHeapBudget.getReservedBytes() == baseline);
  }
}
