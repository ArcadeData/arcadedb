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
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FailPoints;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A BEGIN message whose extra map says {@code tx_type: "IMPLICIT"} opens an unconstrained transaction: the driver sends it for one
 * auto-commit statement (the neo4j JDBC driver sends it for every statement of a connection in auto-commit mode, which is how a
 * {@code CALL { ... } IN TRANSACTIONS} reaches the server). Neo4j accepts that statement in it, and refuses it in a BEGIN without the
 * type.
 */
public class BoltBeginImplicitTypeIT extends BaseBoltServerTest {
  private static final String PROBE_TYPE = "ImplicitProbe";
  private static final String BATCHED    = "MATCH (n:" + PROBE_TYPE + ") CALL { WITH n SET n.done = true } IN TRANSACTIONS OF 2 ROWS";

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("Bolt:com.arcadedb.bolt.BoltProtocolPlugin");
  }

  @AfterEach
  @Override
  public void endTest() {
    FailPoints.disarmAll();
    GlobalConfiguration.SERVER_PLUGINS.setValue("");
    super.endTest();
  }

  @Test
  void callInTransactionsRunsInABeginOfTypeImplicit() throws Exception {
    try (final BoltWireConnection bolt = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      createProbes(bolt, 5);

      bolt.sendMap(BoltMessage.BEGIN, Map.of("db", getDatabaseName(), "tx_type", "IMPLICIT"));
      assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);
      assertThat(runAndPull(bolt, BATCHED).signature()).isEqualTo(BoltMessage.SUCCESS);
      bolt.sendNoFields(BoltMessage.COMMIT);
      assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);

      assertThat(doneProbes()).isEqualTo(5);
    }
  }

  @Test
  void callInTransactionsIsStillRefusedInAnExplicitBegin() throws Exception {
    try (final BoltWireConnection bolt = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      createProbes(bolt, 3);

      bolt.begin(getDatabaseName());
      final BoltWireConnection.Summary refused = runAndPull(bolt, BATCHED);
      assertThat(refused.signature()).isEqualTo(BoltMessage.FAILURE);

      bolt.sendNoFields(BoltMessage.RESET);
      assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);
      assertThat(doneProbes()).isZero();
    }
  }

  @Test
  void aBeginOfTypeImplicitIsNotImplicitForTheNextTransaction() throws Exception {
    try (final BoltWireConnection bolt = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      createProbes(bolt, 3);

      bolt.sendMap(BoltMessage.BEGIN, Map.of("db", getDatabaseName(), "tx_type", "IMPLICIT"));
      assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);
      assertThat(runAndPull(bolt, BATCHED).signature()).isEqualTo(BoltMessage.SUCCESS);
      bolt.sendNoFields(BoltMessage.COMMIT);
      assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);

      // the next BEGIN has no type: it is an ordinary transaction and refuses the statement again
      bolt.begin(getDatabaseName());
      assertThat(runAndPull(bolt, BATCHED).signature()).isEqualTo(BoltMessage.FAILURE);
    }
  }

  /**
   * The type promises one statement, but a client may send several: once an earlier RUN wrote into the transaction, the CALL would
   * commit that write before its first batch, where the ROLLBACK cannot undo it any more. It is refused, as in any transaction
   * holding earlier writes.
   */
  @Test
  void callInTransactionsIsRefusedOnceAnEarlierRunWroteIntoTheTransaction() throws Exception {
    try (final BoltWireConnection bolt = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      createProbes(bolt, 3);

      beginImplicit(bolt, "IMPLICIT");
      assertThat(runAndPull(bolt, "CREATE (:" + PROBE_TYPE + " {i: 100})").signature()).isEqualTo(BoltMessage.SUCCESS);
      final BoltWireConnection.Summary refused = runAndPull(bolt, BATCHED);
      assertThat(refused.signature()).isEqualTo(BoltMessage.FAILURE);
      assertThat(refused.message()).contains("implicit transaction");

      // RESET rolls the transaction back: the earlier RUN's node goes with it, and no batch ran
      bolt.sendNoFields(BoltMessage.RESET);
      assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);
      assertThat(count("i = 100")).isZero();
      assertThat(doneProbes()).isZero();
    }
  }

  /** Reads, and a CALL whose batches committed on their own, leave nothing in the transaction: the next CALL still runs. */
  @Test
  void callInTransactionsRunsAfterStatementsThatLeftNothingInTheTransaction() throws Exception {
    try (final BoltWireConnection bolt = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      createProbes(bolt, 4);

      beginImplicit(bolt, "IMPLICIT");
      assertThat(runAndPull(bolt, "MATCH (n:" + PROBE_TYPE + ") RETURN count(n)").signature()).isEqualTo(BoltMessage.SUCCESS);
      assertThat(runAndPull(bolt, BATCHED).signature()).isEqualTo(BoltMessage.SUCCESS);
      assertThat(runAndPull(bolt, "MATCH (n:" + PROBE_TYPE + ") CALL { WITH n SET n.again = true } IN TRANSACTIONS OF 2 ROWS")
          .signature()).isEqualTo(BoltMessage.SUCCESS);
      bolt.sendNoFields(BoltMessage.COMMIT);
      assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);

      assertThat(doneProbes()).isEqualTo(4);
      assertThat(count("again = true")).isEqualTo(4);
    }
  }

  /** Only the type IMPLICIT, a string, opens the auto-commit transaction: anything else is the client's own, as with no type. */
  @Test
  void anyOtherTransactionTypeIsAnOrdinaryTransaction() throws Exception {
    // The refusal comes when a row reaches the CALL (issue #13872): the statement needs nodes to match
    try (final BoltWireConnection bolt = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      createProbes(bolt, 3);
    }
    for (final Object type : new Object[] { "EXPLICIT", "", 1L, true })
      try (final BoltWireConnection bolt = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
        beginImplicit(bolt, type);
        final BoltWireConnection.Summary refused = runAndPull(bolt, BATCHED);
        assertThat(refused.signature()).as("tx_type %s", type).isEqualTo(BoltMessage.FAILURE);
        assertThat(refused.message()).as("tx_type %s", type).contains("implicit transaction");
      }
    assertThat(doneProbes()).isZero();
  }

  /**
   * A first write refused by a concurrent transaction is run again by the server in a fresh transaction (issue #12662), but not a
   * CALL IN TRANSACTIONS: the batches committed before the refusal would be applied twice. The conflict goes to the client, and
   * what the earlier batches committed is there once.
   */
  @Test
  void aRefusedCallInTransactionsIsNotRunAgain() throws Exception {
    try (final BoltWireConnection bolt = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      createProbes(bolt, 5);

      beginImplicit(bolt, "IMPLICIT");
      // Refuses the third record the statement creates, the way a concurrent commit does: the first batch, of two, has committed
      final AtomicInteger created = new AtomicInteger();
      FailPoints.arm(FailPoints.BUCKET_CREATE_RECORD, point -> {
        if (created.incrementAndGet() == 3)
          throw new ConcurrentModificationException("injected refusal");
      });
      final BoltWireConnection.Summary refused = runAndPull(bolt,
          "MATCH (n:" + PROBE_TYPE + ") CALL { WITH n CREATE (:" + PROBE_TYPE + " {copy: true}) } IN TRANSACTIONS OF 2 ROWS");
      FailPoints.disarmAll();
      assertThat(refused.signature()).isEqualTo(BoltMessage.FAILURE);
      assertThat(refused.code()).isEqualTo(BoltErrorCodes.TRANSIENT_CONFLICT_ERROR);
      assertThat(created.get()).as("one attempt, stopped at the refused record").isEqualTo(3);

      bolt.sendNoFields(BoltMessage.RESET);
      assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);
      assertThat(count("copy = true")).as("the batch committed before the refusal, once").isEqualTo(2);
    }
  }

  /** A plain first write refused by a concurrent transaction is still run again, in a transaction of the same type. */
  @Test
  void aRefusedFirstWriteIsRunAgainInABeginOfTypeImplicit() throws Exception {
    try (final BoltWireConnection bolt = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      beginImplicit(bolt, "IMPLICIT");
      final AtomicInteger created = new AtomicInteger();
      FailPoints.arm(FailPoints.BUCKET_CREATE_RECORD, point -> {
        if (created.incrementAndGet() == 1)
          throw new ConcurrentModificationException("injected refusal");
      });
      assertThat(runAndPull(bolt, "UNWIND range(1, 3) AS i CREATE (:" + PROBE_TYPE + " {i: i})").signature())
          .isEqualTo(BoltMessage.SUCCESS);
      FailPoints.disarmAll();
      assertThat(created.get()).as("the refused record, then the three of the second attempt").isEqualTo(4);
      bolt.sendNoFields(BoltMessage.COMMIT);
      assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);

      assertThat(count("i IS NOT NULL")).isEqualTo(3);
    }
  }

  /** BEGIN with the given {@code tx_type}, asserting it is accepted. */
  private void beginImplicit(final BoltWireConnection bolt, final Object type) throws IOException {
    final Map<String, Object> extra = new HashMap<>();
    extra.put("db", getDatabaseName());
    extra.put("tx_type", type);
    bolt.sendMap(BoltMessage.BEGIN, extra);
    assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);
  }

  private void createProbes(final BoltWireConnection bolt, final int count) throws IOException {
    assertThat(runAndPull(bolt, "UNWIND range(1, " + count + ") AS i CREATE (:" + PROBE_TYPE + " {i: i})").signature())
        .isEqualTo(BoltMessage.SUCCESS);
  }

  private int doneProbes() {
    return count("done = true");
  }

  private int count(final String condition) {
    final Database database = getServerDatabase(0, getDatabaseName());
    // The type exists only once a statement created a node of it
    if (!database.getSchema().existsType(PROBE_TYPE))
      return 0;
    try (final ResultSet resultSet = database.query("sql", "SELECT count(*) AS c FROM " + PROBE_TYPE + " WHERE " + condition)) {
      return ((Number) resultSet.next().getProperty("c")).intValue();
    }
  }

  private static BoltWireConnection.Summary runAndPull(final BoltWireConnection bolt, final String query) throws IOException {
    bolt.run(query);
    final BoltWireConnection.Summary run = bolt.readSummary();
    if (run.signature() != BoltMessage.SUCCESS)
      return run;
    bolt.pull(-1, -1);
    return bolt.readSummary();
  }
}
