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
import com.arcadedb.query.sql.executor.QueryAdmissionGate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Config;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;
import org.neo4j.driver.exceptions.TransientException;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Issue #9518 over BOLT: a query the admission gate does not start is refused with a transient error, the class drivers
 * retry. The slot covers the work of one message - a RUN, or a PULL or DISCARD that reads the stream on - and is back
 * before anything is written to the client, so an open result stream holds none between messages. The rows of a write,
 * which ran to its end at RUN, are handed out without one.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class QueryAdmissionGateBoltIssue9518IT extends BaseBoltServerTest {
  private static final String WRITE_TYPE = "Admitted9518";

  private final QueryAdmissionGate gate = QueryAdmissionGate.getInstance();

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("Bolt:com.arcadedb.bolt.BoltProtocolPlugin");
  }

  @AfterEach
  @Override
  public void endTest() {
    GlobalConfiguration.QUERY_MAX_CONCURRENT.reset();
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.reset();
    GlobalConfiguration.SERVER_PLUGINS.setValue("");
    super.endTest();
  }

  @Test
  void aQueryTheGateDoesNotStartIsATransientError() {
    GlobalConfiguration.QUERY_MAX_CONCURRENT.setValue(1);
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(0L);

    try (final Driver driver = driver(); final Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
      try (final QueryAdmissionGate.Ticket ignored = gate.admit()) {
        assertThatThrownBy(() -> session.run("RETURN 1 AS one").consume()).isInstanceOf(TransientException.class);
      }

      // EVERY MESSAGE GIVES ITS SLOT BACK: WITH ONE SLOT AND NO WAITING, A LEAKED ONE WOULD REFUSE THE SECOND QUERY
      for (int i = 0; i < 2; i++)
        assertThat(session.run("RETURN 1 AS one").single().get("one").asInt()).isEqualTo(1);
    }
    assertThat(gate.getRunning()).isZero();
  }

  @Test
  void anOpenStreamHoldsNoSlotBetweenMessages() throws Exception {
    GlobalConfiguration.QUERY_MAX_CONCURRENT.setValue(1);
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(0L);

    try (final BoltWireConnection wire = connection();
        final Driver other = driver();
        final Session otherSession = other.session(SessionConfig.forDatabase(getDatabaseName()))) {
      wire.begin(getDatabaseName());
      wire.run("UNWIND range(1, 10) AS x RETURN x");
      assertSuccess(wire.readSummary());
      assertThat(gate.getRunning()).as("after RUN").isZero();
      // ANOTHER CLIENT: WITH ONE SLOT AND NO WAITING IT IS SERVED ONLY IF THE SLOT IS FREE
      assertThat(otherSession.run("RETURN 1 AS one").single().get("one").asInt()).isEqualTo(1);

      wire.pull(1, -1);
      final BoltWireConnection.Summary firstRow = wire.readSummary();
      assertSuccess(firstRow);
      assertThat(firstRow.records()).hasSize(1);
      assertThat(firstRow.metadata().get("has_more")).isEqualTo(true);
      assertThat(gate.getRunning()).as("after a partial PULL").isZero();
      assertThat(otherSession.run("RETURN 1 AS one").single().get("one").asInt()).isEqualTo(1);

      wire.discard(2, -1);
      assertSuccess(wire.readSummary());
      assertThat(gate.getRunning()).as("after a partial DISCARD").isZero();

      // A SECOND STREAM OF THE SAME TRANSACTION, THEN THE ROWS THE FIRST STILL OWES: EACH MESSAGE IS ADMITTED ON ITS OWN
      wire.run("RETURN 2 AS two");
      assertSuccess(wire.readSummary());
      wire.pull(-1, 1);
      assertThat(wire.readSummary().records()).hasSize(1);
      wire.pull(-1, 0);
      final BoltWireConnection.Summary rest = wire.readSummary();
      assertThat(rest.records()).hasSize(7);
      assertThat(rest.metadata().get("has_more")).isEqualTo(false);
      assertThat(gate.getRunning()).isZero();

      wire.sendNoFields(BoltMessage.COMMIT);
      assertSuccess(wire.readSummary());
    }
  }

  /** The slot covers the reading of the rows, not their writing to the connection. */
  @Test
  void theRowsOfALargePullAreWrittenWithoutASlot() throws Exception {
    GlobalConfiguration.QUERY_MAX_CONCURRENT.setValue(1);
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(30_000L);

    // LARGE ENOUGH THAT THE PULL IS STILL BEING WRITTEN WHILE THE TEST LOOKS AT THE GATE
    final int rows = 2_000;
    final String text = "x".repeat(16 * 1024);

    try (final BoltWireConnection wire = connection();
        final Driver other = driver();
        final Session otherSession = other.session(SessionConfig.forDatabase(getDatabaseName()))) {
      wire.run("UNWIND range(1, " + rows + ") AS x RETURN x, $text AS text", Map.of("text", text),
          Map.of("db", getDatabaseName()));
      assertSuccess(wire.readSummary());

      final long admittedBefore = gate.getAdmitted();
      wire.pull(-1, -1);
      await().atMost(Duration.ofSeconds(60)).during(Duration.ofSeconds(1))
          .until(() -> gate.getAdmitted() > admittedBefore && gate.getRunning() == 0);
      assertThat(getServer(0).getRunningQueries().getRunning()).as("the PULL is not over")
          .anyMatch(q -> "bolt".equals(q.getProtocol()));

      assertThat(otherSession.run("RETURN 1 AS one").single().get("one").asInt()).isEqualTo(1);

      // EVERY ROW ARRIVES ONCE THE CLIENT READS ON, IN ORDER
      final BoltWireConnection.Summary summary = wire.readSummary();
      assertSuccess(summary);
      assertThat(summary.metadata().get("has_more")).isEqualTo(false);
      assertThat(summary.records()).hasSize(rows);
      for (int i = 0; i < rows; i++)
        assertThat(((Number) ((List<?>) summary.records().get(i)).getFirst()).intValue()).isEqualTo(i + 1);
    }
    await().atMost(Duration.ofSeconds(30)).until(() -> gate.getRunning() == 0);
  }

  /** A PULL or a DISCARD that reads a stream on does the statement's work, so it waits for a free slot as RUN did. */
  @Test
  void aPullAndADiscardWaitForAFreeSlot() throws Exception {
    GlobalConfiguration.QUERY_MAX_CONCURRENT.setValue(1);
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(60_000L);

    try (final BoltWireConnection wire = connection()) {
      wire.run("UNWIND range(1, 10) AS x RETURN x", Map.of("db", getDatabaseName()));
      assertSuccess(wire.readSummary());

      final int queuedBefore = gate.getQueued();
      // THE TEST TAKES THE ONLY SLOT ITSELF, SO WHAT THE PULL DOES MEANWHILE DOES NOT DEPEND ON TIMING
      try (final QueryAdmissionGate.Ticket ignored = gate.admit()) {
        wire.pull(4, -1);
        await().atMost(Duration.ofSeconds(30)).until(() -> gate.getQueued() == queuedBefore + 1);
      }
      assertThat(wire.readSummary().records()).hasSize(4);

      try (final QueryAdmissionGate.Ticket ignored = gate.admit()) {
        wire.discard(-1, -1);
        await().atMost(Duration.ofSeconds(30)).until(() -> gate.getQueued() == queuedBefore + 1);
      }
      assertSuccess(wire.readSummary());
    }
    assertThat(gate.getRunning()).isZero();
  }

  /**
   * A PULL the gate does not start is refused with the transient code, as a RUN is, and its stream goes with it: the
   * connection is served again after a RESET.
   */
  @Test
  void aPullTheGateDoesNotStartIsATransientErrorThatClosesItsStream() throws Exception {
    GlobalConfiguration.QUERY_MAX_CONCURRENT.setValue(1);
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(0L);

    try (final BoltWireConnection wire = connection()) {
      wire.run("UNWIND range(1, 10) AS x RETURN x", Map.of("db", getDatabaseName()));
      assertSuccess(wire.readSummary());

      try (final QueryAdmissionGate.Ticket ignored = gate.admit()) {
        wire.pull(-1, -1);
        final BoltWireConnection.Summary refused = wire.readSummary();
        assertThat(refused.signature()).isEqualTo(BoltMessage.FAILURE);
        assertThat(refused.code()).startsWith("Neo.TransientError.");
        assertThat(refused.records()).isEmpty();
      }
      await().atMost(Duration.ofSeconds(30)).until(() -> getServer(0).getRunningQueries().getRunning().stream()
          .noneMatch(q -> "bolt".equals(q.getProtocol())));

      wire.sendNoFields(BoltMessage.RESET);
      assertSuccess(wire.readSummary());
      wire.run("RETURN 1 AS one", Map.of("db", getDatabaseName()));
      assertSuccess(wire.readSummary());
      wire.pull(-1, -1);
      assertThat(wire.readSummary().records()).hasSize(1);
    }
    assertThat(gate.getRunning()).isZero();
  }

  /**
   * A write ran to its end at RUN, and an auto-commit one has committed there: its rows are handed out without a slot, so
   * a busy server cannot answer the PULL of a statement that is already durable with "not started, retry later".
   */
  @Test
  void theRowsOfAWriteArePulledWithoutASlot() throws Exception {
    GlobalConfiguration.QUERY_MAX_CONCURRENT.setValue(1);
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(0L);

    try (final BoltWireConnection wire = connection()) {
      wire.run("CREATE (n:" + WRITE_TYPE + " {id: 1}) RETURN n.id AS id", Map.of("db", getDatabaseName()));
      assertSuccess(wire.readSummary());

      try (final QueryAdmissionGate.Ticket ignored = gate.admit()) {
        wire.pull(-1, -1);
        final BoltWireConnection.Summary rows = wire.readSummary();
        assertSuccess(rows);
        assertThat(rows.records()).hasSize(1);
      }
    }
    assertThat(getServerDatabase(0, getDatabaseName()).countType(WRITE_TYPE, false)).isEqualTo(1);
  }

  /**
   * A conditional statement is a write when any of its branches writes, but the branch it runs may be a read whose rows are
   * produced as they are pulled: its PULL is admitted like any read's.
   */
  @Test
  void aPullOfAConditionalStatementIsAdmitted() throws Exception {
    GlobalConfiguration.QUERY_MAX_CONCURRENT.setValue(1);
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(60_000L);

    try (final BoltWireConnection wire = connection()) {
      wire.run("WHEN false THEN CREATE (n:" + WRITE_TYPE + " {id: 2}) RETURN n.id AS id ELSE UNWIND range(1, 5) AS id RETURN id",
          Map.of("db", getDatabaseName()));
      assertSuccess(wire.readSummary());

      final int queuedBefore = gate.getQueued();
      try (final QueryAdmissionGate.Ticket ignored = gate.admit()) {
        wire.pull(-1, -1);
        await().atMost(Duration.ofSeconds(30)).until(() -> gate.getQueued() == queuedBefore + 1);
      }
      assertThat(wire.readSummary().records()).hasSize(5);
    }
    assertThat(gate.getRunning()).isZero();
  }

  /** A conditional statement whose chosen branch wrote ran to its end at RUN, as any write: its rows need no slot. */
  @Test
  void theRowsOfAConditionalStatementThatWroteArePulledWithoutASlot() throws Exception {
    GlobalConfiguration.QUERY_MAX_CONCURRENT.setValue(1);
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(0L);

    try (final BoltWireConnection wire = connection()) {
      wire.run("WHEN true THEN CREATE (n:" + WRITE_TYPE + " {id: 3}) RETURN n.id AS id ELSE UNWIND range(1, 5) AS id RETURN id",
          Map.of("db", getDatabaseName()));
      assertSuccess(wire.readSummary());

      try (final QueryAdmissionGate.Ticket ignored = gate.admit()) {
        wire.pull(-1, -1);
        final BoltWireConnection.Summary rows = wire.readSummary();
        assertSuccess(rows);
        assertThat(rows.records()).hasSize(1);
      }
    }
    assertThat(getServerDatabase(0, getDatabaseName()).countType(WRITE_TYPE, false)).isEqualTo(1);
  }

  /** The ways a stream ends without being read to its end leave no slot taken and no statement listed. */
  @Test
  void noSlotStaysTakenAfterAResetARollbackOrAClosedConnection() throws Exception {
    GlobalConfiguration.QUERY_MAX_CONCURRENT.setValue(1);
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(0L);

    try (final BoltWireConnection wire = connection()) {
      wire.run("UNWIND range(1, 10) AS x RETURN x", Map.of("db", getDatabaseName()));
      assertSuccess(wire.readSummary());
      wire.sendNoFields(BoltMessage.RESET);
      assertSuccess(wire.readSummary());
      assertThat(gate.getRunning()).as("after RESET").isZero();

      wire.begin(getDatabaseName());
      wire.run("UNWIND range(1, 10) AS x RETURN x");
      assertSuccess(wire.readSummary());
      wire.pull(1, -1);
      assertThat(wire.readSummary().records()).hasSize(1);
      wire.sendNoFields(BoltMessage.ROLLBACK);
      assertSuccess(wire.readSummary());
      assertThat(gate.getRunning()).as("after ROLLBACK").isZero();

      wire.run("UNWIND range(1, 10) AS x RETURN x", Map.of("db", getDatabaseName()));
      assertSuccess(wire.readSummary());
    }
    await().atMost(Duration.ofSeconds(30)).until(() -> gate.getRunning() == 0 && getServer(0).getRunningQueries().getRunning()
        .stream().noneMatch(q -> "bolt".equals(q.getProtocol())));

    // THE SLOT IS FREE FOR THE NEXT CLIENT
    try (final Driver driver = driver(); final Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
      assertThat(session.run("RETURN 1 AS one").single().get("one").asInt()).isEqualTo(1);
    }
  }

  private BoltWireConnection connection() throws Exception {
    final BoltWireConnection wire = new BoltWireConnection(getServerBoltPort(), getDatabaseName());
    // A SERVER THAT DOES NOT ANSWER FAILS THE TEST INSTEAD OF HANGING IT
    wire.setReadTimeout(60_000);
    return wire;
  }

  private Driver driver() {
    return GraphDatabase.driver(getServerBoltUrl(), AuthTokens.basic("root", DEFAULT_PASSWORD_FOR_TESTS),
        Config.builder().withoutEncryption().build());
  }

  private static void assertSuccess(final BoltWireConnection.Summary summary) {
    assertThat(summary.signature()).as("%s", summary.metadata()).isEqualTo(BoltMessage.SUCCESS);
  }
}
