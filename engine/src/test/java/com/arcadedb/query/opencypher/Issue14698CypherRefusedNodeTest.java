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
package com.arcadedb.query.opencypher;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.event.BeforeRecordCreateListener;
import com.arcadedb.exception.RecordVetoedException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14698: an openCypher {@code CREATE} or {@code MERGE} of a node that a BEFORE CREATE trigger refused answered the node as
 * if it existed, with no identity, and counted it, and a path through such a node failed with a raw
 * {@code IllegalArgumentException}. The row of a refused node is not answered, as SQL answers no row for a refused record, and
 * nothing is counted for it. A path that needs the node fails with {@link RecordVetoedException}, as a refused relationship does.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue14698CypherRefusedNodeTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE V");
    database.command("sql", "CREATE EDGE TYPE E");
    database.command("sql", "CREATE TRIGGER pos BEFORE CREATE ON TYPE V EXECUTE SQL 'SELECT ($record.x >= 0) AS ok'");
  }

  @Test
  void createOfARefusedNodeAnswersNoRowAndCountsNothing() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", "CREATE (a:V {x: -1}) RETURN a.x AS x, id(a) AS id")) {
        assertThat(rs.hasNext()).isFalse();
        assertThat(rs.getStatistics().get().getNodesCreated()).isZero();
        assertThat(rs.getStatistics().get().getPropertiesSet()).isZero();
        assertThat(rs.getStatistics().get().getLabelsAdded()).isZero();
      }
    });
    assertThat(database.countType("V", false)).isZero();
  }

  @Test
  void setAfterARefusedNodeDoesNotSeeIt() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", "CREATE (a:V {x: -1}) SET a.y = 1 RETURN a")) {
        assertThat(rs.hasNext()).isFalse();
        assertThat(rs.getStatistics().get().getPropertiesSet()).isZero();
      }
    });
    assertThat(database.countType("V", false)).isZero();
  }

  @Test
  void onlyTheRowsOfTheRefusedNodesAreDropped() {
    final List<Integer> answered = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", "UNWIND [1, -1, 2] AS i CREATE (a:V {x: i}) RETURN a.x AS x")) {
        while (rs.hasNext())
          answered.add(rs.next().<Number>getProperty("x").intValue());
        assertThat(rs.getStatistics().get().getNodesCreated()).isEqualTo(2);
      }
    });
    assertThat(answered).containsExactly(1, 2);
    assertThat(database.countType("V", false)).isEqualTo(2);
  }

  /** The row-at-a-time mode (a batch size of 0) drops the rows of the refused nodes as the batched mode does. */
  @Test
  void theRowAtATimeModeDropsTheRowsOfTheRefusedNodesToo() {
    final Object previousBatchSize = GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.getValue();
    GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.setValue(0);
    try {
      final List<Integer> answered = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", "UNWIND [1, -1, -2, 2] AS i CREATE (a:V {x: i}) RETURN a.x AS x")) {
          while (rs.hasNext())
            answered.add(rs.next().<Number>getProperty("x").intValue());
          assertThat(rs.getStatistics().get().getNodesCreated()).isEqualTo(2);
        }
      });
      assertThat(answered).containsExactly(1, 2);
    } finally {
      GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.setValue(previousBatchSize);
    }
    assertThat(database.countType("V", false)).isEqualTo(2);
  }

  /**
   * Of several comma-separated patterns, the ones before the refused node are created and the ones after it are not: one of
   * them may name the variable the refused node was to be bound to.
   */
  @Test
  void thePatternsAfterARefusedNodeAreNotCreatedForItsRow() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          "CREATE (a:V {x: 1}), (b:V {x: -1}), (c:V {x: 2}), (b)-[:E]->(c) RETURN a, b, c")) {
        assertThat(rs.hasNext()).isFalse();
        assertThat(rs.getStatistics().get().getNodesCreated()).isEqualTo(1);
        assertThat(rs.getStatistics().get().getRelationshipsCreated()).isZero();
      }
    });
    assertThat(database.countType("V", false)).isEqualTo(1);
    assertThat(database.countType("E", false)).isZero();
  }

  @Test
  void createOfAPathThroughARefusedNodeFailsAsARefusal() {
    for (final String statement : new String[] {
        "CREATE (a:V {x: -1})-[:E]->(b:V {x: 1}) RETURN a, b",
        "CREATE (a:V {x: 1})-[:E]->(b:V {x: -1}) RETURN a, b" })
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", statement).close()))
          .as(statement)
          .satisfies(Issue14698CypherRefusedNodeTest::isTheRefusalOfANode);

    assertThat(database.countType("V", false)).isZero();
    assertThat(database.countType("E", false)).isZero();
  }

  @Test
  void mergeOfARefusedNodeAnswersNoRowAndCountsNothing() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          "MERGE (a:V {x: -1}) ON CREATE SET a.y = 1 RETURN a.x AS x, id(a) AS id")) {
        assertThat(rs.hasNext()).isFalse();
        assertThat(rs.getStatistics().get().getNodesCreated()).isZero();
        assertThat(rs.getStatistics().get().getPropertiesSet()).isZero();
      }
    });
    assertThat(database.countType("V", false)).isZero();
  }

  @Test
  void mergeOfAPathThroughARefusedNodeFailsAsARefusal() {
    assertThatThrownBy(() -> database.transaction(
        () -> database.command("opencypher", "MERGE (a:V {x: 1})-[:E]->(b:V {x: -1}) RETURN a, b").close()))
        .satisfies(Issue14698CypherRefusedNodeTest::isTheRefusalOfANode);

    assertThat(database.countType("V", false)).isZero();
    assertThat(database.countType("E", false)).isZero();
  }

  /** The statement fails with the refusal of a record of type V, itself or as the cause the Cypher engine reports. */
  private static void isTheRefusalOfANode(final Throwable thrown) {
    Throwable refusal = thrown;
    while (refusal != null && !(refusal instanceof RecordVetoedException))
      refusal = refusal.getCause();
    assertThat(refusal).as("the refusal in the causes of %s", thrown).isNotNull();
    assertThat(refusal).hasMessageContaining("'V'").hasMessageContaining("a listener vetoed it");
  }

  /** A type with a default value saves the node before the SET is applied: a refused node is not saved a second time. */
  @Test
  void aSetFoldedIntoARefusedNodeAsksTheListenerOnce() {
    database.getSchema().createVertexType("W").createProperty("d", Type.INTEGER).setDefaultValue(0);
    final AtomicInteger asked = new AtomicInteger();
    final BeforeRecordCreateListener refuse = record -> {
      asked.incrementAndGet();
      return false;
    };
    database.getSchema().getType("W").getEvents().registerListener(refuse);
    try {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", "CREATE (a:W {x: 1}) SET a.y = 1 RETURN a")) {
          assertThat(rs.hasNext()).isFalse();
        }
      });
      assertThat(asked.get()).isEqualTo(1);

      asked.set(0);
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", "MERGE (a:W {x: 1}) ON CREATE SET a.y = 1 RETURN a")) {
          assertThat(rs.hasNext()).isFalse();
        }
      });
      assertThat(asked.get()).isEqualTo(1);
    } finally {
      database.getSchema().getType("W").getEvents().unregisterListener(refuse);
    }
    assertThat(database.countType("W", false)).isZero();
  }

  /**
   * A row that is dropped is still work of the statement: the command deadline is checked for every row the clause attempts, and
   * not only for the rows it answers, which are the ones the statement-level check sees. The first refusal outlasts the deadline
   * here, so the statement stops at it instead of asking the listener for every other row and answering no row as a success.
   * <p>
   * Tagged slow: each of the nine statements waits 400 ms in its first refusal, so the method takes several seconds.
   */
  @Test
  @Tag("slow")
  void theCommandDeadlineIsCheckedForTheRowsThatAreDropped() {
    final int rows = 200;
    final Object previousBatchSize = GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.getValue();
    final AtomicInteger asked = new AtomicInteger();
    final BeforeRecordCreateListener slowRefusal = record -> {
      if (asked.incrementAndGet() == 1)
        try {
          Thread.sleep(400);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      return false;
    };
    database.getSchema().createVertexType("S").getEvents().registerListener(slowRefusal);
    try {
      for (final int batchSize : new int[] { 0, 20_000, 50 })
        for (final String clause : new String[] { "CREATE (n:S {x: i})", "MERGE (n:S {x: i})", "MERGE (n:S {x: i}) ON CREATE SET n.y = 1" }) {
          final String statement = "UNWIND range(1, " + rows + ") AS i " + clause;
          GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.setValue(batchSize);
          asked.set(0);
          database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 100L);
          try {
            assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", statement).close()))
                .as("%s with a batch of %d", statement, batchSize)
                .satisfies(thrown -> {
                  Throwable timeout = thrown;
                  while (timeout != null && !(timeout instanceof TimeoutException))
                    timeout = timeout.getCause();
                  assertThat(timeout).as("the timeout in the causes of %s", thrown).isNotNull();
                });
          } finally {
            database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 0L);
          }
          // Not "fewer than every row": the row that outlasted the deadline is the last one attempted
          assertThat(asked.get()).as("rows attempted by %s with a batch of %d", statement, batchSize).isLessThanOrEqualTo(1);
        }
    } finally {
      GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.setValue(previousBatchSize);
      database.getSchema().getType("S").getEvents().unregisterListener(slowRefusal);
    }
    assertThat(database.countType("S", false)).isZero();
  }
}
