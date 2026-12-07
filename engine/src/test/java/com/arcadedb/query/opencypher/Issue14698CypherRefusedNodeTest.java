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

import com.arcadedb.TestHelper;
import com.arcadedb.event.BeforeRecordCreateListener;
import com.arcadedb.exception.RecordVetoedException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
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
}
