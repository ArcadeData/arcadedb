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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.event.BeforeRecordUpdateListener;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.olap.GraphAnalyticalView;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A statement that writes in its own transaction runs again after a conflict, from what was committed (#10190). The commit it met may
 * have made the Graph Analytical View its plan reads stale: the next attempt then reads the records (#15961).
 */
class CypherViewWriteRetryTest {
  private static final String DB_PATH = "./target/databases/cypher-view-write-retry";

  private Database database;

  @BeforeEach
  void setUp() {
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
    database.getSchema().createVertexType("A", 1).createProperty("id", Integer.class);
    database.getSchema().createEdgeType("R", 1);
    database.transaction(() -> {
      final MutableVertex[] nodes = new MutableVertex[4];
      for (int i = 0; i < nodes.length; i++)
        nodes[i] = database.newVertex("A").set("id", i).set("c", -1).save();
      nodes[0].newEdge("R", nodes[1]);
      nodes[1].newEdge("R", nodes[2]);
    });
  }

  @AfterEach
  void tearDown() {
    if (database != null && database.isOpen())
      database.drop();
  }

  @ParameterizedTest
  @ValueSource(strings = {
      // planned by its segments
      "MATCH (a:A) WITH a MATCH (a)-[:R]->(n) WITH a, count(n) AS c SET a.c = c",
      "MATCH (a:A)-[:R]->(n) WITH a, count(n) AS c SET a.c = c",
      // planned whole
      "MATCH (a:A)-[:R]->(n) SET a.c = COUNT { (a)-[:R]->() }, n.met = true",
      // on the steps
      LegacySteps.FIRST_CLAUSE + "MATCH (a:A) WITH a MATCH (a)-[:R]->(n) WITH a, count(n) AS c SET a.c = c" })
  void anAttemptAfterAConflictReadsWhatTheOtherTransactionCommitted(final String statement) {
    final GraphAnalyticalView view = GraphAnalyticalView.builder(database).withName("view").withVertexTypes("A").withEdgeTypes("R")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.OFF).withUseWhenStale(false).build();
    assertThat(view.awaitReady(30, TimeUnit.SECONDS)).isTrue();
    if (!statement.startsWith("CALL"))
      assertThat(explain(statement)).contains("+ GAV");

    // the first write of the first attempt meets another transaction, which gives node 0 a second relationship and commits
    final AtomicInteger conflicts = new AtomicInteger();
    final Thread statementThread = Thread.currentThread();
    final BeforeRecordUpdateListener listener = record -> {
      if (Thread.currentThread() != statementThread || !conflicts.compareAndSet(0, 1))
        return true;
      commitARelationship();
      throw new ConcurrentModificationException("conflict made by the test");
    };
    database.getEvents().registerListener(listener);
    try (final ResultSet rs = database.command("opencypher", statement)) {
      rs.forEachRemaining(row -> {
      });
    } finally {
      database.getEvents().unregisterListener(listener);
    }

    assertThat(conflicts).hasValue(1);
    assertThat(view.isStale()).as("the other transaction made the view stale").isTrue();
    assertThat(count(0)).as("relationships of node 0, as the second attempt counted them").isEqualTo(2);
    assertThat(count(1)).isEqualTo(1);
    if (statement.contains("n.met"))
      assertThat(database.query("sql", "SELECT FROM A WHERE met = true").stream()
          .map(row -> row.<Integer>getProperty("id"))).as("nodes the second attempt met").containsExactlyInAnyOrder(1, 2, 3);
  }

  private void commitARelationship() {
    final Thread other = new Thread(() -> database.transaction(() -> database.command("sql",
        "CREATE EDGE R FROM (SELECT FROM A WHERE id = 0) TO (SELECT FROM A WHERE id = 3)")), "other-transaction");
    other.start();
    try {
      other.join(30_000L);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    assertThat(other.isAlive()).as("the other transaction ended").isFalse();
  }

  private int count(final int id) {
    try (final ResultSet rs = database.query("sql", "SELECT c FROM A WHERE id = ?", id)) {
      return rs.next().<Number>getProperty("c").intValue();
    }
  }

  private String explain(final String statement) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + statement)) {
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }
}
