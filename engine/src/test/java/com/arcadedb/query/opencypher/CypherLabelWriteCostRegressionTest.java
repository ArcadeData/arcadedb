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
import com.arcadedb.event.BeforeRecordDeleteListener;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for issue #13490 (with #13480 and #13481): what a Cypher label write costs. A label is a type, so a label
 * write moves the node to a record of the new type and re-attaches its relationships, and the two cases of the issue paid
 * for that more than the move itself needs.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class CypherLabelWriteCostRegressionTest {

  /**
   * Issue #13480: {@code MATCH (n:L:Extra) REMOVE n:Extra} over nodes that all hang off one shared node (the tenant) grew
   * quadratically with the node count. The move of each node takes its relationship out of the tenant's edge list, and the
   * removal walked that list from its newest chunk until it met the entry, which is among the oldest: every node of the
   * statement paid a walk of the tenant's whole list. The removal now goes to the chunk an earlier walk of the transaction
   * found the entry in (the cost is pinned by {@code EdgeEntryLocatorTest}); this is the statement of the issue, over a tenant
   * past the super-node threshold, checked for every relationship surviving the move.
   */
  @Nested
  class RemoveLabelUnderASharedNeighbour extends TestHelper {
    // Regression: #13480
    @Test
    void removeLabelKeepsEveryRelationshipOfTheTenant() {
      relabel("", 6_000);
    }

    /**
     * Loads {@code nodes} nodes labelled L:Extra, each with a relationship from one shared tenant and one from a node of its
     * own, removes Extra from all of them in one statement, and checks every relationship survived the move.
     */
    private void relabel(final String suffix, final int nodes) {
      final String label = "Revision13480" + suffix;
      final String extra = "Container13480" + suffix;
      final String tenant = "Tenant13480" + suffix;
      final String item = "Item13480" + suffix;

      database.transaction(() -> {
        database.command("opencypher", "CREATE (:" + tenant + " {id: 't'})").close();
        database.command("opencypher", "UNWIND range(0, $n - 1) AS i CREATE (:" + label + ":" + extra + " {id: i})",
            Map.of("n", nodes)).close();
        database.command("opencypher", "MATCH (t:" + tenant + "), (n:" + label + ") CREATE (t)-[:RESOURCE]->(n)").close();
        database.command("opencypher", "MATCH (n:" + label + ") CREATE (:" + item + " {id: n.id})-[:LINK]->(n)").close();
      });

      database.transaction(() -> database.command("opencypher", "MATCH (n:" + label + ":" + extra + ") REMOVE n:" + extra).close());

      try (final ResultSet rs = database.query("opencypher",
          "MATCH (t:" + tenant + ")-[:RESOURCE]->(n:" + label + ")<-[:LINK]-(i:" + item + ") WHERE n.id = i.id "
              + "RETURN count(n) AS c, sum(CASE WHEN n:" + extra + " THEN 1 ELSE 0 END) AS stillExtra")) {
        final Result row = rs.next();
        assertThat(row.<Long>getProperty("c")).isEqualTo((long) nodes);
        assertThat(row.<Long>getProperty("stillExtra")).isEqualTo(0L);
      }
      try (final ResultSet rs = database.query("opencypher", "MATCH (t:" + tenant + ") RETURN size([(t)-->() | 1]) AS degree")) {
        assertThat(rs.next().<Long>getProperty("degree")).isEqualTo((long) nodes);
      }
    }
  }

  /**
   * Issue #13481: {@code UNWIND $rows AS item MERGE (i:L {id: item.id}) SET i.v = item.v, i:Extra} created every new node under
   * L and then moved it to the composite type of L and Extra: a second insert, its index entries, and a delete, for a node the
   * statement had just created. A label the SET gives a node the MERGE creates is now part of the type it is created with, so the
   * node is written once, as {@code CREATE (i:L:Extra)} writes it.
   */
  @Nested
  class LabelSetOnACreatedNodeIsWrittenWithIt extends TestHelper {

    // Regression: #13481
    @Test
    void mergeThenSetLabelCreatesEachNodeOnceUnderItsFinalType() {
      final List<Map<String, Object>> rows = new ArrayList<>();
      for (int i = 0; i < 50; i++)
        rows.add(Map.of("id", "item-" + i, "v", (long) i));

      final AtomicInteger deletes = new AtomicInteger();
      final BeforeRecordDeleteListener listener = record -> {
        deletes.incrementAndGet();
        return true;
      };
      database.getEvents().registerListener(listener);
      final QueryStatisticsHolder stats = new QueryStatisticsHolder();
      try {
        database.transaction(() -> stats.read(database.command("opencypher",
            "UNWIND $rows AS item MERGE (i:L13481 {id: item.id}) SET i.v = item.v, i:Extra13481", Map.of("rows", rows))));
      } finally {
        database.getEvents().unregisterListener(listener);
      }

      assertThat(deletes.get()).as("records deleted to create the nodes").isZero();
      assertThat(stats.nodesCreated).isEqualTo(50);
      assertThat(stats.labelsAdded).isEqualTo(100);
      assertThat(stats.propertiesSet).isEqualTo(100);

      final DocumentType composite = database.getSchema().getType(Labels.getCompositeTypeName(List.of("L13481", "Extra13481")));
      // No node was ever created under the plain label first
      assertThat(database.countType("L13481", false)).isZero();
      assertThat(database.countType(composite.getName(), false)).isEqualTo(50L);
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (i:L13481:Extra13481) RETURN i ORDER BY i.v")) {
        long expected = 0;
        while (rs.hasNext()) {
          final Vertex vertex = rs.next().getProperty("i");
          assertThat(vertex.getTypeName()).isEqualTo(composite.getName());
          assertThat(vertex.getIdentity().getBucketId()).isIn(composite.getBucketIds(true).toArray());
          assertThat(vertex.<Long>get("v")).isEqualTo(expected++);
        }
        assertThat(expected).isEqualTo(50L);
      }

      // A node the MERGE matches is relabelled as before
      database.transaction(() -> stats.read(database.command("opencypher",
          "UNWIND $rows AS item MERGE (i:L13481 {id: item.id}) SET i.w = 1, i:Other13481", Map.of("rows", rows))));
      assertThat(stats.nodesCreated).isZero();
      assertThat(stats.labelsAdded).isEqualTo(50);
      try (final ResultSet rs = database.query("opencypher", "MATCH (i:L13481:Extra13481:Other13481 {w: 1}) RETURN count(i) AS c")) {
        assertThat(rs.next().<Long>getProperty("c")).isEqualTo(50L);
      }
    }

    // Regression: #13481
    @Test
    void onCreateSetLabelIsWrittenWithTheCreatedNode() {
      final AtomicInteger deletes = new AtomicInteger();
      final BeforeRecordDeleteListener listener = record -> {
        deletes.incrementAndGet();
        return true;
      };
      database.getEvents().registerListener(listener);
      final QueryStatisticsHolder stats = new QueryStatisticsHolder();
      try {
        database.transaction(() -> stats.read(database.command("opencypher",
            "MERGE (n:A13481 {id: 1}) ON CREATE SET n:B13481, n.created = true ON MATCH SET n.matched = true")));
      } finally {
        database.getEvents().unregisterListener(listener);
      }
      assertThat(deletes.get()).isZero();
      assertThat(stats.nodesCreated).isEqualTo(1);
      assertThat(stats.labelsAdded).isEqualTo(2);
      assertThat(stats.propertiesSet).isEqualTo(2);

      try (final ResultSet rs = database.query("opencypher", "MATCH (n:A13481:B13481 {id: 1}) RETURN n.created AS c, n.matched AS m")) {
        final Result row = rs.next();
        assertThat(row.<Boolean>getProperty("c")).isTrue();
        assertThat(row.<Object>getProperty("m")).isNull();
      }
    }

    // Regression: #13481
    @Test
    void aLabelTheCreatedNodeInheritsAddsNothing() {
      database.command("sql", "CREATE VERTEX TYPE Base13481");
      database.command("sql", "CREATE VERTEX TYPE Sub13481 EXTENDS Base13481");
      final QueryStatisticsHolder stats = new QueryStatisticsHolder();
      database.transaction(() -> stats.read(database.command("opencypher", "MERGE (n:Sub13481 {id: 1}) SET n:Base13481")));
      assertThat(stats.nodesCreated).isEqualTo(1);
      assertThat(stats.labelsAdded).isEqualTo(1);
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:Sub13481 {id: 1}) RETURN n")) {
        assertThat(rs.next().<Vertex>getProperty("n").getTypeName()).isEqualTo("Sub13481");
      }
    }
  }

  /** What the statement answered before the label was folded into the created node: the cases the folding must leave alone. */
  @Nested
  class FoldedLabelKeepsTheStatementsAnswer extends TestHelper {

    // Regression: #13481
    @Test
    void anotherElementOfTheCreateReadsTheLabelsTheNodeHadBeforeTheSet() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (n:A13481R), (m:Snapshot13481R {seen: labels(n)}) SET n:B13481R").close());
      try (final ResultSet rs = database.query("opencypher", "MATCH (m:Snapshot13481R) RETURN m.seen AS seen")) {
        assertThat(rs.next().<List<String>>getProperty("seen")).containsExactly("A13481R");
      }
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:A13481R:B13481R) RETURN count(n) AS c")) {
        assertThat(rs.next().<Long>getProperty("c")).isEqualTo(1L);
      }
    }

    // Regression: #13481
    @Test
    void aNullOfThePatternIsCheckedAgainstTheLabelsOfThePattern() {
      database.command("sql", "CREATE VERTEX TYPE A13481N");
      database.command("sql", "CREATE VERTEX TYPE B13481N");
      database.command("sql", "CREATE PROPERTY B13481N.p INTEGER (NOTNULL true)");
      database.transaction(() -> database.command("opencypher", "CREATE (n:A13481N {p: null}) SET n.p = 1, n:B13481N").close());
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:A13481N:B13481N) RETURN n.p AS p")) {
        assertThat(rs.next().<Integer>getProperty("p")).isEqualTo(1);
      }
    }

    // Regression: #13481
    @Test
    void aLabelWithANotNullPropertyIsWrittenAfterTheItemsBeforeIt() {
      database.command("sql", "CREATE VERTEX TYPE B13481M");
      database.command("sql", "CREATE PROPERTY B13481M.p INTEGER (NOTNULL true)");
      database.transaction(() -> database.command("opencypher", "MERGE (n:A13481M {id: 1}) SET n.p = null, n.p = 1, n:B13481M").close());
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:A13481M:B13481M) RETURN n.p AS p")) {
        assertThat(rs.next().<Integer>getProperty("p")).isEqualTo(1);
      }
    }

    // Regression: #13481
    @Test
    void aLabelThatTypesAPropertyIsWrittenAfterTheValueThatFitsIt() {
      database.command("sql", "CREATE VERTEX TYPE B13481T");
      database.command("sql", "CREATE PROPERTY B13481T.p INTEGER");
      database.transaction(() -> database.command("opencypher", "MERGE (n:A13481T {id: 1, p: 'text'}) SET n.p = 1, n:B13481T").close());
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:A13481T:B13481T) RETURN n.p AS p")) {
        assertThat(rs.next().<Integer>getProperty("p")).isEqualTo(1);
      }
    }

    // Regression: #13481
    @Test
    void aLabelWithADefaultFillsItAfterTheMapIsWritten() {
      database.command("sql", "CREATE VERTEX TYPE B13481D");
      database.command("sql", "CREATE PROPERTY B13481D.q INTEGER (default 7)");
      database.transaction(() -> database.command("opencypher", "MERGE (n:A13481D {id: 1}) ON CREATE SET n = {id: 1}, n:B13481D").close());
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:A13481D:B13481D) RETURN n.q AS q")) {
        assertThat(rs.next().<Integer>getProperty("q")).isEqualTo(7);
      }
    }

    // Regression: #13481
    @Test
    void aMergePathIsBoundWhenTheOnCreateSetReadsIt() {
      database.transaction(() -> database.command("opencypher",
          "MERGE p = (n:A13481P {id: 1}) ON CREATE SET n:B13481P, n.hadPath = (p IS NOT NULL)").close());
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:A13481P:B13481P) RETURN n.hadPath AS hadPath")) {
        assertThat(rs.next().<Boolean>getProperty("hadPath")).isTrue();
      }
    }
  }

  /** The counters of the statistics of the last statement read. */
  private static final class QueryStatisticsHolder {
    private int nodesCreated;
    private int labelsAdded;
    private int propertiesSet;

    private void read(final ResultSet rs) {
      try (rs) {
        while (rs.hasNext())
          rs.next();
        final var stats = rs.getStatistics().orElseThrow();
        nodesCreated = stats.getNodesCreated();
        labelsAdded = stats.getLabelsAdded();
        propertiesSet = stats.getPropertiesSet();
      }
    }
  }
}
