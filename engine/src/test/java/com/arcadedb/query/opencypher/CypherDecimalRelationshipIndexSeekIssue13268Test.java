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
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Follow-up to issue #13268: the relationship index seek looked up the one DECIMAL key a DOUBLE converts to, where openCypher calls
 * equal every DECIMAL that rounds to the DOUBLE. The directed pattern missed those rows, and so did the undirected one once it was
 * given the same seek. Relationship type {@code T} holds an index and {@code S} is its twin with none: every statement must answer on
 * the indexed type what it answers on the one with no index.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherDecimalRelationshipIndexSeekIssue13268Test extends TestHelper {
  /** Everything {@code = 0.1} calls equal: the short spelling, longer ones, the exact binary expansion and a self-loop. */
  private static final List<String> TENTHS = List.of("exact", "seventeen", "eighteen", "expansion", "loop");

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.getSchema().createVertexType("P");
      for (final String type : List.of("T", "S", "C", "D")) {
        database.getSchema().createEdgeType(type).createProperty("amount", Type.DECIMAL);
        database.getSchema().getType(type).createProperty("code", Type.STRING);
      }
      database.getSchema().getType("T").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "amount");
      // a composite index, with the DECIMAL leading and trailing
      database.getSchema().getType("C").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "amount", "code");
      database.getSchema().getType("D").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "code", "amount");
    });
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("P").set("id", "a").save();
      final MutableVertex b = database.newVertex("P").set("id", "b").save();
      for (final String type : List.of("T", "S", "C", "D")) {
        edge(a, b, type, "exact", new BigDecimal("0.1"));
        edge(a, b, type, "seventeen", new BigDecimal("0.10000000000000001"));
        edge(a, b, type, "expansion", new BigDecimal(0.1d));
        edge(a, a, type, "loop", new BigDecimal("0.10000000000000001"));
        // rounds to the double above 0.1: never equal to 0.1
        edge(a, b, type, "next", new BigDecimal("0.10000000000000002"));
        // more digits than a double carries, and it still rounds to 0.1
        edge(a, b, type, "eighteen", new BigDecimal("0.100000000000000012"));
        // the double above 0.1 spelled in full: the last key the seek around 0.1 reads, and not equal to it
        edge(a, b, type, "above", new BigDecimal(Math.nextUp(0.1d)));
        edge(a, b, type, "other", new BigDecimal("0.2"));
        edge(a, b, type, "third", new BigDecimal("0.30000000000000001"));
      }
    });
  }

  @Test
  void anUndirectedInlineMapFindsWhatTheScanFinds() {
    assertSameAsScan("MATCH (n)-[e:T {amount: 0.1}]-(m)", Map.of(), 9);
    assertSameAsScan("MATCH (n)-[e:T {amount: $a}]-(m)", Map.of("a", 0.1d), 9);
    assertSameAsScan("MATCH (n)-[e:T {amount: 0.3}]-(m)", Map.of(), 2);
    assertSameAsScan("MATCH (n)-[e:T {amount: $a}]-(m)", Map.of("a", 0.3d), 2);
  }

  @Test
  void aDirectedInlineMapFindsWhatTheScanFinds() {
    assertSameAsScan("MATCH (n)-[e:T {amount: 0.1}]->(m)", Map.of(), 5);
    assertSameAsScan("MATCH (n)<-[e:T {amount: 0.1}]-(m)", Map.of(), 5);
    assertSameAsScan("MATCH (n)-[e:T {amount: $a}]->(m)", Map.of("a", 0.1d), 5);
  }

  @Test
  void aWhereEqualityFindsWhatTheScanFinds() {
    for (final String arrow : List.of("-", "->")) {
      final int expected = arrow.equals("-") ? 9 : 5;
      assertSameAsScan("MATCH (n)-[e:T]" + arrow + "(m) WHERE e.amount = 0.1", Map.of(), expected);
      assertSameAsScan("MATCH (n)-[e:T]" + arrow + "(m) WHERE e.amount = $a", Map.of("a", 0.1d), expected);
      // labelled endpoints take the cost-based plan
      assertSameAsScan("MATCH (n:P)-[e:T]" + arrow + "(m:P) WHERE e.amount = 0.1", Map.of(), expected);
      assertSameAsScan("MATCH (n:P)-[e:T]" + arrow + "(m:P) WHERE e.amount = $a", Map.of("a", 0.1d), expected);
    }
  }

  @Test
  void anInListFindsWhatTheScanFindsOnce() {
    assertSameAsScan("MATCH (n:P)-[e:T]-(m:P) WHERE e.amount IN [0.1, 0.3]", Map.of(), 11);
    assertSameAsScan("MATCH (n)-[e:T]->(m) WHERE e.amount IN $list", Map.of("list", List.of(0.1d, 0.3d)), 6);
    // the keys around two neighbouring doubles overlap
    assertSameAsScan("MATCH (n)-[e:T]->(m) WHERE e.amount IN $list", Map.of("list", List.of(0.1d, Math.nextUp(0.1d))), 7);
    assertSameAsScan("MATCH (n)-[e:T]-(m) WHERE e.amount = 0.1 OR e.amount = 0.3", Map.of(), 11);
  }

  @Test
  void aFloatParameterFindsWhatTheScanFinds() {
    assertSameAsScan("MATCH (n)-[e:T {amount: $a}]-(m)", Map.of("a", 0.1f), -1);
    assertSameAsScan("MATCH (n:P)-[e:T]->(m:P) WHERE e.amount = $a", Map.of("a", 0.1f), -1);
  }

  @Test
  void aCompositeKeyFindsWhatTheScanFinds() {
    for (final String arrow : List.of("-", "->")) {
      final int expected = arrow.equals("-") ? 9 : 5;
      // the leading column alone, a prefix of the key
      assertSameAsScan("MATCH (n)-[e:C {amount: 0.1}]" + arrow + "(m)", Map.of(), expected);
      // the whole key, the DECIMAL leading and then trailing
      assertSameAsScan("MATCH (n)-[e:C {amount: 0.1, code: 'x'}]" + arrow + "(m)", Map.of(), expected);
      assertSameAsScan("MATCH (n)-[e:D {amount: $a, code: 'x'}]" + arrow + "(m)", Map.of("a", 0.1d), expected);
      assertSameAsScan("MATCH (n)-[e:D]" + arrow + "(m) WHERE e.code = 'x' AND e.amount = 0.1", Map.of(), expected);
    }
  }

  @Test
  void aStatementThatMovesTheKeyWritesEachRelationshipOnce() {
    // moves every match to another decimal the same double finds, ahead of some of the keys read
    database.transaction(() -> database.command("opencypher",
        "MATCH (n)-[e:T]->(m) WHERE e.amount = 0.1 SET e.amount = $to, e.hits = coalesce(e.hits, 0) + 1",
        Map.of("to", new BigDecimal("0.10000000000000001"))));
    final List<Number> hits = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH ()-[e:T]->() WHERE e.hits IS NOT NULL RETURN e.hits AS h")) {
      while (rs.hasNext())
        hits.add(rs.next().getProperty("h"));
    }
    assertThat(hits).hasSize(5).allSatisfy(h -> assertThat(h.intValue()).isEqualTo(1));
  }

  @Test
  void aStatementDoesNotMatchTheRelationshipsItCreates() {
    // More matches than a step pulls at once, and new relationships under a key the seek around 0.1 reads: the eager barrier of
    // the statement must finish the read first
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("P").set("id", "c").save();
      for (int i = 0; i < 300; i++)
        edge(a, a, "T", "many" + i, new BigDecimal("0.1"));
    });
    database.transaction(() -> database.command("opencypher",
        "MATCH (n)-[e:T {amount: 0.1}]->(m) CREATE (n)-[:T {amount: $to, id: 'created'}]->(m)",
        Map.of("to", new BigDecimal("0.100000000000000013"))));
    try (final ResultSet rs = database.query("opencypher", "MATCH ()-[e:T]->() WHERE e.id = 'created' RETURN count(e) AS c")) {
      assertThat(rs.next().<Number>getProperty("c").intValue()).isEqualTo(300 + TENTHS.size());
    }
  }

  @Test
  void anUncommittedMoveOfTheKeyIsFoundOnce() {
    database.transaction(() -> {
      database.command("opencypher", "MATCH ()-[e:T]->() WHERE e.id = 'exact' SET e.amount = $to",
          Map.of("to", new BigDecimal("0.10000000000000001")));
      final List<String> rows = new ArrayList<>();
      run("MATCH (n)-[e:T {amount: 0.1}]->(m) RETURN e.id AS r", Map.of(), rows);
      assertThat(rows).containsExactlyInAnyOrderElementsOf(TENTHS);
    });
  }

  private static void edge(final MutableVertex from, final MutableVertex to, final String type, final String id,
      final BigDecimal amount) {
    from.newEdge(type, to, "id", id, "amount", amount, "code", "x").save();
  }

  /**
   * Runs the statement on its indexed type and on {@code S}, which has no index, and compares the rows. {@code expected} is the
   * number of rows both must answer, -1 to compare them only.
   */
  private void assertSameAsScan(final String match, final Map<String, Object> params, final int expected) {
    final String returned = " RETURN n.id + '-' + e.id + '-' + m.id AS r";
    final List<String> indexed = new ArrayList<>();
    final String indexedPlan = run(match + returned, params, indexed);
    assertThat(indexedPlan).as(match).containsAnyOf("EdgeIndexSeek", "MATCH EDGE BY INDEX");

    final List<String> scanned = new ArrayList<>();
    final String scanPlan = run(match.replaceFirst("\\[e:[TCD]", "[e:S") + returned, params, scanned);
    assertThat(scanPlan).as(match).doesNotContain("EdgeIndexSeek").doesNotContain("MATCH EDGE BY INDEX");

    assertThat(indexed).as(match + " " + params).containsExactlyInAnyOrderElementsOf(scanned);
    if (expected >= 0) {
      assertThat(scanned).as(match + " " + params).hasSize(expected);
      // a directed lookup of 0.1 names its rows
      if (expected == TENTHS.size())
        assertThat(scanned.stream().map(row -> row.split("-")[1]).toList()).containsExactlyInAnyOrderElementsOf(TENTHS);
    }
  }

  private String run(final String query, final Map<String, Object> params, final List<String> rows) {
    try (final ResultSet rs = database.query("opencypher", "PROFILE " + query, params)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(row.getProperty("r"));
      }
      return rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }
}
