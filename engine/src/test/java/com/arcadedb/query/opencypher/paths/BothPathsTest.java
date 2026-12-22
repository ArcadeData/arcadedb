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
package com.arcadedb.query.opencypher.paths;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.opencypher.planner.CypherExecutionPlanner;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** The both-paths harness (#15724): it must agree where the paths agree, and be able to fail. */
class BothPathsTest extends TestHelper {

  @BeforeEach
  void graph() {
    database.getSchema().createVertexType("A");
    database.getSchema().createVertexType("B");
    database.getSchema().createEdgeType("R");
    database.transaction(() -> {
      for (int i = 0; i < 20; i++) {
        final MutableVertex a = database.newVertex("A").set("id", i).save();
        a.newEdge("R", database.newVertex("B").set("id", i).save()).save();
      }
    });
  }

  @Test
  void agreesOnASimpleExpand() {
    BothPaths.assertBothPathsAgree(database, "MATCH (a:A)-[:R]->(b:B) RETURN a, b", Map.of());
  }

  @Test
  void recordsCompareByIdentity() {
    assertThat(BothPaths.compare((DatabaseInternal) database, "MATCH (a:A)-[r:R]->(b:B) RETURN a, r, b", Map.of()).verdict())
        .isEqualTo(Verdict.AGREE);
  }

  @Test
  void embeddedDocumentsCompareByContent() {
    database.getSchema().createDocumentType("E");
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("A").set("id", 100);
      a.newEmbeddedDocument("E", "e").set("x", 1);
      a.save();
    });
    assertThat(BothPaths.compare((DatabaseInternal) database, "MATCH (a:A) WHERE a.id = 100 RETURN a.e AS e", Map.of()).verdict())
        .isEqualTo(Verdict.AGREE);
  }

  @Test
  void reportsNotOptimized() {
    assertThat(BothPaths.compare((DatabaseInternal) database, "OPTIONAL MATCH (n) RETURN n", Map.of()).verdict())
        .isEqualTo(Verdict.NOT_OPTIMIZED);
  }

  @Test
  void aPathOverItsBudgetIsReportedApart() {
    // A budget of 0 against 20^4 rows each path walks one by one: the path that runs first stops on the deadline long before the end
    assertThat(BothPaths.compare((DatabaseInternal) database, "MATCH (a:A), (b:A), (c:A), (d:A) RETURN a, b, c, d", Map.of(), 0)
        .verdict()).isIn(Verdict.OPTIMIZER_TIMEOUT, Verdict.LEGACY_TIMEOUT);
  }

  @Test
  void aLimitOrSkipComparesCountsOnlyWithOrWithoutOrderBy() {
    // Rows tied on the ORDER BY keys may be cut differently by each path
    assertThat(BothPaths.comparesCountsOnly(new Cypher25AntlrParser().parse("MATCH (a:A) RETURN a ORDER BY a.k LIMIT 3"))).isTrue();
    assertThat(BothPaths.comparesCountsOnly(new Cypher25AntlrParser().parse("MATCH (a:A) RETURN a SKIP 3"))).isTrue();
    assertThat(BothPaths.comparesCountsOnly(new Cypher25AntlrParser().parse("MATCH (a:A) RETURN a ORDER BY a.k"))).isFalse();
  }

  @Test
  void aQueryBothPathsRefuseAgrees() {
    final Outcome outcome = BothPaths.compare((DatabaseInternal) database, "MATCH (a:A)-[:R]->(b:B) WHERE a.id IN 5 RETURN a", Map.of());
    assertThat(outcome.verdict()).as(outcome.detail()).isEqualTo(Verdict.BOTH_FAILED);
  }

  @Test
  void aUnionIsComparedOnBothPaths() {
    final Outcome outcome = BothPaths.compare((DatabaseInternal) database, "MATCH (a:A) RETURN a.id AS x UNION MATCH (b:B) RETURN b.id AS x",
        Map.of());
    assertThat(outcome.verdict()).as(outcome.detail()).isEqualTo(Verdict.AGREE);
  }

  @Test
  void aLimitOfAWithComparesCountsOnly() {
    assertThat(BothPaths.comparesCountsOnly(new Cypher25AntlrParser().parse("MATCH (a:A) WITH a LIMIT 3 RETURN a.id"))).isTrue();
    assertThat(BothPaths.comparesCountsOnly(new Cypher25AntlrParser().parse("MATCH (a:A) WITH a SKIP 1 RETURN a.id"))).isTrue();
  }

  @Test
  void listsCompareInOrderOnlyUnderAnOrderBy() {
    assertThat(BothPaths.listsAreOrdered(new Cypher25AntlrParser().parse("MATCH (a:A) RETURN collect(a.id) AS c"))).isFalse();
    assertThat(BothPaths.listsAreOrdered(new Cypher25AntlrParser().parse("MATCH (a:A) WITH a ORDER BY a.id RETURN collect(a.id) AS c")))
        .isTrue();
  }

  @Test
  void aBudgetedRunIsATopLevelReadOnlyStatement() {
    // A budget is passed as the outer context of the plan: it must not make the plan run as a nested one (#12565)
    assertThat(BothPaths.budget((DatabaseInternal) database, new Cypher25AntlrParser().parse("MATCH (a:A) RETURN a"), 1000)
        .isCurrentRecordsOnly()).isTrue();
  }

  @Test
  void twoFailuresAgreeOnlyWithTheSameCause() {
    final RuntimeException typeError = new CommandExecutionException("x", new IllegalArgumentException("a type error"));
    final RuntimeException npe = new CommandExecutionException("x", new NullPointerException());
    assertThat(BothPaths.sameRefusal(typeError, npe)).isFalse();
    assertThat(BothPaths.sameRefusal(typeError, new CommandExecutionException("y", new IllegalArgumentException("a type error")))).isTrue();
  }

  @Test
  void catchesADifference() {
    final String query = "MATCH (a:A)-[:R]->(b:B) RETURN a.id AS id";
    final String other = "MATCH (a:A)-[:R]->(b:B) WHERE a.id < 5 RETURN a.id AS id";
    final DatabaseInternal db = (DatabaseInternal) database;
    final CypherExecutionPlanner otherPlanner = new CypherExecutionPlanner(db, new Cypher25AntlrParser().parse(other), Map.of(),
        OpenCypherQueryEngine.getExpressionEvaluator(), other);
    assertThat(BothPaths.compare(db, new Cypher25AntlrParser().parse(query), Map.of(), query, otherPlanner).verdict())
        .isEqualTo(Verdict.MISMATCH);
  }
}
