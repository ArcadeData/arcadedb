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
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.opencypher.planner.CypherPlanningObserver;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Shadow mode of the openCypher paths (#15724), installed by hand: no system property needed. */
class ShadowObserverTest extends TestHelper {
  private final ShadowObserver         shadow = new ShadowObserver();
  private       CypherPlanningObserver previous;

  @BeforeEach
  void graph() {
    database.getSchema().createVertexType("A");
    database.getSchema().createVertexType("B");
    database.getSchema().createEdgeType("R");
    database.transaction(() -> {
      for (int i = 0; i < 5; i++) {
        final MutableVertex a = database.newVertex("A").set("id", i).save();
        a.newEdge("R", database.newVertex("B").set("id", i).save()).save();
      }
    });
    previous = CypherPlanningObserver.installed();
    CypherPlanningObserver.install(shadow);
  }

  @AfterEach
  void uninstall() {
    CypherPlanningObserver.install(previous);
  }

  @Test
  void countsRoutes() {
    query("OPTIONAL MATCH (n) RETURN n");
    query("MATCH (a:A)-[:R]->(b:B) RETURN a");
    assertThat(shadow.count("ROUTE:OPTIONAL_MATCH")).isEqualTo(1);
    assertThat(shadow.count("OPTIMIZER")).isEqualTo(1);
  }

  @Test
  void aRouteIsCountedOncePerStatementWhateverItsExecutions() {
    // The optimizer's plans are cached and the legacy route's are not: per execution, the census would rank the legacy routes high
    for (int i = 0; i < 3; i++) {
      query("OPTIONAL MATCH (n) RETURN n");
      query("MATCH (a:A)-[:R]->(b:B) RETURN a");
    }
    assertThat(shadow.count("ROUTE:OPTIONAL_MATCH")).isEqualTo(1);
    assertThat(shadow.count("OPTIMIZER")).isEqualTo(1);
  }

  /** A statement planned by its runs of MATCH clauses: each run is counted with its route, and the statement is compared. */
  @Test
  void countsTheRouteOfEachRunOfMatchClauses() {
    for (int i = 0; i < 2; i++) {
      query("MATCH (a:A) WITH a MATCH (a)-[:R]->(b) RETURN b.id");
      query("MATCH (a:A) WITH a.id AS id MATCH (b:B) RETURN id, b.id");
    }
    // every run is planned: the run after the first of the second statement starts from no node of the row, and is joined onto it
    assertThat(shadow.count("SEGMENT:OPTIMIZER")).isEqualTo(4);
    assertThat(shadow.count("SEGMENT_ROUTE:MATCH_WITHOUT_BOUND_NODE")).isZero();
    assertThat(shadow.count("OPTIMIZER_BY_SEGMENTS")).isEqualTo(2);
    assertThat(shadow.count("ROUTE:MATCH_AFTER_NON_MATCH")).isZero();
    // planned once each, as cached plans: compared once each
    assertThat(shadow.count("AGREE")).isEqualTo(2);
  }

  @Test
  void eachBranchOfAUnionIsCompared() {
    query("MATCH (a:A) RETURN a.id AS x UNION MATCH (b:B) RETURN b.id AS x");
    assertThat(shadow.count("AGREE")).isEqualTo(2);
    assertThat(shadow.count("NOT_OPTIMIZED")).isZero();
  }

  @Test
  void aConditionalBranchIsCompared() {
    query("WHEN true THEN MATCH (a:A) RETURN a.id AS x ELSE RETURN 1 AS x");
    assertThat(shadow.count("SHADOW_ERROR")).isZero();
    assertThat(shadow.count("AGREE")).isEqualTo(1);
  }

  @Test
  void comparesAcceptedReadOnlyStatements() {
    query("MATCH (a:A)-[:R]->(b:B) RETURN a");
    assertThat(shadow.count("AGREE")).isEqualTo(1);
  }

  @Test
  void skipsWrites() {
    database.transaction(() -> query("MATCH (a:A) SET a.x = 1"));
    assertThat(shadow.count("WRITE_SKIPPED")).isEqualTo(1);
    assertThat(shadow.count("AGREE")).isZero();
  }

  @Test
  void nondeterministicStatementIsSkipped() {
    query("MATCH (a:A) RETURN a, rand() AS r");
    assertThat(shadow.count("NONDETERMINISTIC")).isEqualTo(1);
    assertThat(shadow.count("AGREE")).isZero();
  }

  @Test
  void everyClockAndRandomFunctionIsNondeterministic() {
    for (final String call : new String[] { "sysdate()", "uuid()", "apoc.create.uuid()", "apoc.text.random(5)", "apoc.coll.shuffle([1, 2])",
        "apoc.coll.randomItem([1, 2])", "apoc.date.currentTimestamp()", "datetime.realtime()", "datetime.statement()", "date.transaction()",
        "datetime({timezone: 'UTC'})", "create.uuidBase64()", "text.random(8)", "date.currentTimestamp()", "datetime('Europe/Rome')" })
      assertThat(ShadowObserver.isNondeterministic("MATCH (a:A) RETURN a, " + call + " AS r")).as(call).isTrue();
    assertThat(ShadowObserver.isNondeterministic("MATCH (a:A) RETURN datetime({year: 2020, timezone: 'UTC'}) AS r")).isFalse();
    assertThat(ShadowObserver.isNondeterministic("MATCH (a:A) RETURN a.uuidOf AS r")).isFalse();
    assertThat(ShadowObserver.isNondeterministic("MATCH (a:A) RETURN datetime('2020-01-01T00:00:00Z') AS r")).isFalse();
  }

  @Test
  void shadowRunsDoNotRecurse() {
    query("MATCH (a:A) WHERE COUNT { MATCH (a)-->(b) WITH b WHERE b.id >= 0 RETURN b } > 0 RETURN a");
    assertThat(shadow.count("AGREE")).isEqualTo(1);
    // The caller's own execution only: the two executions of the comparison are not counted again
    assertThat(shadow.count("GATELESS:EXISTS_COUNT_COLLECT_BODY")).isEqualTo(1);
  }

  @Test
  void harnessRunsAreNotCounted() {
    BothPaths.compare((DatabaseInternal) database, "MATCH (a:A)-[:R]->(b:B) RETURN a", Map.of());
    assertThat(shadow.count("OPTIMIZER")).isZero();
    assertThat(shadow.count("NO_PLAN_NO_REASON")).isZero();
  }

  @Test
  void reportHasEverySection() throws IOException {
    query("MATCH (a:A)-[:R]->(b:B) RETURN a");
    final Path report = Files.createTempFile("shadow", ".tsv");
    try {
      shadow.writeReport(report);
      assertThat(Files.readString(report)).contains("# routes", "# verdicts", "# mismatches", "OPTIMIZER\t1", "AGREE\t1");
    } finally {
      Files.delete(report);
    }
  }

  private void query(final String query) {
    try (final ResultSet result = database.command("opencypher", query)) {
      while (result.hasNext())
        result.next();
    }
  }
}
