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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Identifiable;
import com.arcadedb.event.AfterRecordDeleteListener;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.function.CypherFunctionRegistry;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import com.arcadedb.query.opencypher.planner.CypherExecutionPlanner;
import com.arcadedb.query.opencypher.planner.CypherPlanningObserver;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.AbstractList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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

  /** With the index, a range that an input row bounds keeps its MATCH on the steps. */
  private void indexTheIds() {
    database.getSchema().getType("A").createProperty("id", Type.INTEGER);
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "A", "id");
  }

  @AfterEach
  void uninstall() {
    CypherPlanningObserver.install(previous);
  }

  @Test
  void countsRoutes() {
    indexTheIds();
    query("UNWIND [1] AS x MATCH (n:A) WHERE n.id > x RETURN n");
    query("MATCH (a:A)-[:R]->(b:B) RETURN a");
    assertThat(shadow.count("ROUTE:MATCH_AFTER_NON_MATCH")).isEqualTo(1);
    assertThat(shadow.count("OPTIMIZER")).isEqualTo(1);
  }

  @Test
  void aRouteIsCountedOncePerStatementWhateverItsExecutions() {
    // The optimizer's plans are cached and the legacy route's are not: per execution, the census would rank the legacy routes high
    for (int i = 0; i < 3; i++) {
      query("WITH rand() AS x MATCH (a:A) WHERE a.id > rand() RETURN a");
      query("MATCH (a:A)-[:R]->(b:B) RETURN a");
    }
    assertThat(shadow.count("ROUTE:MATCH_AFTER_NON_MATCH")).isEqualTo(1);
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
  void comparesWrites() {
    query("MATCH (a:A) SET a.x = 1 RETURN a");
    query("UNWIND [1, 2] AS k MATCH (a:A {id: k}) CREATE (a)-[:R]->(b:B {id: k + 100}) RETURN b");
    query("UNWIND [1, 2] AS k MATCH (a:A {id: k}) MERGE (b:B {id: k}) MERGE (a)-[:R]->(b)");
    query("MATCH (a:A {id: 3}) WITH a DETACH DELETE a");
    assertThat(shadow.count("WRITE:AGREE")).isEqualTo(1);
    assertThat(shadow.count("WRITE_BY_SEGMENTS:AGREE")).isEqualTo(3);
    assertThat(shadow.count("AGREE")).isZero();
    // each statement ran once for the test, whatever the comparison ran before it
    assertThat(values("MATCH (a:A) RETURN count(a.x) AS v")).containsExactly(4L);
    assertThat(values("MATCH (b:B) RETURN count(b) AS v")).containsExactly(7L);
    assertThat(values("MATCH (:A)-[r:R]->() RETURN count(r) AS v")).containsExactly(6L);
  }

  @Test
  void comparesAWriteInsideAnOpenTransactionThatChangedNothing() {
    database.transaction(() -> {
      query("MATCH (a:A) SET a.x = 1");
      assertThat(database.isTransactionActive()).isTrue();
      assertThat(database.getNestedTransactions()).isEqualTo(1);
    });
    assertThat(shadow.count("WRITE:AGREE")).isEqualTo(1);
    assertThat(values("MATCH (a:A) RETURN DISTINCT a.x AS v")).containsExactly(1L);
  }

  @Test
  void aStatementBothPathsRefuseIsCounted() {
    assertThatThrownBy(() -> query("MATCH (a:A) SET a.x = 1 / (a.id - 2)")).hasMessageContaining("/ by zero");
    assertThat(shadow.count("WRITE:BOTH_FAILED")).isEqualTo(1);
  }

  @Test
  void aMandatoryPropertySetByALaterClauseIsCompared() {
    database.getSchema().createVertexType("M").createProperty("p", Type.INTEGER).setMandatory(true);
    query("MATCH (a:A) CREATE (m:M {id: a.id}) SET m.p = 1");
    assertThat(shadow.count("WRITE:AGREE")).isEqualTo(1);
  }

  /** The optimizer path is given another statement: what it writes, or answers, differs from the steps. */
  @Test
  void aDifferenceIsFound() {
    assertThat(compare("MATCH (a:A) SET a.x = 1", "MATCH (a:A) SET a.x = 2").verdict()).isEqualTo(Verdict.MISMATCH);
    assertThat(compare("MATCH (a:A) SET a.x = 1", "MATCH (a:A) WHERE a.id > 0 SET a.x = 1").verdict()).isEqualTo(Verdict.MISMATCH);
    assertThat(compare("MATCH (a:A) CREATE (:B {id: 9})", "MATCH (a:A) CREATE (:B {id: a.id})").verdict()).isEqualTo(Verdict.MISMATCH);
    assertThat(compare("MATCH (a:A) DETACH DELETE a", "MATCH (a:A) RETURN 1 AS one").verdict()).isEqualTo(Verdict.MISMATCH);
    assertThat(compare("MATCH (a:A) SET a.x = 1 RETURN a.id AS v", "MATCH (a:A) SET a.x = 1 RETURN 1 AS v").verdict())
        .isEqualTo(Verdict.MISMATCH);
    assertThat(compare("MATCH (a:A) SET a.x = 1", "MATCH (a:A) SET a.x = 1").verdict()).isEqualTo(Verdict.AGREE);
  }

  /** Nodes of the same content are told apart by their record ID, where both paths found them. */
  @Test
  void aWriteToAnotherNodeOfTheSameContentIsFound() {
    database.transaction(() -> database.command("sql", "UPDATE A SET id = 1"));
    final String first = database.query("sql", "SELECT FROM A").next().getIdentity().get().toString();
    assertThat(compare("MATCH (a:A) WHERE elementId(a) = '" + first + "' SET a.x = 1 RETURN a",
        "MATCH (a:A) WHERE elementId(a) = '" + first + "' SET a.x = 1 RETURN a").verdict()).isEqualTo(Verdict.AGREE);
    final Outcome other = compare("MATCH (a:A) WHERE elementId(a) = '" + first + "' SET a.x = 1",
        "MATCH (a:A) WHERE elementId(a) > '" + first + "' WITH min(elementId(a)) AS e MATCH (a:A) WHERE elementId(a) = e SET a.x = 1");
    assertThat(other.verdict()).as(other.detail()).isEqualTo(Verdict.MISMATCH);

    // Nodes with no relationship that would tell them apart
    database.getSchema().createVertexType("Alone");
    database.transaction(() -> {
      for (int i = 0; i < 3; i++)
        database.newVertex("Alone").set("id", 1).save();
    });
    final String alone = database.query("sql", "SELECT FROM Alone").next().getIdentity().get().toString();
    assertThat(compare("MATCH (a:Alone) WHERE elementId(a) = '" + alone + "' SET a.x = 1",
        "MATCH (a:Alone) WHERE elementId(a) = '" + alone + "' SET a.x = 1").verdict()).isEqualTo(Verdict.AGREE);
    assertThat(compare("MATCH (a:Alone) WHERE elementId(a) = '" + alone + "' SET a.x = 1",
        "MATCH (a:Alone) WHERE elementId(a) > '" + alone + "' WITH min(elementId(a)) AS e MATCH (a:Alone) WHERE elementId(a) = e "
            + "SET a.x = 1").verdict()).isEqualTo(Verdict.MISMATCH);
  }

  @Test
  void aStatementThatCreatesATypeIsSkippedAndCreatesNone() {
    for (final String write : new String[] { "CREATE (:C {id: a.id})", "CREATE (:A:B {id: a.id})", "CREATE (a)-[:S]->(a)",
        "MERGE (:C {id: a.id})", "MERGE (a)-[:S]->(a)", "SET a:C", "CREATE (c:A) SET c:B" })
      assertThatThrownBy(() -> compare("MATCH (a:A) " + write, "MATCH (a:A) " + write)).as(write)
          .isInstanceOfSatisfying(NotComparableException.class, e -> assertThat(e.reason()).isEqualTo(WriteSkip.CREATES_A_TYPE));
    assertThat(database.getSchema().getTypes()).extracting(DocumentType::getName).containsExactlyInAnyOrder("A", "B", "R");

    query("MATCH (a:A) CREATE (:C {id: a.id})");
    assertThat(shadow.count("WRITE_SKIPPED:CREATES_A_TYPE")).isEqualTo(1);
    assertThat(values("MATCH (c:C) RETURN count(c) AS v")).containsExactly(5L);
    // the types are there now
    query("MATCH (a:A) CREATE (:C {id: a.id + 5})");
    assertThat(shadow.count("WRITE:AGREE")).isEqualTo(1);
  }

  @Test
  void whatARollbackWouldNotTakeBackIsSkipped() {
    database.transaction(() -> {
      query("CREATE (:A {id: 50})");
      query("MATCH (a:A) SET a.x = 1");
    });
    assertThat(shadow.count("WRITE_SKIPPED:OPEN_TRANSACTION_WITH_CHANGES")).isEqualTo(1);

    query("MATCH (a:A) CALL { WITH a SET a.y = 1 } IN TRANSACTIONS OF 2 ROWS");
    query("MATCH (a:A) SET a.x = rand()");
    assertThat(shadow.count("WRITE_SKIPPED:NONDETERMINISTIC")).isEqualTo(1);

    final Vertex vertex = database.iterateType("A", false).next().asVertex();
    try (final ResultSet result = database.command("opencypher", "UNWIND $vs AS v MATCH (a:A) SET a.z = v.id", Map.of("vs", List.of(vertex)))) {
      result.stream().count();
    }
    assertThat(shadow.count("WRITE_BY_SEGMENTS_SKIPPED:RECORD_IN_A_PARAMETER")).isEqualTo(1);

    final AtomicInteger heard = new AtomicInteger();
    final AfterRecordDeleteListener listener = record -> heard.incrementAndGet();
    database.getEvents().registerListener(listener);
    query("MATCH (a:A {id: 50}) DELETE a");
    database.getEvents().unregisterListener(listener);
    assertThat(heard).hasValue(1);
    database.getSchema().getType("B").getEvents().registerListener(listener);
    query("MATCH (b:B {id: 1}) DETACH DELETE b");
    assertThat(heard).hasValue(2);
    assertThat(shadow.count("WRITE_SKIPPED:LISTENER_OR_TRIGGER")).isEqualTo(2);
    assertThat(shadow.count("WRITE:AGREE")).isZero();
  }

  @Test
  void aTriggerAndACallOfAProcedureAreSkipped() {
    final DatabaseInternal internal = (DatabaseInternal) database;
    assertThat(ShadowObserver.skipOf(internal, parse("MATCH (a:A) CALL { WITH a SET a.x = 1 }"), Map.of(),
        "MATCH (a:A) CALL { WITH a SET a.x = 1 }")).isNull();
    final String call = "MATCH (a:A) CALL merge.node(['A'], {id: 1}) YIELD node SET a.x = 1";
    assertThat(ShadowObserver.skipOf(internal, parse(call), Map.of(), call)).isEqualTo(WriteSkip.PROCEDURE_CALL);
    final String batches = "MATCH (a:A) CALL { WITH a SET a.x = 1 } IN TRANSACTIONS";
    assertThat(ShadowObserver.skipOf(internal, parse(batches), Map.of(), batches)).isEqualTo(WriteSkip.IN_TRANSACTIONS);
    database.command("sql", "CREATE TRIGGER t AFTER CREATE ON TYPE A EXECUTE SQL 'UPDATE B SET n = 1'");
    query("MATCH (b:B {id: 1}) CREATE (:A {id: 60})");
    assertThat(shadow.count("WRITE_SKIPPED:LISTENER_OR_TRIGGER")).isEqualTo(1);
  }

  @Test
  void aFunctionOfTheTestIsNotCalledByTheShadow() {
    final AtomicInteger calls = new AtomicInteger();
    CypherFunctionRegistry.registerOrReplace(new StatelessFunction() {
      @Override
      public String getName() {
        return "shadowtest.probe";
      }

      @Override
      public int getMinArgs() {
        return 1;
      }

      @Override
      public int getMaxArgs() {
        return 1;
      }

      @Override
      public String getDescription() {
        return "counts its calls";
      }

      @Override
      public Object execute(final Object[] args, final CommandContext context) {
        calls.incrementAndGet();
        return args[0];
      }
    });
    try {
      query("MATCH (a:A) RETURN shadowTest.probe(a.id) AS v");
      query("MATCH (a:A) SET a.x = shadowTest.probe(a.id)");
    } finally {
      CypherFunctionRegistry.unregister("shadowtest.probe");
    }
    assertThat(calls).hasValue(10);
    assertThat(shadow.count("FUNCTION_OF_THE_TEST")).isEqualTo(1);
    assertThat(shadow.count("WRITE_SKIPPED:FUNCTION_OF_THE_TEST")).isEqualTo(1);
  }

  @Test
  void aGraphTooLargeIsSkipped() {
    query("MATCH (a:A {id: 1}) UNWIND range(1, " + ShadowObserver.MAX_RECORDS + ") AS i CREATE (:B {id: 100 + i})");
    assertThat(shadow.count("WRITE_BY_SEGMENTS_SKIPPED:GRAPH_TOO_LARGE")).isEqualTo(1);
    query("MATCH (a:A) SET a.x = 1");
    assertThat(shadow.count("WRITE_SKIPPED:GRAPH_TOO_LARGE")).isEqualTo(1);
    assertThat(values("MATCH (a:A) RETURN DISTINCT a.x AS v")).containsExactly(1L);
  }

  /** One path stayed within the cap and the other did not: the graphs differ, whatever their size. */
  @Test
  void aGraphTooLargeOnOnePathOnlyIsADifference() {
    final String few = "MATCH (a:A) SET a.x = 1";
    final String many = "MATCH (a:A {id: 1}) UNWIND range(1, " + (ShadowObserver.MAX_RECORDS + 100) + ") AS i CREATE (:B {id: 100 + i})";
    final Outcome optimizer = compare(few, many);
    assertThat(optimizer.verdict()).isEqualTo(Verdict.MISMATCH);
    assertThat(optimizer.detail()).contains("only the optimizer").contains("more than " + ShadowObserver.MAX_RECORDS);
    final Outcome steps = compare(many, few);
    assertThat(steps.verdict()).isEqualTo(Verdict.MISMATCH);
    assertThat(steps.detail()).contains("only the steps");
    assertThatThrownBy(() -> compare(many, many)).isInstanceOfSatisfying(NotComparableException.class,
        e -> assertThat(e.reason()).isEqualTo(WriteSkip.GRAPH_TOO_LARGE));
  }

  /** The steps needed no type: one the optimizer path asks for is a difference, and is not left in the database of the test. */
  @Test
  void aTypeOnlyTheOptimizerPathCreatesIsADifferenceAndIsNotCreated() {
    for (final String write : new String[] { "CREATE (z:Zed) DELETE z", "CREATE (:Zed)", "CREATE (:A:B)", "CREATE (a)-[:S]->(a)",
        "MERGE (:Zed {id: a.id})", "MERGE (a)-[:S]->(a)", "SET a:Zed" }) {
      final Outcome outcome = compare("MATCH (a:A) SET a.x = 1", "MATCH (a:A) SET a.x = 1 " + write);
      assertThat(outcome.verdict()).as(write + ": " + outcome.detail()).isEqualTo(Verdict.MISMATCH);
      assertThat(outcome.detail()).as(write).contains("only the optimizer").contains("changes the schema");
      assertThat(database.getSchema().getTypes()).as(write).extracting(DocumentType::getName).containsExactlyInAnyOrder("A", "B", "R");
    }
  }

  /** The graph is read once more at the end. What changed, and what the paths compared as, stay in the message. */
  @Test
  void aGraphThatIsNotTheOneFoundAtTheStartIsSkippedWithWhatChanged() {
    final DatabaseInternal internal = (DatabaseInternal) database;
    final String write = "MATCH (a:A) SET a.x = 1";
    // what stays behind between the runs of the two paths, though neither path wrote it
    assertThatThrownBy(() -> BothPaths.compareWritesRolledBack(internal, parse(write), Map.of(), 10_000, ShadowObserver.MAX_RECORDS,
        target -> {
          internal.transaction(() -> internal.newVertex("A").set("id", 77).save());
          return new CypherExecutionPlanner(target, parse(write), Map.of(), OpenCypherQueryEngine.getExpressionEvaluator(), write);
        }, write)).isInstanceOfSatisfying(NotComparableException.class, e -> {
          assertThat(e.reason()).isEqualTo(WriteSkip.GRAPH_CHANGED_MEANWHILE);
          assertThat(e.getMessage()).contains("77").contains("the paths compared as MISMATCH");
        });
    // more of it than the comparison can afford is no graph of a path that is too large
    assertThatThrownBy(() -> BothPaths.compareWritesRolledBack(internal, parse(write), Map.of(), 10_000, 11, target -> {
      internal.transaction(() -> {
        for (int i = 0; i < 10; i++)
          internal.newVertex("A").set("id", 100 + i).save();
      });
      return new CypherExecutionPlanner(target, parse(write), Map.of(), OpenCypherQueryEngine.getExpressionEvaluator(), write);
    }, write)).isInstanceOfSatisfying(NotComparableException.class,
        e -> assertThat(e.reason()).isEqualTo(WriteSkip.GRAPH_CHANGED_MEANWHILE));
  }

  /** An explicit lock belongs to the transaction of the test, though it changed nothing yet. */
  @Test
  void anOpenTransactionThatHoldsAnExplicitLockIsSkipped() {
    database.transaction(() -> {
      database.acquireLock().type("A").lock();
      query("MATCH (a:A) SET a.x = 1");
    });
    assertThat(shadow.count("WRITE_SKIPPED:OPEN_TRANSACTION_WITH_CHANGES")).isEqualTo(1);
    assertThat(shadow.count("WRITE:AGREE")).isZero();
  }

  @Test
  void aTestThatMeasuresItsThreadIsSkipped() {
    plainCountOverTwoHopsAllocatesNothingPerPath();
    assertThat(shadow.count("TEST_MEASURES_THE_THREAD")).isEqualTo(1);
    assertThat(shadow.count("WRITE_SKIPPED:TEST_MEASURES_THE_THREAD")).isEqualTo(1);
    assertThat(shadow.count("AGREE")).isZero();
  }

  /** Named as the test the shadow knows by its name. */
  private void plainCountOverTwoHopsAllocatesNothingPerPath() {
    query("MATCH (a:A) RETURN a.id AS v");
    query("MATCH (a:A) SET a.x = 1");
  }

  @Test
  void aRowThatHoldsOneOfEqualCreatedRecordsIsSkipped() {
    query("MATCH (a:A) CREATE (b:B) RETURN b");
    assertThat(shadow.count("WRITE_SKIPPED:ROW_HOLDS_ONE_OF_EQUAL_RECORDS")).isEqualTo(1);
    // the same nodes, in no row
    query("MATCH (a:A) CREATE (b:B)");
    assertThat(shadow.count("WRITE:AGREE")).isEqualTo(1);
  }

  /** A node lists a relationship whose record is gone: the graph is still read, and compared. */
  @Test
  void aGraphWithARelationshipThatIsGoneIsCompared() {
    database.transaction(() -> {
      final Identifiable gone = database.query("sql", "SELECT FROM R").next().getIdentity().get();
      database.getSchema().getBucketById(gone.getIdentity().getBucketId()).deleteRecord(gone.getIdentity());
    });
    query("MATCH (a:A) SET a.x = 1");
    assertThat(shadow.count("WRITE:AGREE")).isEqualTo(1);
    database.command("sql", "CHECK DATABASE FIX").close();
  }

  /** Both paths name the record they created, and the virtual node they were given, alike. */
  @Test
  void aRefusalThatNamesACreatedRecordIsTheSame() {
    database.getSchema().createVertexType("M").createProperty("p", Type.INTEGER).setMandatory(true);
    assertThatThrownBy(() -> query("MATCH (a:A) SET a.x = 1 CREATE (:M)")).isNotNull();
    assertThatThrownBy(() -> query("MATCH (a:A {id: 1}) SET a.v = create.vNode(['V'], {p: 4})")).isNotNull();
    assertThat(shadow.count("WRITE:BOTH_FAILED") + shadow.count("WRITE:AGREE")).isEqualTo(2);
  }

  /** What tests count: the reads they listen to, and the elements read of a list of their own. */
  @Test
  void aReadThatATestCountsIsNotRepeated() {
    final AtomicInteger heard = new AtomicInteger();
    final AfterRecordReadListener listener = record -> {
      heard.incrementAndGet();
      return record;
    };
    database.getSchema().getType("A").getEvents().registerListener(listener);
    query("MATCH (a:A) RETURN a.id AS v");
    assertThat(shadow.count("READ_LISTENER")).isEqualTo(1);
    assertThat(heard).hasValue(5);
    database.getSchema().getType("A").getEvents().unregisterListener(listener);

    final AtomicInteger reads = new AtomicInteger();
    final List<Object> counting = new AbstractList<>() {
      @Override
      public Object get(final int index) {
        reads.incrementAndGet();
        return index;
      }

      @Override
      public int size() {
        return 2;
      }
    };
    try (final ResultSet result = database.query("opencypher", "UNWIND $ids AS k MATCH (a:A {id: k}) RETURN a", Map.of("ids", counting))) {
      assertThat(result.stream().count()).isEqualTo(2);
    }
    assertThat(shadow.count("OBJECT_OF_THE_TEST_IN_A_PARAMETER")).isEqualTo(1);
    assertThat(reads.get()).isLessThanOrEqualTo(4);
  }

  /** A statement a user runs is counted once, and the report shows neither its text nor its rows. */
  @Test
  void aStatementOfAUserIsCountedOnceAndNotShown() throws IOException {
    asUser(database, user(-1), () -> {
      query("MATCH (a:A) CREATE (b:B) RETURN b");
      assertThatThrownBy(() -> query("MATCH (a:A) SET a.x = 10 / a.id")).isNotNull();
    });
    assertThat(shadow.count("WRITE_SKIPPED:ROW_HOLDS_ONE_OF_EQUAL_RECORDS")).isEqualTo(1);
    assertThat(shadow.count("WRITE:BOTH_FAILED")).isEqualTo(1);
    final Path report = Files.createTempFile("shadow", ".tsv");
    try {
      shadow.writeReport(report);
      final String text = Files.readString(report);
      assertThat(text.substring(text.indexOf("# verdicts"), text.indexOf("# mismatches")).lines().skip(1))
          .containsExactlyInAnyOrder("WRITE_SKIPPED:ROW_HOLDS_ONE_OF_EQUAL_RECORDS\t1", "WRITE:BOTH_FAILED\t1");
      assertThat(text.substring(text.indexOf("# mismatches")).lines()).hasSize(1);
    } finally {
      Files.delete(report);
    }
  }

  /** The graphs are compared whole, whoever runs the statement. */
  @Test
  void theGraphsAreComparedWholeWhoeverRunsTheStatement() {
    // Without a security manager the engine asks for no permission
    final DatabaseInternal secured = (DatabaseInternal) new DatabaseFactory(
        "./target/databases/ShadowObserverTest-" + UUID.randomUUID()).setSecurity(db -> {
    }).create();
    try {
      final int unread = secured.getSchema().createVertexType("B", 1).getBuckets(false).getFirst().getFileId();
      secured.getSchema().createVertexType("A", 1);
      secured.transaction(() -> {
        for (int i = 0; i < 3; i++) {
          secured.newVertex("A").set("id", i).save();
          secured.newVertex("B").set("id", i).save();
        }
      });
      final String write = "MATCH (a:A) SET a.x = 1";
      asUser(secured, user(unread), () -> {
        assertThat(compare(secured, write, write).verdict()).isEqualTo(Verdict.AGREE);
        assertThat(compare(secured, write, write + " CREATE (:B {id: 9})").verdict()).isEqualTo(Verdict.MISMATCH);
      });
    } finally {
      secured.drop();
    }
  }

  private static void asUser(final Database database, final SecurityDatabaseUser user, final Runnable work) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContext(database.getDatabasePath());
    context.setCurrentUser(user);
    try {
      work.run();
      assertThat(context.getCurrentUser()).isSameAs(user);
    } finally {
      context.setCurrentUser(null);
    }
  }

  /** A user who may do everything but read the file given. */
  private static SecurityDatabaseUser user(final int unread) {
    return new SecurityDatabaseUser() {
      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return true;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return fileId != unread || access != ACCESS.READ_RECORD;
      }

      @Override
      public String getName() {
        return "someone";
      }

      @Override
      public long getResultSetLimit() {
        return -1;
      }

      @Override
      public long getReadTimeout() {
        return -1;
      }
    };
  }

  /** The records, record IDs and counters of a database whose statements were compared are those of one whose were not. */
  @Test
  void aTestIsLeftAsItWas() {
    final String[] statements = { "MATCH (a:A) CREATE (:W {id: a.id, text: 'x'})", //
        "UNWIND [1, 2, 3] AS k MATCH (a:A {id: k}) MERGE (w:W {id: k + 10}) MERGE (a)-[:R]->(w)", //
        "UNWIND range(1, 40) AS k MATCH (a:A {id: 1}) CREATE (a)-[:R]->(:W {id: k, text: reduce(s = '', i IN range(1, 300) | s + 'yyyyyyyyyy')})", //
        "MATCH (w:W) WHERE w.id % 2 = 0 DETACH DELETE w", //
        "MATCH (w:W) SET w.text = w.text + w.text", //
        "MATCH (a:A) CREATE (:W {id: a.id + 100})", //
        "MATCH (w:W {id: 1}) SET w:B", //
        "MATCH (w:W) RETURN w.id AS id" };
    final Map<String, Object> with = afterRunning(statements);
    // the type SET w:B needs is made by the first run of it
    assertThat(shadow.count("WRITE:AGREE") + shadow.count("WRITE_BY_SEGMENTS:AGREE")).isEqualTo(6);
    assertThat(shadow.count("WRITE_SKIPPED:CREATES_A_TYPE")).isEqualTo(1);
    CypherPlanningObserver.install(null);
    final Map<String, Object> without = afterRunning(statements);
    for (final String key : without.keySet())
      assertThat(with.get(key)).as(key).isEqualTo(without.get(key));
  }

  /** The graph with its record IDs, the counters and the schema of a new database after the statements. */
  private Map<String, Object> afterRunning(final String... statements) {
    final DatabaseInternal own = (DatabaseInternal) new DatabaseFactory("./target/databases/ShadowObserverTest-" + UUID.randomUUID()).create();
    try {
      own.getSchema().createVertexType("A");
      own.getSchema().createVertexType("B");
      own.getSchema().createEdgeType("R");
      own.getSchema().createVertexType("W", 3).createProperty("id", Type.INTEGER);
      own.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "W", "id");
      own.transaction(() -> {
        for (int i = 0; i < 5; i++)
          own.newVertex("A").set("id", i).save();
      });
      final Map<String, Object> state = new LinkedHashMap<>();
      for (final String statement : statements)
        try (final ResultSet result = own.command("opencypher", statement)) {
          result.stream().count();
          state.put("counters after " + statement, own.getStats());
          state.put("graph after " + statement, GraphSnapshot.of(own));
        }
      state.put("counts", own.getSchema().getTypes().stream().collect(Collectors.toMap(DocumentType::getName,
          type -> own.countType(type.getName(), false))));
      return state;
    } finally {
      own.drop();
    }
  }

  private Outcome compare(final String steps, final String optimizer) {
    return compare((DatabaseInternal) database, steps, optimizer);
  }

  private static Outcome compare(final DatabaseInternal internal, final String steps, final String optimizer) {
    return BothPaths.compareWritesRolledBack(internal, parse(steps), Map.of(), 10_000, ShadowObserver.MAX_RECORDS,
        target -> new CypherExecutionPlanner(target, parse(optimizer), Map.of(), OpenCypherQueryEngine.getExpressionEvaluator(), optimizer),
        steps);
  }

  private static CypherStatement parse(final String query) {
    return new Cypher25AntlrParser().parse(query);
  }

  private List<Object> values(final String query) {
    try (final ResultSet result = database.query("opencypher", query)) {
      return result.stream().map(row -> row.<Object>getProperty("v")).map(v -> v instanceof Integer i ? (Object) i.longValue() : v).toList();
    }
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
    // The caller's own execution only, whose body is planned by its runs of MATCH clauses: the two executions of the comparison are not
    // counted again
    assertThat(shadow.count("SEGMENT:OPTIMIZER")).isEqualTo(1);
    assertThat(shadow.count("GATELESS:EXISTS_COUNT_COLLECT_BODY")).isZero();
  }

  /** A statement whose own MATCH stays on the steps while its body is planned is compared for the body (#15593). */
  @Test
  void aStatementWithOnlyItsBodyPlannedIsCompared() {
    indexTheIds();
    query("UNWIND [1] AS x MATCH (a:A) WHERE a.id > x RETURN a.id, COLLECT { MATCH (a)-[:R]->(b) RETURN b.id } AS l");
    assertThat(shadow.count("ROUTE:MATCH_AFTER_NON_MATCH")).isEqualTo(1);
    assertThat(shadow.count("BODIES:AGREE")).isEqualTo(1);
  }

  /** So is one that writes, with the graph it leaves, and one with no body the optimizer plans is not counted as compared (#15593). */
  @Test
  void aStatementThatWritesWithOnlyItsBodyPlannedIsCompared() {
    query("UNWIND [1, 2] AS k CALL (k) { MATCH (a:A {id: k}) SET a.x = k }");
    assertThat(shadow.count("WRITE_BODIES:AGREE")).isEqualTo(1);
    indexTheIds();
    query("UNWIND [1, 2] AS k CALL (k) { MATCH (a:A) WHERE a.id > k SET a.x = k }");
    assertThat(shadow.count("WRITE_BODIES:AGREE")).isEqualTo(1);
    assertThat(shadow.count("WRITE_BODIES:NOT_OPTIMIZED")).isZero();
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
