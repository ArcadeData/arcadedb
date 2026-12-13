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
import com.arcadedb.database.Identifiable;
import com.arcadedb.function.CypherFunctionRegistry;
import com.arcadedb.function.Function;
import com.arcadedb.function.FunctionRegistry;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.graph.Edge;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.opencypher.procedures.CypherProcedureRegistry;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15274: a Java procedure reads the properties of the relationships of a matched path (or of a relationship it is handed),
 * and a later {@code CALL { ... SET r.k5 = true }} writes them. Cypher runs a clause for every row before the next clause starts,
 * so the procedure of every row reads {@code false}, whatever the later clause writes. Streamed, the paths of the MATCH share
 * their relationships: the {@code SET} of the first rows had already written {@code true} when the procedure of a later row read
 * a relationship they share (LEFT: 6 rows of {@code [true, true]} and one of {@code [false, true]} out of 108), while the same
 * query with a pass-through {@code WITH *} in front of the clauses answered {@code [false, false]} everywhere (RIGHT).
 * <p>
 * The planner could not see the read: the property reads of a clause are the ones its expressions name, and a procedure reads
 * through the entity it is handed whatever key it asks for, so the {@code SET} of the next clause met no read to conflict with.
 * The {@code WITH *} happened to be the barrier the query was missing, as the empty {@code FOREACH} of issue #7171 was.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class CypherProcedureReadBeforeSubqueryWriteIssue15274Test extends TestHelper {
  private static final String PROBE = "probe15274.k5";

  private static final String SETUP = """
      CREATE (a:Probe {id: 0}), (b:Probe {id: 1}), (c:Probe {id: 2})
      WITH a, b, c
      UNWIND range(0, 2) AS slot
      CREATE (a)-[:LINK {slot: slot, k5: false}]->(b)
      CREATE (a)-[:LINK {slot: slot, k5: false}]->(c)
      CREATE (b)-[:LINK {slot: slot, k5: false}]->(a)
      CREATE (b)-[:LINK {slot: slot, k5: false}]->(c)
      CREATE (c)-[:LINK {slot: slot, k5: false}]->(a)
      CREATE (c)-[:LINK {slot: slot, k5: false}]->(b)""";

  private static final String LEFT = """
      MATCH p = TRAIL (a:Probe) -[:LINK*2]-> (c:Probe)
      CALL (p) {
        CALL probe15274.k5(p) YIELD rids, values
        RETURN rids AS beforeRids, values AS beforeK5
      }
      CALL (p) {
        UNWIND relationships(p) AS r
        SET r.k5 = true
        RETURN count(*) AS writes
      }
      CALL (p) {
        CALL probe15274.k5(p) YIELD rids, values
        RETURN rids AS afterRids, values AS afterK5
      }
      RETURN a, p, c, beforeRids, beforeK5, writes, afterRids, afterK5""";

  private static final String RIGHT = LEFT.replace("-[:LINK*2]-> (c:Probe)\n", "-[:LINK*2]-> (c:Probe)\nWITH *\n");

  /** Reads the {@code k5} of every relationship of the path (or of the relationship) it is handed, as the reporter's plugin does. */
  private static final class K5Probe implements CypherProcedure {
    private final String name;

    private K5Probe(final String name) {
      this.name = name;
    }

    @Override
    public String getName() {
      return name;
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
      return "Returns the k5 values read from the relationships of a path or of a relationship";
    }

    @Override
    public List<String> getYieldFields() {
      return List.of("rids", "values");
    }

    @Override
    public Stream<Result> execute(final Object[] args, final Result input, final CommandContext context) {
      final List<Edge> edges = new ArrayList<>();
      if (args[0] instanceof TraversalPath path)
        edges.addAll(path.getEdges());
      else if (args[0] instanceof Identifiable identifiable && identifiable.asDocument() instanceof Edge edge)
        edges.add(edge);
      final List<String> rids = new ArrayList<>(edges.size());
      final List<Object> values = new ArrayList<>(edges.size());
      for (final Edge edge : edges) {
        rids.add(edge.getIdentity().toString());
        values.add(edge.get("k5"));
      }
      return Stream.of(new ResultInternal().setProperty("rids", rids).setProperty("values", values));
    }
  }

  @BeforeEach
  void registerProbe() {
    CypherProcedureRegistry.registerOrReplace(new K5Probe(PROBE));
    database.command("opencypher", SETUP).close();
  }

  @AfterEach
  void unregisterProbe() {
    CypherProcedureRegistry.unregister(PROBE);
  }

  @Test
  void theProcedureOfEveryRowReadsTheValuesBeforeTheSetOfTheNextClause() {
    final Map<String, Object> before = beforeValuesByPath(LEFT);
    assertThat(before).hasSize(108);
    assertThat(before.values()).as("every row read the relationships before any SET ran").allSatisfy(
        values -> assertThat(values).isEqualTo(List.of(false, false)));
  }

  @Test
  void aPassThroughWithStarDoesNotChangeWhatTheProcedureReads() {
    final Map<String, Object> left = beforeValuesByPath(LEFT);
    clearAndSeed();
    final Map<String, Object> right = beforeValuesByPath(RIGHT);
    assertThat(right).hasSize(108);
    assertThat(right).isEqualTo(left);
    assertThat(right.values()).allSatisfy(values -> assertThat(values).isEqualTo(List.of(false, false)));
  }

  @Test
  void theProcedureReadsTheValuesTheSetWroteAfterIt() {
    try (final ResultSet resultSet = database.command("opencypher", LEFT)) {
      int rows = 0;
      while (resultSet.hasNext()) {
        final Result row = resultSet.next();
        assertThat((List<?>) row.getProperty("afterK5")).isEqualTo(List.of(true, true));
        ++rows;
      }
      assertThat(rows).isEqualTo(108);
    }
  }

  @Test
  void aProcedureHandedARelationshipSharedByManyRowsReadsItBeforeTheSet() {
    // each relationship is the second hop of several rows: the SET of the first row of a relationship must not reach the read of the next
    final String query = """
        MATCH (a:Probe)-[:LINK]->(b:Probe)-[r:LINK]->(c:Probe)
        CALL (r) {
          CALL probe15274.k5(r) YIELD rids, values
          RETURN rids AS beforeRids, values AS beforeK5
        }
        CALL (r) {
          SET r.k5 = true
          RETURN 1 AS wrote
        }
        RETURN beforeRids, beforeK5""";
    int rows = 0;
    try (final ResultSet resultSet = database.command("opencypher", query)) {
      while (resultSet.hasNext()) {
        assertThat((List<?>) resultSet.next().getProperty("beforeK5")).isEqualTo(List.of(false));
        ++rows;
      }
    }
    assertThat(rows).isGreaterThan(18);
  }

  @Test
  void aProcedureCalledDirectlyInTheOuterQueryReadsTheValuesBeforeTheSetOfTheNextClause() {
    final String query = """
        MATCH p = TRAIL (a:Probe) -[:LINK*2]-> (c:Probe)
        CALL probe15274.k5(p) YIELD rids, values
        CALL (p) {
          UNWIND relationships(p) AS r
          SET r.k5 = true
          RETURN count(*) AS writes
        }
        RETURN values AS beforeK5""";
    int rows = 0;
    try (final ResultSet resultSet = database.command("opencypher", query)) {
      while (resultSet.hasNext()) {
        assertThat((List<?>) resultSet.next().getProperty("beforeK5")).isEqualTo(List.of(false, false));
        ++rows;
      }
    }
    assertThat(rows).isEqualTo(108);
  }

  @Test
  void aProcedureThatFollowsTheSetInAPlainClauseStillSeesTheWrite() {
    // the order of the clauses is kept: a read AFTER the SET reads the new value, only a read BEFORE it is protected
    final String query = """
        MATCH (a:Probe)-[r:LINK]->(b:Probe)
        SET r.k5 = true
        WITH r
        CALL probe15274.k5(r) YIELD values
        RETURN values AS afterK5""";
    int rows = 0;
    try (final ResultSet resultSet = database.command("opencypher", query)) {
      while (resultSet.hasNext()) {
        assertThat((List<?>) resultSet.next().getProperty("afterK5")).isEqualTo(List.of(true));
        ++rows;
      }
    }
    assertThat(rows).isEqualTo(18);
  }

  @Test
  void aProcedureOfAnOuterClauseHandedASharedRelationshipReadsItBeforeTheSetOfTheNextClause() {
    final String query = """
        MATCH (a:Probe)-[:LINK]->(b:Probe)-[r:LINK]->(c:Probe)
        CALL probe15274.k5(r) YIELD values
        SET r.k5 = true
        RETURN values AS beforeK5""";
    int rows = 0;
    try (final ResultSet resultSet = database.command("opencypher", query)) {
      while (resultSet.hasNext()) {
        assertThat((List<?>) resultSet.next().getProperty("beforeK5")).isEqualTo(List.of(false));
        ++rows;
      }
    }
    assertThat(rows).isGreaterThan(18);
  }

  @Test
  void aProcedureOfAnOuterClauseHandedAPathReadsTheValuesBeforeTheSetOfAnUnwoundRelationship() {
    final String query = """
        MATCH p = TRAIL (a:Probe) -[:LINK*2]-> (c:Probe)
        CALL probe15274.k5(p) YIELD values
        UNWIND relationships(p) AS r
        SET r.k5 = true
        RETURN values AS beforeK5""";
    int rows = 0;
    try (final ResultSet resultSet = database.command("opencypher", query)) {
      while (resultSet.hasNext()) {
        assertThat((List<?>) resultSet.next().getProperty("beforeK5")).isEqualTo(List.of(false, false));
        ++rows;
      }
    }
    assertThat(rows).isEqualTo(216);
  }

  @Test
  void theReadsStayBeforeTheWritesOnABiggerGraph() {
    seedBiggerGraph();
    final Map<String, Object> before = beforeValuesByPath(LEFT);
    assertThat(before).hasSize(2400);
    assertThat(before.values()).allSatisfy(values -> assertThat(values).isEqualTo(List.of(false, false)));
  }

  @Test
  void aProcedureHandedAnEntityPutsTheBarrierInFrontOfTheWrite() {
    assertThat(explain(LEFT)).contains("EAGER");
  }

  @Test
  void aProcedureHandedOnlyPlainValuesKeepsTheWriteStreaming() {
    // nothing of the graph is handed over: the property write has no read to wait for
    final String query = """
        MATCH (n:Probe)
        CALL probe15274.k5(1) YIELD values
        SET n.seen = true
        RETURN count(*) AS c""";
    assertThat(explain(query)).doesNotContain("EAGER");
    final String listQuery = """
        UNWIND [1, 2, 3] AS i
        CALL probe15274.k5(i) YIELD values
        MATCH (n:Probe {id: 0})
        SET n.seen = i
        RETURN count(*) AS c""";
    assertThat(explain(listQuery)).doesNotContain("EAGER");
  }

  @Test
  void aProcedureOfAnOuterClauseFedByAnUnwindReadsBeforeTheWriteAcrossTheBatchesItPulls() {
    // an UNWIND hands its rows over 100 at a time (the 108 paths are two batches): the CALL runs for the first batch before the
    // SET of its rows, and for the second one after it, unless the SET waits for every read
    final String query = """
        MATCH p = TRAIL (a:Probe) -[:LINK*2]-> (c:Probe)
        WITH collect(p) AS ps
        UNWIND ps AS p
        CALL probe15274.k5(p) YIELD values
        UNWIND relationships(p) AS r
        SET r.k5 = true
        RETURN values AS beforeK5""";
    int rows = 0;
    try (final ResultSet resultSet = database.command("opencypher", query)) {
      while (resultSet.hasNext()) {
        assertThat((List<?>) resultSet.next().getProperty("beforeK5")).isEqualTo(List.of(false, false));
        ++rows;
      }
    }
    assertThat(rows).isEqualTo(216);
    assertThat(explain(query)).contains("EAGER");
  }

  @Test
  void aFunctionHandedAWholeRelationshipReadsItBeforeTheSetOfTheNextClause() {
    // the same hazard as the procedure, through a function that reads every property of the entity it is handed
    final String query = """
        MATCH p = TRAIL (a:Probe) -[:LINK*2]-> (c:Probe)
        CALL (p) {
          UNWIND relationships(p) AS r
          RETURN collect(apoc.convert.toJson(r)) AS js
        }
        CALL (p) {
          UNWIND relationships(p) AS r
          SET r.k5 = true
          RETURN count(*) AS w
        }
        RETURN js""";
    int rows = 0;
    try (final ResultSet resultSet = database.command("opencypher", query)) {
      while (resultSet.hasNext()) {
        assertThat(String.valueOf(resultSet.next().<Object>getProperty("js"))).doesNotContain("\"k5\":true");
        ++rows;
      }
    }
    assertThat(rows).isEqualTo(108);
  }

  @Test
  void aFunctionThatReadsNoContentOfTheEntityKeepsTheWriteStreaming() {
    // the relationship is shared by several rows, so the write would wait for a read of its properties, but id() and type() read none
    final String streaming = """
        MATCH (a:Probe)-[:LINK]->(b:Probe)-[r:LINK]->(c:Probe)
        WITH r, type(r) AS t, id(r) AS i
        SET r.seen = t
        RETURN count(*) AS c""";
    assertThat(explain(streaming)).doesNotContain("EAGER");
    assertThat(explain(streaming.replace("id(r) AS i", "apoc.convert.toJson(r) AS i"))).contains("EAGER");
  }

  @Test
  void aProcedureHandedTheAnswerOfAScalarFunctionHoldsNoEntityAndKeepsTheWriteStreaming() {
    final String query = """
        MATCH (a:Probe)-[:LINK]->(b:Probe)-[r:LINK]->(c:Probe)
        CALL probe15274.k5(%s) YIELD values
        SET r.seen = true
        RETURN count(*) AS c""";
    assertThat(explain(query.formatted("id(r)"))).doesNotContain("EAGER");
    assertThat(explain(query.formatted("size([r])"))).doesNotContain("EAGER");
    // the entity itself, or one a function hands on, is read by the procedure
    assertThat(explain(query.formatted("r"))).contains("EAGER");
    assertThat(explain(query.formatted("head([r])"))).contains("EAGER");
    assertThat(explain(query.formatted("coalesce(r, null)"))).contains("EAGER");
  }

  @Test
  void aFunctionInsideTheArgumentOfAScalarFunctionStillReadsTheEntity() {
    final String query = """
        MATCH (a:Probe)-[:LINK]->(b:Probe)-[r:LINK]->(c:Probe)
        CALL probe15274.k5(%s) YIELD values
        SET r.seen = true
        RETURN count(*) AS c""";
    // toJson reads every key of r, whatever size() makes of its answer
    assertThat(explain(query.formatted("size(apoc.convert.toJson(head([r])))"))).contains("EAGER");
    assertThat(explain(query.formatted("size(apoc.convert.toJson(r))"))).contains("EAGER");
    // the entity handed as it is, alone or in a list literal, is only counted or identified
    assertThat(explain(query.formatted("size([r, r])"))).doesNotContain("EAGER");
  }

  @Test
  void aScalarFunctionOverFunctionsThatOnlyPassTheEntityOnKeepsTheWriteStreaming() {
    final String query = """
        MATCH (a:Probe)-[:LINK]->(b:Probe)-[r:LINK]->(c:Probe)
        CALL probe15274.k5(%s) YIELD values
        SET r.seen = true
        RETURN count(*) AS c""";
    assertThat(explain(query.formatted("size(coalesce([r], []))"))).doesNotContain("EAGER");
    assertThat(explain(query.formatted("size(tail([r, r]))"))).doesNotContain("EAGER");
  }

  @Test
  void aFunctionTheAnalyzerDoesNotKnowAboveAScalarFunctionSparesNothing() {
    // a user-defined function can turn the number id(r) back into the record r, which the procedure then reads: toString is no
    // function the analyzer knows to answer a scalar, so it stands for any of them
    final String query = """
        MATCH (a:Probe)-[:LINK]->(b:Probe)-[r:LINK]->(c:Probe)
        CALL probe15274.k5(%s) YIELD values
        SET r.k5 = true
        RETURN count(*) AS c""";
    assertThat(explain(query.formatted("toString(id(r))"))).contains("EAGER");
    final String projected = """
        MATCH (a:Probe)-[:LINK]->(b:Probe)-[r:LINK]->(c:Probe)
        WITH r, toString(id(r)) AS x
        CALL probe15274.k5(x) YIELD values
        SET r.k5 = true
        RETURN count(*) AS c""";
    assertThat(explain(projected)).contains("EAGER");
  }

  @Test
  void aFunctionBoundToTheNameOfAScalarBuiltInIsNotTakenForTheBuiltIn() {
    final String query = """
        MATCH (a:Probe)-[:LINK]->(b:Probe)-[r:LINK]->(c:Probe)
        WITH r, id(r) AS x
        WITH r, properties(x) AS before
        SET r.k5 = true
        RETURN before""";
    // the built-in id() answers a number, so x holds no record and properties(x) reads nothing of r
    assertThat(explain(query)).doesNotContain("EAGER");
    final StatelessFunction originalCypher = CypherFunctionRegistry.get("id");
    final Function originalUnified = FunctionRegistry.get("id");
    CypherFunctionRegistry.registerOrReplace(new StatelessFunction() {
      @Override
      public String getName() {
        return "id";
      }

      @Override
      public Object execute(final Object[] args, final CommandContext context) {
        return args[0];
      }
    });
    try {
      // an application replaced id() by a function that hands the entity back: x is the relationship, and properties(x) reads it
      assertThat(explain(query)).contains("EAGER");
    } finally {
      if (originalCypher != null)
        CypherFunctionRegistry.registerOrReplace(originalCypher);
      else
        CypherFunctionRegistry.unregister("id");
      if (originalUnified != null)
        FunctionRegistry.registerOrReplace(originalUnified);
      else
        FunctionRegistry.unregister("id");
    }
    assertThat(explain(query)).doesNotContain("EAGER");
  }

  @Test
  void aYieldCannotBindTheNameAgain() {
    final String query = """
        MATCH (a:Probe)-[:LINK]->(b:Probe)-[r:LINK]->(c:Probe)
        WITH r, id(r) AS i
        CALL probe15274.k5(i) YIELD values AS i
        CALL probe15274.k5(i) YIELD values AS w
        SET r.k5 = true
        RETURN count(*) AS c""";
    // a yielded column declares a new name: one already bound is refused, as in Neo4j (#13889)
    assertThatThrownBy(() -> explain(query)).hasMessageContaining("VariableAlreadyBound");
    // the same name kept as a scalar, with the second call yielding another name, streams
    assertThat(explain(query.replace("YIELD values AS i", "YIELD values AS j"))).doesNotContain("EAGER");
  }

  @Test
  void aFunctionHandedTheEntityThroughAListOrAPassThroughFunctionReadsIt() {
    // toJson(head([r])) reads every key of r, so the SET of one of them has to wait for it, with or without a scalar around it
    final String projected = """
        MATCH (a:Probe)-[:LINK]->(b:Probe)-[r:LINK]->(c:Probe)
        WITH r, size(apoc.convert.toJson(head([r]))) AS i
        CALL probe15274.k5(i) YIELD values
        SET r.k5 = true
        RETURN count(*) AS c""";
    assertThat(explain(projected)).contains("EAGER");
    assertThat(explain(projected.replace("size(apoc.convert.toJson(head([r])))", "id(r)"))).doesNotContain("EAGER");
  }

  @Test
  void theAliasOfAScalarFunctionAnswerHoldsNoEntityAndKeepsTheWriteStreaming() {
    final String query = """
        MATCH (a:Probe)-[:LINK]->(b:Probe)-[r:LINK]->(c:Probe)
        WITH r, %s AS i
        CALL probe15274.k5(i) YIELD values
        SET r.seen = true
        RETURN count(*) AS c""";
    assertThat(explain(query.formatted("id(r)"))).doesNotContain("EAGER");
    assertThat(explain(query.formatted("size([r])"))).doesNotContain("EAGER");
    // an alias of the entity itself is the entity
    assertThat(explain(query.formatted("r"))).contains("EAGER");
  }

  @Test
  void aFunctionOfAScalarImportedByASubqueryBodyKeepsTheWriteStreaming() {
    final String query = """
        UNWIND [1, 2, 3] AS i
        CALL (i) {
          RETURN toString(i) AS s
        }
        MATCH (n:Probe {id: 0})
        SET n.seen = i
        RETURN count(*) AS c""";
    assertThat(explain(query)).doesNotContain("EAGER");
    // the body binds i to a relationship before the function is handed it
    final String rebound = """
        UNWIND [1, 2, 3] AS i
        CALL (i) {
          MATCH (:Probe)-[r:LINK]->(:Probe)
          WITH r AS i
          RETURN toString(i) AS s
        }
        MATCH (n:Probe {id: 0})
        SET n.seen = true
        RETURN count(*) AS c""";
    assertThat(explain(rebound)).contains("EAGER");
  }

  @Test
  void aScalarImportedByASubqueryBodyKeepsTheWriteStreaming() {
    // a batch of plain values handed through CALL (row) { CALL proc(row) } holds no record: no barrier before the write
    final String query = """
        UNWIND [1, 2, 3] AS i
        CALL (i) {
          CALL probe15274.k5(i) YIELD values
          RETURN values AS v
        }
        MATCH (n:Probe {id: 0})
        SET n.seen = i
        RETURN count(*) AS c""";
    assertThat(explain(query)).doesNotContain("EAGER");
    assertThat(explain(query.replace("CALL (i) {", "CALL {\n  WITH i"))).doesNotContain("EAGER");
  }

  @Test
  void aSubqueryBodyThatBindsTheNameAgainStillReadsTheEntityItBinds() {
    // the body rebinds i to a relationship before the call: it is not the scalar the outer query holds
    final String query = """
        UNWIND [1, 2, 3] AS i
        CALL (i) {
          MATCH (:Probe)-[r:LINK]->(:Probe)
          WITH r AS i
          CALL probe15274.k5(i) YIELD values
          RETURN values AS v
        }
        MATCH (n:Probe {id: 0})
        SET n.seen = true
        RETURN count(*) AS c""";
    assertThat(explain(query)).contains("EAGER");
  }

  private String explain(final String query) {
    try (final ResultSet resultSet = database.command("opencypher", "EXPLAIN " + query)) {
      return resultSet.next().getProperty("executionPlanAsString");
    }
  }

  /** 6 nodes and 120 relationships: 2400 paths of two relationships, past every batch size a step pulls its input in. */
  private void seedBiggerGraph() {
    database.command("opencypher", "MATCH (n:Probe) DETACH DELETE n").close();
    database.command("opencypher", "UNWIND range(0, 5) AS i CREATE (:Probe {id: i})").close();
    database.command("opencypher", """
        MATCH (a:Probe), (b:Probe) WHERE a.id <> b.id
        UNWIND range(0, 3) AS slot
        CREATE (a)-[:LINK {slot: slot, k5: false}]->(b)""").close();
  }

  private void clearAndSeed() {
    database.command("opencypher", "MATCH (n:Probe) DETACH DELETE n").close();
    database.command("opencypher", SETUP).close();
  }

  /** The {@code beforeK5} of every row keyed by its {@code beforeRids}, asserting that a path is answered with one value only. */
  private Map<String, Object> beforeValuesByPath(final String query) {
    final Map<String, Object> byPath = new HashMap<>();
    try (final ResultSet resultSet = database.command("opencypher", query)) {
      while (resultSet.hasNext()) {
        final Result row = resultSet.next();
        final String key = String.valueOf(row.<Object>getProperty("beforeRids"));
        final Object previous = byPath.put(key, row.getProperty("beforeK5"));
        assertThat(previous).as("a path is matched once: " + key).isNull();
      }
    }
    return byPath;
  }
}
