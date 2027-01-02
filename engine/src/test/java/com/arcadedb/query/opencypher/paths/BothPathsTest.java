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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.executor.CypherExecutionPlan;
import com.arcadedb.query.opencypher.planner.CypherExecutionPlanner;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.InternalResultSet;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The both-paths harness (#15724): it must agree where the paths agree, and be able to fail. */
class BothPathsTest extends TestHelper {
  /** Divides by zero on the second node, once the first one is written. */
  private static final String FAILS_MIDWAY = "MATCH (a:A) SET a.x = 1 / (a.id - 2)";

  private static final String TAKES_A_KEY_TWICE = "UNWIND [1, 2] AS k MATCH (a:A {id: k}) SET a.id = 5";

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
    assertThat(BothPaths.compare((DatabaseInternal) database, "UNWIND [1] AS k MATCH (n:A) WHERE n.x > rand() RETURN n", Map.of())
        .verdict()).isEqualTo(Verdict.NOT_OPTIMIZED);
  }

  /** The plan of a part that is counted on its own is the only one of the statement, and the steps have no row of such a filter. */
  @ParameterizedTest
  @ValueSource(strings = { "CALL { MATCH (a:A)-[r:R*1..1 WHERE b.id >= 0]->(b), (c:A) RETURN count(*) AS n } RETURN n",
      "RETURN COUNT { MATCH (a:A)-[r:R*1..1 WHERE b.id >= 0]->(b), (c:A) } AS n" })
  void aPartCountedInABodyIsPlannedOnOnePathOnly(final String query) {
    assertThat(BothPaths.compare((DatabaseInternal) database, query, Map.of()).verdict()).isEqualTo(Verdict.MISMATCH);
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

  /** The ORDER BY of a COLLECT body gives its list an order, though the statement has none: a list in the other order is no agreement. */
  @Test
  void theListOfACollectBodyComparesInTheOrderOfItsOrderBy() {
    final String query = "OPTIONAL MATCH (o:Missing) RETURN COLLECT { MATCH (a:A) RETURN a.id ORDER BY a.id } AS l";
    assertThat(BothPaths.compare((DatabaseInternal) database, query, Map.of()).verdict()).isEqualTo(Verdict.AGREE);
    assertThat(compareWith(query, query.replace("ORDER BY a.id", "ORDER BY a.id DESC")).verdict()).isEqualTo(Verdict.MISMATCH);
    // without an ORDER BY the order is free
    final String unordered = query.replace(" ORDER BY a.id", "");
    assertThat(compareWith(unordered, unordered).verdict()).isEqualTo(Verdict.AGREE);
  }

  /** The rows the steps give for a query, against those the optimizer gives for another one. */
  private Outcome compareWith(final String query, final String ofOptimizer) {
    final DatabaseInternal db = (DatabaseInternal) database;
    return BothPaths.compare(db, new Cypher25AntlrParser().parse(query), Map.of(), query,
        new CypherExecutionPlanner(db, new Cypher25AntlrParser().parse(ofOptimizer), Map.of(), OpenCypherQueryEngine.getExpressionEvaluator(),
            ofOptimizer));
  }

  @Test
  void aCommentBeforeTheBraceOfABodyDoesNotHideIt() {
    for (final String body : new String[] { "COLLECT /* note */ {", "CALL (a) // note\n {", "EXISTS{", "COUNT  {" })
      assertThat(BothPaths.HAS_BODY.matcher("MATCH (a:A) " + body + " MATCH (b) }").find()).as(body).isTrue();
    assertThat(BothPaths.HAS_BODY.matcher("MATCH (a:A) RETURN count(a), {x: 1}").find()).isFalse();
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

  @Test
  void twoPathsThatWriteTheSameGraphAgree() {
    BothPaths.assertBothPathsWriteAlike(BothPathsTest::pairs,
        "MATCH (a:A)-[:R]->(b:B) SET b.x = a.id CREATE (a)-[s:S {n: a.id}]->(c:C {id: a.id}) RETURN a, b, s, c", Map.of());
    assertThat(BothPaths.compareWrites(BothPathsTest::pairs, "MATCH (a:A {id: 1}) DETACH DELETE a RETURN a", Map.of()).verdict())
        .isEqualTo(Verdict.AGREE);
  }

  @Test
  void aWriteOfAnotherPropertyIsAMismatchThoughTheRowsAreTheSame() {
    assertWritesDiffer("MATCH (a:A) SET a.x = 1 RETURN a.id AS id", "MATCH (a:A) SET a.y = 1 RETURN a.id AS id");
  }

  /** The LIMIT excuses which rows each path answers, not what it wrote. */
  @Test
  void aWriteOfAnotherPropertyIsAMismatchUnderALimitToo() {
    assertWritesDiffer("MATCH (a:A) SET a.x = 1 RETURN a.id AS id LIMIT 1", "MATCH (a:A) SET a.y = 1 RETURN a.id AS id LIMIT 1");
  }

  @Test
  void aNodeCreatedTwiceIsAMismatch() {
    assertWritesDiffer("MATCH (a:A {id: 1}) CREATE (:C {id: 9})", "MATCH (a:A {id: 1}) CREATE (:C {id: 9}), (:C {id: 9})");
  }

  /** The two C have the same content, and so do the relationships: only the node each one starts from tells the graphs apart. */
  @Test
  void aRelationshipOnAnotherNodeOfTheSameContentIsAMismatch() {
    final Outcome outcome = compareWrites(BothPathsTest::pairsAndTwins, "MATCH (c:C) MATCH (b:B {id: 1}) CREATE (c)-[:S]->(b)", database -> {
      final String first = database.iterateType("C", false).next().getIdentity().toString();
      return "MATCH (c:C) WHERE id(c) = '" + first + "' MATCH (b:B {id: 1}) CREATE (c)-[:S]->(b), (c)-[:S]->(b)";
    });
    assertThat(outcome.verdict()).as(outcome.detail()).isEqualTo(Verdict.MISMATCH);
    assertThat(outcome.detail()).contains("graphs differ");
  }

  /** Each of the two C has one relationship in and one out in both graphs: to itself in one, to the other C in the other one. */
  @Test
  void aLoopIsNotARelationshipToAnotherNodeOfTheSameContent() {
    final String crossed = "MATCH (c:C), (d:C) WHERE id(c) <> id(d) CREATE (c)-[:S]->(d)";
    final Outcome loops = compareWrites(BothPathsTest::pairsAndTwins, "MATCH (c:C) CREATE (c)-[:S]->(c)", database -> crossed);
    assertThat(loops.verdict()).as(loops.detail()).isEqualTo(Verdict.MISMATCH);
    assertThat(loops.detail()).contains("graphs differ");
    final Outcome same = compareWrites(BothPathsTest::pairsAndTwins, crossed, database -> crossed);
    assertThat(same.verdict()).as(same.detail()).isEqualTo(Verdict.AGREE);
  }

  @Test
  void tooManyLinkedNodesOfTheSameContentAreRefused() {
    database.transaction(() -> {
      database.newVertex("A").save();
      database.newVertex("A").save();
    });
    database.command("opencypher", "MATCH (c:A), (d:A) WHERE c.id IS NULL AND d.id IS NULL AND id(c) <> id(d) CREATE (c)-[:R]->(d)").close();
    final GraphSnapshot graph = GraphSnapshot.of(database);
    assertThat(new GraphSnapshot.Comparison(graph, graph).sameGraph()).isTrue();
    assertThatThrownBy(() -> new GraphSnapshot.Comparison(graph, graph, 0).sameGraph()).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("give the nodes an id");
  }

  /** Nothing tells which of the two C a row holds, so two paths that return another one cannot be told apart either. */
  @Test
  void aRowWithOneOfTwoNodesOfTheSameContentIsRefused() {
    assertThatThrownBy(() -> compareWrites(BothPathsTest::pairsAndTwins, "MATCH (c:C) MATCH (a:A {id: 1}) SET a.x = 1 RETURN c",
        database -> "MATCH (c:C) MATCH (a:A {id: 1}) SET a.x = 1 RETURN c")).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("give the nodes and relationships an id");
  }

  /** The relationship is still there and still names its two ends, but a MATCH from one of them no longer finds it. */
  @Test
  void aRelationshipANodeNoLongerListsIsAMismatch() {
    for (final Vertex.DIRECTION direction : new Vertex.DIRECTION[] { Vertex.DIRECTION.OUT, Vertex.DIRECTION.IN }) {
      final Outcome outcome = compareWrites(BothPathsTest::pairs, "MATCH (a:A) SET a.x = 1", database -> {
        final String type = direction == Vertex.DIRECTION.OUT ? "A" : "B";
        final VertexInternal node = (VertexInternal) database.iterateType(type, false).next().asVertex().modify();
        if (direction == Vertex.DIRECTION.OUT)
          node.setOutEdgesHeadChunk(null);
        else
          node.setInEdgesHeadChunk(null);
        ((MutableVertex) node).save();
        return "MATCH (a:A) SET a.x = 1";
      });
      assertThat(outcome.verdict()).as("%s: %s", direction, outcome.detail()).isEqualTo(Verdict.MISMATCH);
      assertThat(outcome.detail()).contains("graphs differ");
    }
  }

  /** The graph is the same, and the row holds the right node, but as it was before the statement. */
  @Test
  void aRowWithANodeAsItWasBeforeTheWriteIsAMismatch() {
    final String query = "MATCH (a:A {id: 1}) SET a.x = 1 RETURN a";
    final CypherStatement statement = new Cypher25AntlrParser().parse(query);
    final Outcome outcome = BothPaths.compareWrites(BothPathsTest::pairs, query, Map.of(),
        database -> new CypherExecutionPlanner(database, statement, Map.of(), OpenCypherQueryEngine.getExpressionEvaluator(), query) {
          @Override
          public CypherExecutionPlan createExecutionPlan(final ContextConfiguration configuration) {
            return new CypherExecutionPlan(database, statement, Map.of(), configuration,
                super.createExecutionPlan(configuration).getPhysicalPlan(), OpenCypherQueryEngine.getExpressionEvaluator()) {
              @Override
              public ResultSet execute(final CommandContext outerContext) {
                final Vertex before = database.iterateType("A", false).next().asVertex();
                assertThat(before.getInteger("id")).isEqualTo(1);
                super.execute(outerContext).close();
                assertThat(before.has("x")).isFalse();
                final InternalResultSet rows = new InternalResultSet();
                rows.add(new ResultInternal(Map.of("a", before)));
                return rows;
              }
            };
          }
        });
    assertThat(outcome.verdict()).as(outcome.detail()).isEqualTo(Verdict.MISMATCH);
    assertThat(outcome.detail()).doesNotContain("graphs differ");
  }

  /** The record IDs of the nodes a path creates follow the order it creates them in: neither the graph nor the rows depend on it. */
  @Test
  void createdNodesCompareByContentAndNotByRecordId() {
    final String query = "MATCH (a:A {id: 1}) CREATE (x:C {id: 1}), (y:C {id: 2}) RETURN x, y";
    final Outcome otherOrder = compareWrites(BothPathsTest::pairs, query,
        database -> "MATCH (a:A {id: 1}) CREATE (y:C {id: 2}), (x:C {id: 1}) RETURN x, y");
    assertThat(otherOrder.verdict()).as(otherOrder.detail()).isEqualTo(Verdict.AGREE);
    final Outcome otherRows = compareWrites(BothPathsTest::pairs, query,
        database -> "MATCH (a:A {id: 1}) CREATE (x:C {id: 1}), (y:C {id: 2}) RETURN y AS x, x AS y");
    assertThat(otherRows.verdict()).as(otherRows.detail()).isEqualTo(Verdict.MISMATCH);
  }

  @Test
  void aWriteTheOptimizerDoesNotPlanIsNotOptimized() {
    assertThat(BothPaths.compareWrites(BothPathsTest::pairs, "UNWIND [1] AS k MATCH (a:A) WHERE a.x > rand() SET a.x = 1", Map.of())
        .verdict()).isEqualTo(Verdict.NOT_OPTIMIZED);
  }

  /** The second node fails after the first one was written: the harness itself checks that nothing of it stayed. */
  @Test
  void aWriteBothPathsRefuseLeavesTheGraphsAsTheyWere() {
    final Outcome outcome = BothPaths.compareWrites(BothPathsTest::pairs, FAILS_MIDWAY, Map.of());
    assertThat(outcome.verdict()).as(outcome.detail()).isEqualTo(Verdict.BOTH_FAILED);
  }

  @Test
  void aRefusedWriteThatLeavesSomethingBehindIsAMismatch() {
    final Outcome outcome = compareWrites(BothPathsTest::pairs, FAILS_MIDWAY, database -> {
      database.newVertex("C").save();
      database.commit();
      database.begin();
      return FAILS_MIDWAY;
    });
    assertThat(outcome.verdict()).as(outcome.detail()).isEqualTo(Verdict.MISMATCH);
    assertThat(outcome.detail()).contains("refused");
  }

  /** Each path has a database of its own, and the index of a bucket another generated name on each. */
  @Test
  void aDuplicateKeyOfTheSameIndexIsTheSameRefusal() {
    final Outcome outcome = BothPaths.compareWrites(BothPathsTest::uniquePairs, TAKES_A_KEY_TWICE, Map.of());
    assertThat(outcome.verdict()).as(outcome.detail()).isEqualTo(Verdict.BOTH_FAILED);
    assertThat(outcome.detail()).contains("Duplicated key [5] found on index 'A_");
  }

  /** The node (A 1) takes the key first in the statement and in the first of the others: only the property tells those two apart. */
  @Test
  void aDuplicateKeyOfAnotherPropertyKeyOrTypeIsAMismatch() {
    for (final String other : new String[] { "UNWIND [1, 2] AS k MATCH (a:A {id: k}) SET a.code = 5",
        "UNWIND [1, 2] AS k MATCH (a:A {id: k}) SET a.id = 6", "UNWIND [1, 2] AS k MATCH (a:B {id: k}) SET a.id = 5" }) {
      final Outcome outcome = compareWrites(BothPathsTest::uniquePairs, TAKES_A_KEY_TWICE, database -> other);
      assertThat(outcome.verdict()).as("%s: %s", other, outcome.detail()).isEqualTo(Verdict.MISMATCH);
      assertThat(outcome.detail()).contains("optimizer threw").contains("Duplicated key");
    }
  }

  /** One part of the message differs at a time, the record that holds the key being the same. */
  @Test
  void onlyTheGeneratedNameOfAnIndexIsLeftOutOfARefusal() {
    uniquePairs(database, "X", "Y");
    final String id = bucketIndex("X", "id");
    final RuntimeException refusal = duplicate(id, "[2]", 7);
    assertThat(BothPaths.sameRefusal(refusal, database, duplicate(id, "[2]", 7), database)).isTrue();
    assertThat(BothPaths.sameRefusal(refusal, database, duplicate(id, "[3]", 7), database)).as("key").isFalse();
    assertThat(BothPaths.sameRefusal(refusal, database, duplicate(id, "[2]", 8), database)).as("record").isFalse();
    assertThat(BothPaths.sameRefusal(refusal, database, duplicate(bucketIndex("X", "code"), "[2]", 7), database)).as("property").isFalse();
    assertThat(BothPaths.sameRefusal(refusal, database, duplicate(bucketIndex("Y", "id"), "[2]", 7), database)).as("type").isFalse();
    assertThat(BothPaths.sameRefusal(refusal, database, duplicate("X[id]", "[2]", 7), database)).as("index of the type").isFalse();
    assertThat(BothPaths.sameRefusal(refusal, database, new CommandExecutionException("x",
        new IllegalArgumentException(refusal.getCause().getMessage())), database)).as("class").isFalse();
  }

  private static RuntimeException duplicate(final String index, final String keys, final int position) {
    return new CommandExecutionException("x", new DuplicatedKeyException(index, keys, new RID(1, position)));
  }

  private String bucketIndex(final String type, final String property) {
    return database.getSchema().getType(type).getPolymorphicIndexByProperties(property).getIndexesOnBuckets()[0].getName();
  }

  @Test
  void aFixtureThatBuildsAnotherGraphEachTimeIsRefused() {
    final int[] built = { 0 };
    assertThatThrownBy(() -> BothPaths.compareWrites(database -> {
      pairs(database);
      database.transaction(() -> database.newVertex("C").set("id", built[0]++).save());
    }, "MATCH (a:A) SET a.x = 1", Map.of())).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("fixture");
  }

  /** (A 1)-[R]-&gt;(B 1), (A 2)-[R]-&gt;(B 2), (A 3)-[R]-&gt;(B 3), and the empty types C and S. */
  private static void pairs(final Database database) {
    for (final String type : new String[] { "A", "B", "C" })
      database.getSchema().createVertexType(type);
    database.getSchema().createEdgeType("R");
    database.getSchema().createEdgeType("S");
    database.transaction(() -> {
      for (int i = 1; i <= 3; i++)
        database.newVertex("A").set("id", i).save().newEdge("R", database.newVertex("B").set("id", i).save()).save();
    });
  }

  /** The nodes (A 1), (A 2), (A 3), (B 1), (B 2) and (B 3), each with its id as its code too, both with a unique index. */
  private static void uniquePairs(final Database database) {
    uniquePairs(database, "A", "B");
  }

  private static void uniquePairs(final Database database, final String... types) {
    for (final String name : types) {
      final VertexType type = database.getSchema().createVertexType(name);
      for (final String property : new String[] { "id", "code" }) {
        type.createProperty(property, Type.INTEGER);
        type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, property);
      }
    }
    database.transaction(() -> {
      for (final String name : types)
        for (int i = 1; i <= 3; i++)
          database.newVertex(name).set("id", i).set("code", i).save();
    });
  }

  /** {@link #pairs}, and two nodes C without properties. */
  private static void pairsAndTwins(final Database database) {
    pairs(database);
    database.transaction(() -> {
      database.newVertex("C").save();
      database.newVertex("C").save();
    });
  }

  /** The optimizer path runs another statement, which returns the same rows and writes something else. */
  private static void assertWritesDiffer(final String query, final String other) {
    final Outcome outcome = compareWrites(BothPathsTest::pairs, query, database -> other);
    assertThat(outcome.verdict()).as(outcome.detail()).isEqualTo(Verdict.MISMATCH);
    assertThat(outcome.detail()).contains("graphs differ");
  }

  /** Compares the statement on the legacy path with another one on the optimizer path. */
  private static Outcome compareWrites(final Consumer<Database> fixture, final String query,
      final Function<DatabaseInternal, String> other) {
    return BothPaths.compareWrites(fixture, query, Map.of(), database -> {
      final String text = other.apply(database);
      return new CypherExecutionPlanner(database, new Cypher25AntlrParser().parse(text), Map.of(),
          OpenCypherQueryEngine.getExpressionEvaluator(), text);
    });
  }

  /** A snapshot taken in a transaction that holds changes shows them, and none of them once they are rolled back (#15799). */
  @Test
  void aSnapshotInsideATransactionShowsItsChanges() {
    final GraphSnapshot before = GraphSnapshot.of(database);
    database.begin();
    database.command("opencypher", "MATCH (a:A {id: 1}) SET a.x = 'updated'");
    database.command("opencypher", "MATCH (a:A {id: 2}) DETACH DELETE a");
    database.command("opencypher", "MATCH (:A {id: 3})-[r:R]->() DELETE r");
    database.command("opencypher", "MATCH (:A {id: 4})-[r:R]->() SET r.w = 'updated'");
    database.command("opencypher", "MATCH (a:A {id: 5}), (b:B {id: 6}) CREATE (a)-[:R {w: 'new'}]->(b)");
    database.command("opencypher", "CREATE (:A {id: 'new'})");
    database.command("opencypher", "CREATE (a:A {id: 'gone'}) DELETE a");
    final GraphSnapshot inside = GraphSnapshot.of(database);
    database.commit();
    final GraphSnapshot committed = GraphSnapshot.of(database);
    assertThat(inside.nodes()).isEqualTo(committed.nodes());
    assertThat(inside.relationships()).containsExactlyInAnyOrderElementsOf(committed.relationships());
    assertThat(inside.nodes()).hasSize(before.nodes().size());
    assertThat(inside.nodes().values().toString()).contains("updated", "new").doesNotContain("gone");
    // 20 relationships, less two and one more: the record of each, and the two lists that name it
    assertThat(inside.relationships()).hasSize(19 * 3);
    assertThat(inside.relationships().stream().filter(r -> r.content().toString().contains("w=updated"))).hasSize(3);

    database.begin();
    database.command("opencypher", "MATCH (n) DETACH DELETE n");
    assertThat(GraphSnapshot.of(database).nodes()).isEmpty();
    database.rollback();
    assertThat(GraphSnapshot.of(database)).isEqualTo(committed);
  }
}
