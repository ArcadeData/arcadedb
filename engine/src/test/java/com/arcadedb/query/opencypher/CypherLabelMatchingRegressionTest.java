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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.LabelCheckExpression;
import com.arcadedb.query.opencypher.ast.LiteralExpression;
import com.arcadedb.query.opencypher.ast.VariableExpression;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.opencypher.rewriter.ExpressionRewriter;
import com.arcadedb.query.opencypher.rewriter.ProjectedExpressionSubstituter;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for how a label restricts what a statement reads: a label predicate in WHERE planned as a label scan, a
 * lookup by id that must honour the label, a label naming a time-series type, a label written on the second occurrence of a
 * variable shared by two patterns, a label predicate as an operand of {@code IS NULL}/{@code IN}, and a label check in
 * ORDER BY after a renaming projection.
 *
 * Each nested class holds the regression tests of one GitHub issue, named in its Javadoc.
 */
class CypherLabelMatchingRegressionTest {
  /**
   * Regression test for GitHub issue #5363: a label predicate expressed in the WHERE clause
   * ({@code MATCH (n) WHERE n:Parent}) forced the traditional (non-optimized) execution path and
   * scanned every vertex type in the database, while the equivalent pattern form
   * ({@code MATCH (n:Parent)}) used a NodeByLabelScan.
   * <p>
   * Neo4j solves the {@code HasLabels} predicate with a NodeByLabelScan in both forms, so the two
   * spellings must produce the same plan.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class LabelPredicateHoist {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/cypher-label-predicate-hoist-5363").create();
      database.getSchema().createVertexType("Parent");
      database.getSchema().getType("Parent").createProperty("id", Type.LONG);
      database.getSchema().createVertexType("Child").addSuperType("Parent");
      database.getSchema().createVertexType("Other");
      database.getSchema().createVertexType("Company");

      database.transaction(() -> {
        final MutableVertex parent = database.newVertex("Parent");
        parent.set("id", 1L);
        parent.save();

        final MutableVertex child = database.newVertex("Child");
        child.set("id", 2L);
        child.save();

        for (int i = 0; i < 500; i++) {
          final MutableVertex other = database.newVertex("Other");
          other.set("id", (long) i);
          other.save();
        }
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #5363
    @Test
    void labelPredicateInWhereUsesLabelScan() {
      final String plan = explain("MATCH (n) WHERE n:Parent RETURN n.id AS id ORDER BY id");

      assertThat(plan).contains("Using Cost-Based Query Optimizer");
      assertThat(plan).contains("NodeByLabelScan(n:Parent)");
    }

    // Regression: #5363
    @Test
    void labelPredicateInWhereReturnsSameRowsAsPatternForm() {
      assertThat(ids("MATCH (n:Parent) RETURN n.id AS id ORDER BY id")).containsExactly(1L, 2L);
      assertThat(ids("MATCH (n) WHERE n:Parent RETURN n.id AS id ORDER BY id")).containsExactly(1L, 2L);
    }

    // Regression: #5363
    @Test
    void labelPredicateCombinedWithPropertyFilterStillFilters() {
      assertThat(ids("MATCH (n) WHERE n:Parent AND n.id = 2 RETURN n.id AS id ORDER BY id")).containsExactly(2L);
    }

    // Regression: #5363
    @Test
    void labelPredicateOnPatternWithExistingLabelIsIntersected() {
      // Parent AND Child -> only the Child vertex qualifies
      assertThat(ids("MATCH (n:Parent) WHERE n:Child RETURN n.id AS id ORDER BY id")).containsExactly(2L);
    }

    // Regression: #5363
    @Test
    void labelDisjunctionInWhereIsNotHoistedIntoUnrelatedLabel() {
      // n:Parent OR n:Other is not a top-level conjunct: results must still be correct
      final List<Long> ids = ids("MATCH (n) WHERE n:Parent OR n:Company RETURN n.id AS id ORDER BY id");
      assertThat(ids).containsExactly(1L, 2L);
    }

    // Regression: #5363
    @Test
    void negatedLabelPredicateIsNotHoisted() {
      final ResultSet rs = database.query("opencypher", "MATCH (n) WHERE NOT n:Other RETURN count(n) AS c");
      final long count = ((Number) rs.next().getProperty("c")).longValue();
      rs.close();
      assertThat(count).isEqualTo(2L);
    }

    // Regression: #5363
    @Test
    void unknownLabelPredicateReturnsEmptyWithoutError() {
      final ResultSet rs = database.query("opencypher", "MATCH (n) WHERE n:DoesNotExist RETURN count(n) AS c");
      final long count = ((Number) rs.next().getProperty("c")).longValue();
      rs.close();
      assertThat(count).isEqualTo(0L);
    }

    // Regression: #5363
    @Test
    void labelPredicateInOptionalMatchWhereKeepsOptionalSemantics() {
      final ResultSet rs = database.query("opencypher",
          "MATCH (p:Parent) WHERE p.id = 1 OPTIONAL MATCH (n) WHERE n:DoesNotExist RETURN p.id AS id, n");
      final Result row = rs.next();
      assertThat(row.<Long>getProperty("id")).isEqualTo(1L);
      assertThat((Object) row.getProperty("n")).isNull();
      assertThat(rs.hasNext()).isFalse();
      rs.close();
    }

    // Regression: #5363
    @Test
    void labelPredicateOnRelationshipVariableIsNotHoistedIntoNode() {
      database.getSchema().createEdgeType("KNOWS");
      database.getSchema().createEdgeType("LIKES");
      database.transaction(() -> {
        database.command("opencypher", "MATCH (a:Parent {id: 1}), (b:Child {id: 2}) CREATE (a)-[:KNOWS]->(b)").close();
      });

      final ResultSet rs = database.query("opencypher", "MATCH (a)-[r]->(b) WHERE r:KNOWS RETURN count(r) AS c");
      final long count = ((Number) rs.next().getProperty("c")).longValue();
      rs.close();
      assertThat(count).isEqualTo(1L);
    }

    private String explain(final String query) {
      final ResultSet rs = database.query("opencypher", "EXPLAIN " + query);
      final String plan = rs.getExecutionPlan().get().prettyPrint(0, 2);
      rs.close();
      return plan;
    }

    private List<Long> ids(final String query) {
      final List<Long> ids = new ArrayList<>();
      final ResultSet rs = database.query("opencypher", query);
      while (rs.hasNext()) {
        final Object id = rs.next().getProperty("id");
        ids.add(id == null ? null : ((Number) id).longValue());
      }
      rs.close();
      return ids;
    }
  }

  /**
   * Issue #13156: a lookup by record id ({@code WHERE id(n) = x} / {@code elementId(n) = x}) is answered with the record the id
   * names, whatever its type, so {@code MATCH (n:Chunk) WHERE id(n) = rid} bound {@code n} to an Entity when {@code rid} was an
   * Entity's id. A node matches {@code (n:Chunk)} only when it carries the label (Neo4j 5.26 answers no row), a record of a subtype
   * of the label carries it.
   */
  @Nested
  class IdLookupHonorsLabel extends TestHelper {
    private String chunkRid;
    private String subChunkRid;
    private String entityRid;
    private String bothRid;

    @Override
    protected void beginTest() {
      database.command("sql", "CREATE VERTEX TYPE Chunk");
      database.command("sql", "CREATE VERTEX TYPE SubChunk EXTENDS Chunk");
      database.command("sql", "CREATE VERTEX TYPE Entity");
      database.command("sql", "CREATE EDGE TYPE LINKS");
      database.transaction(() -> database.command("opencypher",
          "CREATE (:Chunk {seq: 1}), (:SubChunk {seq: 2}), (:Entity {seq: 9}), (:Chunk:Entity {seq: 5})"));
      chunkRid = rid("MATCH (n:Chunk) WHERE n.seq = 1 RETURN elementId(n) AS rid");
      subChunkRid = rid("MATCH (n:SubChunk) RETURN elementId(n) AS rid");
      entityRid = rid("MATCH (n:Entity) WHERE n.seq = 9 RETURN elementId(n) AS rid");
      bothRid = rid("MATCH (n:Chunk:Entity) RETURN elementId(n) AS rid");
    }

    // Regression: #13156
    @Test
    void aRecordOfAnotherTypeIsNotTheNodeOfTheLabel() {
      for (final String where : List.of("id(n) = rid", "rid = id(n)", "elementId(n) = rid", "rid = elementId(n)")) {
        final Object id = where.contains("elementId") ? entityRid : (Object) numericId(entityRid);
        assertThat(seqs("UNWIND $rids AS rid MATCH (n:Chunk) WHERE " + where + " RETURN n.seq AS seq", Map.of("rids", List.of(id))))
            .as(where).isEmpty();
      }
    }

    // Regression: #13156
    @Test
    void theOtherShapesOfTheStatementAgree() {
      final Map<String, Object> params = Map.of("rids", List.of(entityRid));
      assertThat(seqs("UNWIND $rids AS rid MATCH (n:Chunk) WHERE elementId(n) = rid AND n.seq > 0 RETURN n.seq AS seq", params)).isEmpty();
      assertThat(seqs("UNWIND $rids AS rid MATCH (n:Chunk) WHERE n.seq > 0 AND elementId(n) = rid RETURN n.seq AS seq", params)).isEmpty();
      assertThat(seqs("UNWIND $rids AS rid MATCH (n:Chunk {seq: 9}) WHERE elementId(n) = rid RETURN n.seq AS seq", params)).isEmpty();
      assertThat(seqs("UNWIND $rids AS rid MATCH (n:Chunk) WHERE elementId(n) = rid OPTIONAL MATCH (n)-[:LINKS]->(m) RETURN n.seq AS seq",
          params)).isEmpty();
      assertThat(seqs("MATCH (e:Entity) WHERE e.seq = 9 WITH e MATCH (n:Chunk) WHERE id(n) = id(e) RETURN n.seq AS seq", Map.of())).isEmpty();
      // the same id as a literal, on the clause-by-clause path an OPTIONAL MATCH takes
      assertThat(seqs("MATCH (n:Chunk) WHERE elementId(n) = '" + entityRid + "' OPTIONAL MATCH (n)-[:LINKS]->(m) RETURN n.seq AS seq",
          Map.of())).isEmpty();
      // a label read per row
      assertThat(seqs("UNWIND $rids AS rid UNWIND ['Chunk', 'Entity'] AS label MATCH (n:$(label)) WHERE elementId(n) = rid "
          + "RETURN n.seq AS seq", params)).containsExactly(9);
    }

    // Regression: #13156
    @Test
    void anOptionalMatchOfTheLabelBindsNothingForARecordOfAnotherType() {
      try (final ResultSet rs = database.query("opencypher",
          "UNWIND $rids AS rid OPTIONAL MATCH (n:Chunk) WHERE elementId(n) = rid RETURN n IS NULL AS missing", Map.of("rids", List.of(entityRid)))) {
        assertThat(rs.next().<Boolean>getProperty("missing")).isTrue();
        assertThat(rs.hasNext()).isFalse();
      }
    }

    // Regression: #13156
    @ParameterizedTest
    @ValueSource(strings = { "", LegacySteps.FIRST_CLAUSE })
    void aWriteAfterTheMatchDoesNotReachARecordOfAnotherType(final String clauseBefore) {
      // the clause in front keeps the statements on the steps; without it the optimizer plans the MATCH
      final Map<String, Object> params = Map.of("rids", List.of(entityRid));
      database.transaction(() -> {
        database.command("opencypher",
            clauseBefore + "UNWIND $rids AS rid MATCH (n:Chunk) WHERE elementId(n) = rid SET n.touched = true", params);
        assertThat(seqs("MATCH (e:Entity) WHERE e.touched IS NOT NULL RETURN e.seq AS seq", Map.of())).isEmpty();

        database.command("opencypher",
            clauseBefore + "UNWIND $rids AS rid MATCH (n:Chunk) WHERE elementId(n) = rid DETACH DELETE n", params);
        assertThat(seqs("MATCH (e:Entity) RETURN e.seq AS seq ORDER BY seq", Map.of())).containsExactly(5, 9);
      });
    }

    // Regression: #13156
    @Test
    void aRecordThatCarriesTheLabelIsStillTheNode() {
      final Map<String, Object> params = Map.of("rids", List.of(chunkRid, subChunkRid, entityRid, bothRid));

      // a record of a subtype carries the label of its supertype, as in a scan of the type
      assertThat(seqs("UNWIND $rids AS rid MATCH (n:Chunk) WHERE elementId(n) = rid RETURN n.seq AS seq", params)).containsExactly(1, 2, 5);
      assertThat(seqs("UNWIND $rids AS rid MATCH (n:SubChunk) WHERE elementId(n) = rid RETURN n.seq AS seq", params)).containsExactly(2);
      assertThat(seqs("UNWIND $rids AS rid MATCH (n:Entity) WHERE elementId(n) = rid RETURN n.seq AS seq", params)).containsExactly(9, 5);
      assertThat(seqs("UNWIND $rids AS rid MATCH (n) WHERE elementId(n) = rid RETURN n.seq AS seq", params)).containsExactly(1, 2, 9, 5);
      assertThat(seqs("UNWIND $rids AS rid MATCH (n:Chunk) WHERE elementId(n) = rid AND n.seq > 1 RETURN n.seq AS seq", params))
          .containsExactly(2, 5);
      assertThat(seqs("UNWIND $rids AS rid MATCH (n:Chunk) WHERE elementId(n) = rid OPTIONAL MATCH (n)-[:LINKS]->(m) RETURN n.seq AS seq",
          params)).containsExactly(1, 2, 5);
    }

    // Regression: #13156
    @Test
    void severalLabelsAreStillEachRequiredOrAlternatives() {
      final Map<String, Object> params = Map.of("rids", List.of(chunkRid, entityRid, bothRid));
      assertThat(seqs("UNWIND $rids AS rid MATCH (n:Chunk:Entity) WHERE elementId(n) = rid RETURN n.seq AS seq", params)).containsExactly(5);
      assertThat(seqs("UNWIND $rids AS rid MATCH (n:Chunk|Entity) WHERE elementId(n) = rid RETURN n.seq AS seq", params))
          .containsExactly(1, 9, 5);
    }

    // Regression: #13156
    @Test
    void aNullOrInvalidIdAnswersNoRow() {
      final List<Object> rids = new ArrayList<>();
      rids.add(null);
      rids.add("not-an-id");
      rids.add("#99:99");
      rids.add(chunkRid);
      assertThat(seqs("UNWIND $rids AS rid MATCH (n:Chunk) WHERE elementId(n) = rid RETURN n.seq AS seq", Map.of("rids", rids)))
          .containsExactly(1);
    }

    private String rid(final String cypher) {
      try (final ResultSet rs = database.query("opencypher", cypher)) {
        return rs.next().getProperty("rid");
      }
    }

    private long numericId(final String rid) {
      try (final ResultSet rs = database.query("opencypher", "MATCH (n) WHERE elementId(n) = $rid RETURN id(n) AS id", Map.of("rid", rid))) {
        return ((Number) rs.next().getProperty("id")).longValue();
      }
    }

    private List<Integer> seqs(final String cypher, final Map<String, Object> params) {
      final List<Integer> out = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", cypher, params)) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          out.add(((Number) r.getProperty("seq")).intValue());
        }
      }
      return out;
    }
  }

  /**
   * Issue #10440: a Cypher pattern naming a TIMESERIES type used to match nothing, so {@code MATCH (e:Ev) RETURN count(e)}
   * answered 0 over a series SQL counts 2 samples in. Time-series samples are not graph nodes or relationships, so the
   * pattern now fails with an error naming the type instead of reporting that there is no data.
   */
  @Nested
  class TimeSeriesLabel {
    private static final String MESSAGE = "'Ev', a TIMESERIES type";

    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher-timeseries-label-10440");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.command("sqlscript", """
          CREATE TIMESERIES TYPE Ev TIMESTAMP ts PRECISION MILLISECOND TAGS (k STRING) FIELDS (v DOUBLE);
          INSERT INTO Ev SET ts = 1792396800000, k = 'a', v = 1.0;
          INSERT INTO Ev SET ts = 1792396860000, k = 'a', v = 2.0;
          """);
      database.getSchema().createVertexType("P");
      database.getSchema().createEdgeType("R");
      database.transaction(() -> database.command("cypher", "CREATE (:P {name: 'x'})-[:R]->(:P {name: 'y'})"));
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #10440
    @Test
    void sqlStillSeesTheSamples() {
      // the rows themselves, not count(*), whose cached counter is a separate path
      assertThat(drain(database.query("sql", "SELECT FROM Ev"))).hasSize(2);
    }

    // Regression: #10440
    @ParameterizedTest
    @ValueSource(strings = {
        // the queries of the issue: the count push-down and the plain scan
        "MATCH (e:Ev) RETURN count(e) AS n",
        "MATCH (e:Ev) RETURN e LIMIT 1",
        // inline properties and WHERE take the index/filter branches of the scan
        "MATCH (e:Ev {k: 'a'}) RETURN e",
        "MATCH (e:Ev) WHERE e.k = 'a' RETURN e",
        // hoisted into the pattern when parsed (LabelPredicateHoister), so planned as MATCH (e:Ev)
        "MATCH (e) WHERE e:Ev RETURN count(e) AS n",
        // the legacy (non-optimized) path
        "OPTIONAL MATCH (e:Ev) RETURN e",
        // a disjunction would silently drop the samples and answer the vertices only
        "MATCH (e:Ev|P) RETURN count(e) AS n",
        "MATCH (e:Ev:P) RETURN e",
        // the label is never scanned here, only checked on the expanded neighbor
        "MATCH (p:P)-[:R]->(e:Ev) RETURN count(*) AS n",
        // patterns inside expressions and subquery bodies
        "MATCH (p:P) WHERE (p)-->(:Ev) RETURN p",
        "MATCH (p:P) WHERE EXISTS { (p)-->(:Ev) } RETURN p",
        "MATCH (p:P) RETURN COUNT { (:Ev) } AS c",
        "MATCH (p:P) RETURN [(p)-->(e:Ev) | e] AS l",
        "CALL { MATCH (e:Ev) RETURN count(e) AS c } RETURN c",
        "MATCH (p:P) RETURN p.name AS n UNION MATCH (e:Ev) RETURN e.k AS n",
        // a relationship type naming the time-series type
        "MATCH ()-[r:Ev]->() RETURN count(r) AS n",
        // EXPLAIN plans the same statement
        "EXPLAIN MATCH (e:Ev) RETURN e"
    })
    void readPatternOnTimeSeriesTypeFails(final String query) {
      assertThatThrownBy(() -> drain(database.query("cypher", query)))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining(MESSAGE);
      // the command entry point plans the same way
      assertThatThrownBy(() -> drain(database.command("cypher", query)))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining(MESSAGE);
    }

    // Regression: #10440
    @ParameterizedTest
    @ValueSource(strings = {
        // the write clauses failed before too, but with an opaque message
        "MERGE (e:Ev {k: 'z'}) RETURN e",
        "CREATE (e:Ev {k: 'z'}) RETURN e",
        // patterns in a FOREACH body, and in a pattern predicate of a SET or a DELETE
        "MATCH (p:P) FOREACH (x IN [1] | MERGE (:Ev {k: 'z'}))",
        "MATCH (p:P) SET p.hasEv = EXISTS { (p)-->(:Ev) }",
        "MATCH (p:P) WITH p WHERE (p)-->(:Ev) DETACH DELETE p"
    })
    void writePatternOnTimeSeriesTypeFails(final String query) {
      assertThatThrownBy(() -> drain(database.command("cypher", query)))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining(MESSAGE);
      // refused before anything ran: the vertices are untouched
      assertThat(drain(database.query("cypher", "MATCH (p:P) WHERE p.hasEv IS NULL RETURN p"))).hasSize(2);
    }

    // Regression: #10440
    @Test
    void dynamicLabelNamingTimeSeriesTypeFails() {
      // only known when the row is evaluated, so the scan itself refuses the type
      assertThatThrownBy(() -> drain(database.query("cypher", "WITH 'Ev' AS l MATCH (n:$(l)) RETURN n")))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining(MESSAGE);
      assertThatThrownBy(() -> drain(database.query("cypher", "MATCH (n:$($l)) RETURN n", Map.of("l", "Ev"))))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining(MESSAGE);
      assertThatThrownBy(() -> drain(database.query("cypher", "WITH ['P', 'Ev'] AS l MATCH (n:$(l)) RETURN n")))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining(MESSAGE);
      assertThatThrownBy(() -> drain(database.command("cypher", "WITH ['Ev', 'P'] AS l MATCH (n:$(l)) RETURN n")))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining(MESSAGE);
    }

    // Regression: #10440
    @Test
    void cachedPlanIsRecheckedAfterTheTypeIsCreated() {
      // planned and cached while 'Later' names nothing: no rows, as for any unknown label
      assertThat(drain(database.query("cypher", "MATCH (e:Later) RETURN e"))).isEmpty();
      assertThat(drain(database.query("cypher", "MATCH (e:Later) RETURN e"))).isEmpty();

      database.command("sql", "CREATE TIMESERIES TYPE Later TIMESTAMP ts FIELDS (v DOUBLE)");

      assertThatThrownBy(() -> drain(database.query("cypher", "MATCH (e:Later) RETURN e")))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("'Later', a TIMESERIES type");
    }

    // Regression: #10440
    @Test
    void graphQueriesAreUnaffected() {
      assertThat(drain(database.query("cypher", "MATCH (p:P) RETURN p.name AS n ORDER BY n"))).hasSize(2);
      assertThat(drain(database.query("cypher", "MATCH (p:P)-[:R]->(q:P) RETURN count(*) AS n")).get(0).<Long>getProperty("n"))
          .isEqualTo(1L);
      // an unknown label still matches nothing, without an error
      assertThat(drain(database.query("cypher", "MATCH (n:DoesNotExist) RETURN n"))).isEmpty();
      // labels are case-sensitive, as type names are: 'ev' names no type, so it is an unknown label, not the time-series type
      assertThat(drain(database.query("cypher", "MATCH (n:ev) RETURN n"))).isEmpty();
      // a label check that stays a predicate (a negation is never hoisted into the pattern) asks about a bound vertex, and
      // the answer - no vertex carries the label - is correct
      assertThat(drain(database.query("cypher", "MATCH (p:P) WHERE NOT p:Ev RETURN p"))).hasSize(2);
    }

    private static List<Result> drain(final ResultSet rs) {
      try (rs) {
        final List<Result> rows = new ArrayList<>();
        while (rs.hasNext())
          rows.add(rs.next());
        return rows;
      }
    }
  }

  /**
   * Regression tests for item 1 of issue #6322: a two-pattern {@code MATCH} returned no rows at all when both
   * shared variables carried a label and at least one of those labels was written on the second pattern.
   * <p>
   * A variable repeated across patterns names one vertex, so the constraints of every occurrence apply to it -
   * {@code MATCH (a)-[:R]->(b), (a:Person)-[:S]->(c)} requires {@code a} to be a Person exactly as if the label
   * had been written on the first pattern. The logical plan kept only the first occurrence of each variable, so a
   * label written later was dropped. That alone would over-count; what made it answer <em>zero</em> is the
   * planner's admission rule, which asks whether every variable is labelled <em>somewhere</em>: a query labelling
   * its variables only on the second pattern was let into the optimizer, which then had no label for the anchor
   * and emitted a scan of the composite type name for "no labels" - {@code V}, a type the schema does not have.
   * <p>
   * Two things follow, and both are asserted here: the occurrences are merged, and a merged label set the
   * physical operators cannot represent - a conjunction, or a disjunction crossed with a further label - declines
   * the optimizer rather than scanning something else. The same merge applies to inline property maps, which were
   * dropped from a second occurrence for the same reason.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class MultiPatternSharedLabel extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.getSchema().createVertexType("Person");
        database.getSchema().createVertexType("Bot");
        database.getSchema().createVertexType("Comment");
        database.getSchema().createEdgeType("AUTHORED");
        database.getSchema().createEdgeType("MENTIONS");
        database.getSchema().createEdgeType("KNOWS");

        final MutableVertex p1 = database.newVertex("Person").set("k", "p1").save();
        final MutableVertex p2 = database.newVertex("Person").set("k", "p2").save();
        // The vertex that makes a dropped label visible: an author that is not a Person.
        final MutableVertex b1 = database.newVertex("Bot").set("k", "b1").save();
        final MutableVertex c1 = database.newVertex("Comment").set("k", "c1").save();
        final MutableVertex c2 = database.newVertex("Comment").set("k", "c2").save();

        c1.newEdge("AUTHORED", p1).save();
        c1.newEdge("MENTIONS", p2).save();
        c2.newEdge("AUTHORED", b1).save();
        c2.newEdge("MENTIONS", p2).save();
        p1.newEdge("KNOWS", p2).save();
        b1.newEdge("KNOWS", p2).save();
      });
    }

    // ===================================================================================================
    // the shape the issue reported: labels on the second pattern
    // ===================================================================================================

    // Regression: #6322
    /**
     * Both shared variables labelled on the second pattern. Only c1 qualifies: its author p1 is a Person, its
     * mentioned p2 is a Person, and p1 KNOWS p2 - while c2's author b1 is a Bot.
     */
    @Test
    void bothSharedVariablesLabelledOnTheSecondPattern() {
      assertThat(rowCountOf(
          "MATCH (p1)-[:KNOWS]->(p2), (p1:Person)<-[:AUTHORED]-(c:Comment)-[:MENTIONS]->(p2:Person) RETURN c")).isEqualTo(1);
    }

    // Regression: #6322
    /** One label on each pattern: the same single vertex satisfies both, whichever pattern wrote which. */
    @Test
    void oneLabelOnEachPattern() {
      assertThat(rowCountOf(
          "MATCH (p1)-[:KNOWS]->(p2:Person), (p1:Person)<-[:AUTHORED]-(c:Comment)-[:MENTIONS]->(p2) RETURN c")).isEqualTo(1);
      assertThat(rowCountOf(
          "MATCH (p1:Person)-[:KNOWS]->(p2), (p1)<-[:AUTHORED]-(c:Comment)-[:MENTIONS]->(p2:Person) RETURN c")).isEqualTo(1);
    }

    // Regression: #6322
    /** The spelling that always worked, kept as the reference the three above have to agree with. */
    @Test
    void bothLabelsOnTheFirstPattern() {
      assertThat(rowCountOf(
          "MATCH (p1:Person)-[:KNOWS]->(p2:Person), (p1)<-[:AUTHORED]-(c:Comment)-[:MENTIONS]->(p2) RETURN c")).isEqualTo(1);
    }

    // Regression: #6322
    /** One labelled variable and one that is never labelled: the Bot author is not excluded, so both comments match. */
    @Test
    void onlyOneOfTheSharedVariablesIsLabelled() {
      assertThat(rowCountOf(
          "MATCH (p1)-[:KNOWS]->(p2), (p1)<-[:AUTHORED]-(c:Comment)-[:MENTIONS]->(p2:Person) RETURN c")).isEqualTo(2);
      assertThat(rowCountOf(
          "MATCH (p1)-[:KNOWS]->(p2), (p1:Bot)<-[:AUTHORED]-(c:Comment)-[:MENTIONS]->(p2) RETURN c")).isEqualTo(1);
    }

    // Regression: #6322
    /** Separate MATCH clauses share their variables the same way two comma-separated patterns do. */
    @Test
    void theLabelIsMergedAcrossMatchClausesToo() {
      assertThat(rowCountOf(
          "MATCH (p1)-[:KNOWS]->(p2) MATCH (p1:Person)<-[:AUTHORED]-(c:Comment)-[:MENTIONS]->(p2:Person) RETURN c"))
          .isEqualTo(1);
    }

    // Regression: #6322
    /**
     * The merged-label gate declines a plan in which a pattern node no relationship reaches has no label, and so does the planner
     * gate one step earlier. An unlabelled node a relationship reaches is admitted by both (issue #11904), and the optimizer
     * plans it when a labelled node offers the pattern an index to start from, reaching the unlabelled one by an expansion that
     * accepts any vertex. A pattern with no labelled node starts from a scan of every vertex (issue #15730), any other from
     * the index or the scan of a labelled one.
     */
    @Test
    void anUnlabelledNodeIsPlannedByTheOptimizer() {
      assertThat(explainOf("MATCH (a:Person)-[:KNOWS]->(b) RETURN b.k")).contains("NodeByLabelScan(a:Person)");
      assertThat(explainOf("MATCH (a:Person)-[:KNOWS]->() RETURN a.k")).contains("NodeByLabelScan(a:Person)");
      assertThat(explainOf("MATCH (a)-[:KNOWS]->(b:Person) RETURN b.k")).contains("NodeByLabelScan(b:Person)");
      assertThat(explainOf("MATCH (a)-[:KNOWS]->(b) RETURN b.k")).contains("Cost-Based Query Optimizer").contains("AllNodesScan(a)");
      assertThat(explainOf("MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN b.k")).contains("Cost-Based Query Optimizer");

      database.command("sql", "CREATE PROPERTY Person.k STRING");
      database.command("sql", "CREATE INDEX ON Person (k) UNIQUE");
      assertThat(explainOf("MATCH (a:Person {k: 'p1'})-[:KNOWS]->(b) RETURN b.k")).contains("Cost-Based Query Optimizer");
      assertThat(explainOf("MATCH (a)-[:KNOWS]->(b:Person) WHERE b.k < 'p3' RETURN a.k")).contains("Cost-Based Query Optimizer")
          .contains("NodeIndexRangeScan(b:Person)");
      assertThat(rowCountOf("MATCH (a)-[:KNOWS]->(b:Person) WHERE b.k < 'p3' RETURN a.k")).isEqualTo(2);
      assertThat(explainOf("MATCH (a:Person {k: 'p1'})-[:KNOWS]->(b), (c) RETURN b.k")).contains("Cost-Based Query Optimizer")
          .contains("NodeIndexSeek(a:Person)").contains("AllNodesScan(c)");
    }

    // Regression: #6322
    /** The merged label is the one the anchor scan uses, rather than the "no labels" composite name. */
    @Test
    void theMergedLabelReachesTheAnchorScan() {
      final String plan = explainOf(
          "MATCH (p1)-[:KNOWS]->(p2), (p1:Person)<-[:AUTHORED]-(c:Comment)-[:MENTIONS]->(p2:Person) RETURN c");
      assertThat(plan).contains("NodeByLabelScan(p1:Person)");
      assertThat(plan).doesNotContain(":V)");
    }

    // ===================================================================================================
    // merged sets the physical operators cannot represent
    // ===================================================================================================

    // Regression: #6322
    /**
     * Two different labels on one variable merge into a conjunction, which the composite type name a scan would
     * use does not stand for - a vertex labelled {@code Person:Bot:Admin} carries type {@code Admin~Bot~Person},
     * which does not extend {@code Bot~Person}. The optimizer finds the node by one label and tests the other
     * (#15593): no vertex here is both, so no row.
     */
    @Test
    void aConjunctionArrivedAtByMergingAsksForBothLabels() {
      final String pattern = "MATCH (p1:Person)-[:KNOWS]->(p2:Person), (p1:Bot)<-[:AUTHORED]-(c:Comment)-[:MENTIONS]->(p2)";
      assertThat(explainOf(pattern + " RETURN c")).contains("Cost-Based Query Optimizer");
      assertThat(rowCountOf(pattern + " RETURN c")).isEqualTo(0);
    }

    // Regression: #6322
    /**
     * A disjunction crossed with a further label is not a shape one {@code LogicalNode} can hold - it carries one
     * flag for the whole list - and is not flattened into something that means neither: here the further label is
     * one of the alternatives, and implies them.
     */
    @Test
    void aDisjunctionCrossedWithAFurtherLabelAsksForBoth() {
      final String pattern = "MATCH (p1:Person|Bot)-[:KNOWS]->(p2:Person), (p1:Person)<-[:AUTHORED]-(c:Comment)-[:MENTIONS]->(p2)";
      assertThat(explainOf(pattern + " RETURN c")).contains("Cost-Based Query Optimizer");
      assertThat(rowCountOf(pattern + " RETURN c")).isEqualTo(1);

      // A label that is none of the alternatives: a node needs one of them and the label
      database.transaction(() -> database.command("opencypher", "CREATE (:Bot:Tester {name: 'both'}), (:Tester {name: 'neither'})"));
      for (final String both : new String[] { "MATCH (n:Person|Bot), (n:Tester)", "MATCH (n:Tester) MATCH (n:Person|Bot)" }) {
        assertThat(explainOf(both + " RETURN n")).contains("Cost-Based Query Optimizer");
        assertThat(rowCountOf(both + " RETURN n")).as(both).isEqualTo(1);
      }
    }

    // Regression: #6322
    /** The same label written twice is one constraint, not a conjunction, and stays on the optimized path. */
    @Test
    void theSameLabelOnBothPatternsIsStillOneLabel() {
      final String pattern = "MATCH (p1:Person)-[:KNOWS]->(p2:Person), (p1:Person)<-[:AUTHORED]-(c:Comment)-[:MENTIONS]->(p2)";
      assertThat(explainOf(pattern + " RETURN c")).contains("Cost-Based Query Optimizer");
      assertThat(rowCountOf(pattern + " RETURN c")).isEqualTo(1);
    }

    // Regression: #6322
    /**
     * And so is the same <em>disjunction</em> written twice: it intersects with itself, so the merge has nothing
     * to fold in and the result is a shape one node can still express. Taking the union blindly would reach the
     * same list of labels and then decline a query the operators can perfectly well run.
     */
    @Test
    void theSameDisjunctionOnBothPatternsIsStillOneConstraint() {
      final String pattern =
          "MATCH (p1:Person|Bot)-[:KNOWS]->(p2:Person), (p1:Person|Bot)<-[:AUTHORED]-(c:Comment)-[:MENTIONS]->(p2)";
      assertThat(rowCountOf(pattern + " RETURN c")).isEqualTo(2);

      // Widening one of the two IS a new constraint - (A|B) AND (A|B|C) is (A|B), not the union - so that one
      // is not flattened into a disjunction over all three.
      final String widened =
          "MATCH (p1:Person|Bot)-[:KNOWS]->(p2:Person), (p1:Person|Bot|Comment)<-[:AUTHORED]-(c:Comment)-[:MENTIONS]->(p2)";
      assertThat(explainOf(widened + " RETURN c")).contains("Cost-Based Query Optimizer");
      assertThat(rowCountOf(widened + " RETURN c")).isEqualTo(2);
    }

    // Regression: #6322
    /**
     * The order the alternatives are written in is not a constraint the pattern expresses, so
     * {@code (p1:Person|Bot)} and {@code (p1:Bot|Person)} are one disjunction and the merge is still a no-op.
     * Comparing the two lists for equality rather than as sets would decline the query for its spelling.
     */
    @Test
    void theSameDisjunctionWrittenInEitherOrderIsStillOneConstraint() {
      final String pattern =
          "MATCH (p1:Person|Bot)-[:KNOWS]->(p2:Person), (p1:Bot|Person)<-[:AUTHORED]-(c:Comment)-[:MENTIONS]->(p2)";
      assertThat(rowCountOf(pattern + " RETURN c")).isEqualTo(2);
      assertThat(rowCountOf(pattern + " RETURN c")).isEqualTo(rowCountOf(
          "MATCH (p1:Person|Bot)-[:KNOWS]->(p2:Person), (p1:Person|Bot)<-[:AUTHORED]-(c:Comment)-[:MENTIONS]->(p2) RETURN c"));
    }

    // ===================================================================================================
    // inline property maps, dropped from a later occurrence by the same rule
    // ===================================================================================================

    // Regression: #6322
    /** A property map on the second occurrence of a variable constrains the same vertex the first one bound. */
    @Test
    void anInlinePropertyMapOnASecondOccurrenceIsApplied() {
      assertThat(rowCountOf(
          "MATCH (p1:Person)-[:KNOWS]->(p2:Person), (p1 {k:'p1'})<-[:AUTHORED]-(c:Comment)-[:MENTIONS]->(p2) RETURN c"))
          .isEqualTo(1);
      assertThat(rowCountOf(
          "MATCH (p1:Person)-[:KNOWS]->(p2:Person), (p1 {k:'p2'})<-[:AUTHORED]-(c:Comment)-[:MENTIONS]->(p2) RETURN c"))
          .isEqualTo(0);
    }

    // Regression: #6322
    /** Two occurrences pinning the same property to different values is a contradiction, not the last one written. */
    @Test
    void twoOccurrencesPinningOnePropertyKeepBothComparisons() {
      assertThat(rowCountOf(
          "MATCH (p1:Person {k:'p1'})-[:KNOWS]->(p2:Person), (p1 {k:'p2'})<-[:AUTHORED]-(c:Comment)-[:MENTIONS]->(p2) RETURN c"))
          .isEqualTo(0);
      assertThat(rowCountOf(
          "MATCH (p1:Person {k:'p1'})-[:KNOWS]->(p2:Person), (p1 {k:'p1'})<-[:AUTHORED]-(c:Comment)-[:MENTIONS]->(p2) RETURN c"))
          .isEqualTo(1);
    }

    // ===================================================================================================
    // helpers
    // ===================================================================================================

    private int rowCountOf(final String query) {
      int count = 0;
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          rs.next();
          count++;
        }
      }
      return count;
    }

    /** The rendered execution plan of {@code EXPLAIN <query>}. */
    private String explainOf(final String query) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
        assertThat(rs.hasNext()).as(query).isTrue();
        return rs.next().getProperty("executionPlanAsString");
      }
    }
  }

  /**
   * Regression test for GitHub issue #13452 (grouped under #13665): a label predicate ({@code c:Chunk}) is a boolean expression,
   * so it may be the left operand of {@code IS [NOT] NULL} and of {@code IN}. Both were refused with "Unexpected input 'IS'" /
   * "'IN'" while the parenthesised form {@code (c:Chunk) IS NULL} was accepted. The expected values are the ones Neo4j 5.26
   * answers.
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class LabelPredicateOperand extends TestHelper {
    @BeforeEach
    void createGraph() {
      database.transaction(() -> database.command("opencypher", "CREATE (:Chunk {id: 1}), (:Record {id: 2})").close());
    }

    private List<Object> column(final String query, final String column) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          values.add(rs.next().getProperty(column));
      }
      return values;
    }

    // Regression: #13452
    @Test
    void isNullOfALabelPredicateInAProjection() {
      assertThat(column("MATCH (c) RETURN c.id AS id, c:Chunk IS NULL AS r ORDER BY id", "r")).containsExactly(false, false);
    }

    // Regression: #13452
    @Test
    void isNotNullOfALabelPredicateInAProjection() {
      assertThat(column("MATCH (c) RETURN c.id AS id, c:Chunk IS NOT NULL AS r ORDER BY id", "r")).containsExactly(true, true);
    }

    // Regression: #13452
    @Test
    void isNotNullOfALabelPredicateInAWhere() {
      assertThat(column("MATCH (c) WHERE c:Chunk IS NOT NULL RETURN c.id AS id ORDER BY id", "id")).containsExactly(1, 2);
    }

    // Regression: #13452
    @Test
    void isNullOfALabelPredicateInAWhere() {
      assertThat(column("MATCH (c) WHERE c:Chunk IS NULL RETURN c.id AS id ORDER BY id", "id")).isEmpty();
    }

    // Regression: #13452
    @Test
    void inOfALabelPredicateInAProjection() {
      assertThat(column("MATCH (c) RETURN c.id AS id, c:Chunk IN [true] AS r ORDER BY id", "r")).containsExactly(true, false);
    }

    // Regression: #13452
    @Test
    void inOfALabelPredicateInAWhere() {
      assertThat(column("MATCH (c) WHERE c:Chunk IN [true] RETURN c.id AS id ORDER BY id", "id")).containsExactly(1);
      assertThat(column("MATCH (c) WHERE c:Chunk IN [false] RETURN c.id AS id ORDER BY id", "id")).containsExactly(2);
    }

    // Regression: #13452
    @Test
    void theLabelPredicateOfANullIsNull() {
      // a label test on null is null, so IS NULL is the one place where the predicate and its operand differ
      assertThat(column("OPTIONAL MATCH (c:Missing) RETURN c:Chunk IS NULL AS r", "r")).containsExactly(true);
      assertThat(column("OPTIONAL MATCH (c:Missing) RETURN c:Chunk IS NOT NULL AS r", "r")).containsExactly(false);
    }

    // Regression: #13452
    @Test
    void theOperandKeepsEveryFormOfTheLabelExpression() {
      assertThat(column("MATCH (c) RETURN c.id AS id, c:Chunk|Record IN [true] AS r ORDER BY id", "r")).containsExactly(true, true);
      assertThat(column("MATCH (c) RETURN c.id AS id, c:!Chunk IN [true] AS r ORDER BY id", "r")).containsExactly(false, true);
      assertThat(column("MATCH (c) RETURN c.id AS id, c IS Chunk IN [true] AS r ORDER BY id", "r")).containsExactly(true, false);
      assertThat(column("MATCH (c) RETURN c.id AS id, c IS Chunk IS NOT NULL AS r ORDER BY id", "r")).containsExactly(true, true);
    }

    // Regression: #13452
    @Test
    void theOperandCombinesWithBooleanOperatorsAndComparisons() {
      assertThat(column("MATCH (c) WHERE c:Chunk IS NOT NULL AND c.id > 1 RETURN c.id AS id ORDER BY id", "id")).containsExactly(2);
      assertThat(column("MATCH (c) WHERE NOT c:Chunk IN [true] RETURN c.id AS id ORDER BY id", "id")).containsExactly(2);
      assertThat(column("MATCH (c) RETURN c.id AS id, (c:Chunk IN [true]) = true AS r ORDER BY id", "r")).containsExactly(true, false);
      assertThat(column("MATCH (c) RETURN c.id AS id, CASE WHEN c:Chunk IN [true] THEN 'y' ELSE 'n' END AS r ORDER BY id", "r"))
          .containsExactly("y", "n");
    }

    // Regression: #13452
    @Test
    void theFormsThatAlreadyWorkedAreUnchanged() {
      assertThat(column("MATCH (c) RETURN c.id AS id, (c:Chunk) IS NULL AS r ORDER BY id", "r")).containsExactly(false, false);
      assertThat(column("MATCH (c) RETURN c.id AS id, c:Chunk = true AS r ORDER BY id", "r")).containsExactly(true, false);
      assertThat(column("MATCH (c) RETURN c.id AS id, c:Chunk AS r ORDER BY id", "r")).containsExactly(true, false);
      assertThat(column("MATCH (c) WHERE c:Chunk RETURN c.id AS id ORDER BY id", "id")).containsExactly(1);
      assertThat(column("MATCH (c) WHERE c.id IS NOT NULL RETURN c.id AS id ORDER BY id", "id")).containsExactly(1, 2);
    }

    // Regression: #13452
    @Test
    void aSecondPredicateOnAnythingButALabelPredicateIsStillRefused() {
      assertThatThrownBy(() -> database.query("opencypher", "MATCH (c) RETURN c.id IS NULL IS NULL AS r").close())
          .isInstanceOf(CommandParsingException.class);
      assertThatThrownBy(() -> database.query("opencypher", "MATCH (c) RETURN c.id IN [1] IN [true] AS r").close())
          .isInstanceOf(CommandParsingException.class);
      assertThatThrownBy(() -> database.query("opencypher", "MATCH (c) WHERE c.id IS NULL IS NOT NULL RETURN c.id AS r").close())
          .isInstanceOf(CommandParsingException.class);
      assertThatThrownBy(() -> database.query("opencypher", "MATCH (c) RETURN c.id IS NULL IN [true] AS r").close())
          .isInstanceOf(CommandParsingException.class);
      assertThatThrownBy(() -> database.query("opencypher", "RETURN 'a' IS NORMALIZED IS NULL AS r").close())
          .isInstanceOf(CommandParsingException.class);
      assertThatThrownBy(() -> database.query("opencypher", "MATCH (c) RETURN c:Chunk IS NULL IS NULL AS r").close())
          .isInstanceOf(CommandParsingException.class);
    }

    // Regression: #13452
    @Test
    void theNullAndNormalFormPredicatesAreUnchanged() {
      assertThat(column("MATCH (c) RETURN c.id AS id, c.missing IS NULL AS r ORDER BY id", "r")).containsExactly(true, true);
      assertThat(column("RETURN 'a' IS NORMALIZED AS r", "r")).containsExactly(true);
      assertThat(column("RETURN 'a' IS NOT NFC NORMALIZED AS r", "r")).containsExactly(false);
    }
  }

  /**
   * Issue #12337: after a collapsing projection that renames a variable ({@code RETURN n AS m, count(*) AS c}), an ORDER BY
   * label check of that variable ({@code ORDER BY n:A}, {@code ORDER BY n:$(expr)}) failed with "UndefinedVariable", while
   * {@code ORDER BY n.name} in the same position sorted on {@code m.name}. The label check is re-pointed at the output column
   * the same way: its subject and every dynamic label expression are rewritten, its labels, operator and predicate kept.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class OrderByLabelCheckAfterProjection extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (:A {name:'a', kind:'C'}), (:B {name:'b', kind:'B'}), (:C {name:'c', kind:'A'}), (:A:B {name:'ab', kind:'C'})").close());
    }

    private List<Object> names(final String query) {
      final List<Object> out = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          out.add(rs.next().getProperty("name"));
      }
      return out;
    }

    // Regression: #12337
    @Test
    void staticLabelCheckAfterAggregationSortsOnTheProjectedColumn() {
      assertThat(names("MATCH (n) RETURN n.name AS name, n AS m, count(*) AS c ORDER BY n:A DESC, name"))
          .containsExactly("a", "ab", "b", "c");
      assertThat(names("MATCH (n) RETURN n.name AS name, n AS m, count(*) AS c ORDER BY n:A ASC, name"))
          .containsExactly("b", "c", "a", "ab");
    }

    // Regression: #12337
    @Test
    void dynamicLiteralLabelCheckAfterAggregationSortsOnTheProjectedColumn() {
      assertThat(names("MATCH (n) RETURN n.name AS name, n AS m, count(*) AS c ORDER BY n:$('B') DESC, name"))
          .containsExactly("ab", "b", "a", "c");
    }

    // Regression: #12337
    @Test
    void dynamicLabelReadingThePropertyOfTheRenamedVariableIsRewrittenToo() {
      // n:$(n.kind): only 'b' (label B, kind B) carries the label its own kind names, so n.kind must follow n to m as well
      assertThat(names("MATCH (n) RETURN n.name AS name, n AS m, count(*) AS c ORDER BY n:$(n.kind) DESC, name"))
          .containsExactly("b", "a", "ab", "c");
      assertThat(names("MATCH (n) RETURN n.name AS name, n AS m, count(*) AS c ORDER BY n:$(n.kind) ASC, name"))
          .containsExactly("a", "ab", "c", "b");
    }

    // Regression: #12337
    @Test
    void disjunctionAndLabelExpressionKeepTheirOperator() {
      assertThat(names("MATCH (n) RETURN n.name AS name, n AS m, count(*) AS c ORDER BY n:B|C DESC, name"))
          .containsExactly("ab", "b", "c", "a");
      assertThat(names("MATCH (n) RETURN n.name AS name, n AS m, count(*) AS c ORDER BY n:A&!B DESC, name"))
          .containsExactly("a", "ab", "b", "c");
    }

    // Regression: #12337
    @Test
    void distinctProjectionAndWithClauseResolveTheSameWay() {
      assertThat(names("MATCH (n) RETURN DISTINCT n.name AS name, n AS m ORDER BY n:A DESC, name"))
          .containsExactly("a", "ab", "b", "c");
      assertThat(names("MATCH (n) WITH n.name AS name, n AS m, count(*) AS c ORDER BY n:A DESC, name RETURN name"))
          .containsExactly("a", "ab", "b", "c");
    }

    // Regression: #12337
    /**
     * The same gap, one node type over: every predicate or value node the base rewriter did not descend into stranded a
     * reference to the renamed variable, and the ORDER BY failed as an undefined variable.
     */
    @Test
    void predicatesAndValueNodesOverTheRenamedVariableAreRewrittenToo() {
      final String prefix = "MATCH (n) RETURN n.name AS name, n AS m, count(*) AS c ORDER BY ";
      assertThat(names(prefix + "n.kind IS NULL, name")).containsExactly("a", "ab", "b", "c");
      assertThat(names(prefix + "n.kind IN ['A', 'B'] DESC, name")).containsExactly("b", "c", "a", "ab");
      assertThat(names(prefix + "n.name STARTS WITH 'a' DESC, name")).containsExactly("a", "ab", "b", "c");
      assertThat(names(prefix + "n.name =~ '.b' DESC, name")).containsExactly("ab", "a", "b", "c");
      assertThat(names(prefix + "CASE WHEN n:C THEN 0 WHEN n.kind = 'B' THEN 1 ELSE 2 END, name")).containsExactly("c", "b", "a", "ab");
      assertThat(names(prefix + "CASE n.kind WHEN 'A' THEN 0 ELSE 1 END, name")).containsExactly("c", "a", "ab", "b");
      assertThat(names(prefix + "CASE n.kind WHEN > 'A' THEN 0 ELSE 1 END, name")).containsExactly("a", "ab", "b", "c");
      assertThat(names(prefix + "[n.kind, n.name][0], name")).containsExactly("c", "b", "a", "ab");
      assertThat(names(prefix + "{k: n.kind}.k, name")).containsExactly("c", "b", "a", "ab");
      assertThat(names(prefix + "n.kind[0..1], name")).containsExactly("c", "b", "a", "ab");
      assertThat(names(prefix + "labels(n)[0], name")).containsExactly("a", "ab", "b", "c");
      assertThat(names(prefix + "NOT n:A, name")).containsExactly("a", "ab", "b", "c");
      assertThat(names(prefix + "n:A AND n:B DESC, name")).containsExactly("ab", "a", "b", "c");
      assertThat(names(prefix + "n:C XOR n.kind = 'B' DESC, name")).containsExactly("b", "c", "a", "ab");
      assertThat(names(prefix + "n {k: n.kind}.k, name")).containsExactly("c", "b", "a", "ab");
      assertThat(names(prefix + "n {.kind}.kind, name")).containsExactly("c", "b", "a", "ab");
    }

    // Regression: #12337
    @Test
    void scopedExpressionsRewriteOnlyWhatTheirLocalVariableDoesNotShadow() {
      final String prefix = "MATCH (n) RETURN n.name AS name, n AS m, count(*) AS c ORDER BY ";
      assertThat(names(prefix + "[x IN [n.kind] | x + n.name][0], name")).containsExactly("c", "b", "a", "ab");
      assertThat(names(prefix + "any(x IN [n.kind] WHERE x = 'A') DESC, name")).containsExactly("c", "a", "ab", "b");
      assertThat(names(prefix + "reduce(s = n.kind, x IN [n.name] | s + x), name")).containsExactly("c", "b", "a", "ab");
      // the local n shadows the projected n: it is the list element, not the node, so nothing is rewritten and nothing fails
      assertThat(names(prefix + "size([n IN [1, 2] | n]), name")).containsExactly("a", "ab", "b", "c");
      // the local m would capture the column n is projected as: the list is outside the scope and still follows n to m
      assertThat(names(prefix + "[m IN [n.kind] | m][0], name")).containsExactly("c", "b", "a", "ab");
      // ... while a reference to the outer n inside that scope is left as written and reported, never read from the local m
      assertThatThrownBy(() -> names(prefix + "[m IN [1] | n.kind][0], name")).hasMessageContaining("n");
    }

    // Regression: #12337
    /**
     * A quoted binder ({@code `n`}) used to be kept with its backticks while the body's references are decoded, so the local
     * bound a different name than the body read: the evaluation missed it, and the shadowing guard did not see that {@code `n`}
     * shadows the projected {@code n}.
     */
    @Test
    void aQuotedBinderIsTheSameVariableItsBodyReads() {
      assertThat(column("RETURN [`x` IN [1, 2] | x * 10] AS v")).containsExactly(List.of(10L, 20L));
      assertThat(column("RETURN any(`x` IN [1, 2] WHERE x = 2) AS v")).containsExactly(true);
      assertThat(column("RETURN reduce(`s` = 0, `x` IN [1, 2, 3] | s + x) AS v")).containsExactly(6L);
      assertThat(column("MATCH (`n` {name:'a'}) RETURN `n` {.kind}.kind AS v")).containsExactly("C");
      assertThat(column("RETURN allReduce(`s` = 0, `x` IN [1, 2] | s + x, s < 10) AS v")).containsExactly(true);
      assertThat(column("MATCH (n {name:'a'}) WITH n, 7 AS `k` RETURN n {`k`}.k AS v")).containsExactly(7L);
      database.transaction(() -> database.command("opencypher", "MATCH (a {name:'a'}), (b {name:'b'}) CREATE (a)-[:R]->(b)").close());
      assertThat(column("MATCH (a {name:'a'}) RETURN [`p` = (a)-[:R]->() | length(p)] AS v")).containsExactly(List.of(1L));

      // The local `n` shadows the projected n: the sort key is the constant 'z', so the rows keep the name order
      assertThat(names("MATCH (n) RETURN n.name AS name, n AS m, count(*) AS c ORDER BY [`n` IN [{kind:'z'}] | n.kind][0], name"))
          .containsExactly("a", "ab", "b", "c");
    }

    private List<Object> column(final String query) {
      final List<Object> out = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          out.add(rs.next().getProperty("v"));
      }
      return out;
    }

    // Regression: #12337
    @Test
    void aLabelCheckOfAVariableTheProjectionDroppedIsStillRefused() {
      database.transaction(() -> database.command("opencypher", "MATCH (a {name:'a'}), (b {name:'b'}) CREATE (a)-[:R]->(b)").close());
      assertThatThrownBy(() -> names("MATCH (n)-[:R]->(x) RETURN n.name AS name, count(*) AS c ORDER BY x:B DESC"))
          .hasMessageContaining("x");
    }

    // Regression: #12337
    @Test
    void rewriterRebuildsSubjectAndDynamicLabelsAndKeepsTheRest() {
      final ExpressionRewriter substituter = new ProjectedExpressionSubstituter(Map.of("n", "m"), Map.of("n", "m"));

      final LabelCheckExpression check = new LabelCheckExpression(new VariableExpression("n"), List.of("A"),
          List.of(new VariableExpression("n")), LabelCheckExpression.LabelOperator.OR, "n:A|$(n)");
      final Object rewritten = substituter.rewrite(check);

      assertThat(rewritten).isInstanceOf(LabelCheckExpression.class).isNotSameAs(check);
      final LabelCheckExpression result = (LabelCheckExpression) rewritten;
      assertThat(((VariableExpression) result.getVariableExpression()).getVariableName()).isEqualTo("m");
      assertThat(((VariableExpression) result.getDynamicLabels().getFirst()).getVariableName()).isEqualTo("m");
      assertThat(result.getLabels()).containsExactly("A");
      assertThat(result.getOperator()).isEqualTo(LabelCheckExpression.LabelOperator.OR);
      assertThat(result.getText()).isEqualTo("n:A|$(n)");

      // Nothing to rewrite: the very same instance comes back
      final LabelCheckExpression untouched = new LabelCheckExpression(new VariableExpression("x"), List.of("A"),
          List.of((Expression) new LiteralExpression("B", "'B'")), LabelCheckExpression.LabelOperator.AND, "x:A:$('B')");
      assertThat(substituter.rewrite(untouched)).isSameAs(untouched);
      assertThat(substituter.rewrite(untouched)).isInstanceOf(BooleanExpression.class);
    }
  }
}
