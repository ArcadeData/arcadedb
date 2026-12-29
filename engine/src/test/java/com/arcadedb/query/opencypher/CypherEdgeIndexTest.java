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
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.olap.GraphAnalyticalView;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.query.opencypher.paths.BothPaths;
import com.arcadedb.query.sql.executor.ExecutionPlan;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Cypher lookups through relationship (edge) indexes.
 * <p>
 * Each nested class holds the regression tests of the GitHub issue its name carries.
 */
class CypherEdgeIndexTest {
  /**
   * Reproduction for GitHub issue #740 (Locstat).
   * <p>
   * OpenCypher queries that filter on an edge type's indexed properties via a WHERE clause do not use
   * the composite index on the edge type - they fall back to a full vertex scan + edge expansion, while
   * the equivalent SQL query uses the index.
   * <pre>
   *   MATCH ()-[t:TRANSFER]->()
   *   WHERE t.transactionId='74529884' and t.date=date('2026-02-28')
   *   RETURN t
   * </pre>
   */
  @Nested
  class Issue740EdgeIndexWhereClause {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/issue-740-edge-index-where").create();

      database.getSchema().createVertexType("Account");
      final var transfer = database.getSchema().createEdgeType("TRANSFER");
      transfer.createProperty("transactionId", Type.STRING);
      transfer.createProperty("date", Type.DATE);
      // Composite index on the edge type, mirroring the client's TRANSFER_PK on (transactionId, date).
      database.getSchema().buildTypeIndex("TRANSFER", new String[] { "transactionId", "date" })
          .withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(false).create();

      database.transaction(() -> {
        final MutableVertex a = database.newVertex("Account").set("name", "A").save();
        final MutableVertex b = database.newVertex("Account").set("name", "B").save();

        // The one edge the client expects to find.
        a.newEdge("TRANSFER", b).set("transactionId", "74529884").set("date", "2026-02-28").save();

        // A pile of noise edges between the same two accounts and other accounts, so a full scan is
        // clearly distinguishable from a single-key index lookup by the profiled row counts.
        for (int i = 0; i < 500; i++) {
          final MutableVertex c = database.newVertex("Account").set("name", "N" + i).save();
          // %02d: a single-digit day ("2026-01-1") is not a valid ISO date, and until issue #8090 it was silently
          // stored as NULL instead of being refused, so a third of this noise carried no date at all.
          a.newEdge("TRANSFER", c).set("transactionId", "T" + i).set("date", "2026-01-%02d".formatted(1 + (i % 28))).save();
          c.newEdge("TRANSFER", b).set("transactionId", "S" + i).set("date", "2026-03-%02d".formatted(1 + (i % 28))).save();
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

    @Test
    void whereClauseOnEdgeReturnsCorrectResult() {
      // Correctness first: the query must return exactly the one matching edge.
      try (final ResultSet rs = database.query("opencypher",
          "MATCH ()-[t:TRANSFER]->() WHERE t.transactionId='74529884' AND t.date=date('2026-02-28') RETURN t")) {
        int count = 0;
        while (rs.hasNext()) {
          final Result r = rs.next();
          assertThat((String) ((Edge) r.getProperty("t")).get("transactionId")).isEqualTo("74529884");
          count++;
        }
        assertThat(count).isEqualTo(1);
      }
    }

    @Test
    void whereClauseOnEdgeUsesIndex() {
      final ResultSet rs = database.query("opencypher",
          "PROFILE MATCH ()-[t:TRANSFER]->() WHERE t.transactionId='74529884' AND t.date=date('2026-02-28') RETURN t");
      while (rs.hasNext())
        rs.next();
      final ExecutionPlan plan = rs.getExecutionPlan().get();
      final String planString = plan.prettyPrint(0, 2);
      rs.close();

      // The plan must be driven from the edge type's index, not a full vertex scan + edge expansion.
      assertThat(planString).contains("MATCH EDGE BY INDEX");
      assertThat(planString).contains("index: ");
      // And it must NOT fall back to expanding every edge (the pre-fix behaviour showed a MATCH
      // RELATIONSHIP scanning 1001 edges).
      assertThat(planString).doesNotContain("traversal: standard");
    }

    @Test
    void inlineDirectionsAndCorrectnessMatchWhereForm() {
      // Sanity across the shapes the optimization must not silently change: the incoming-direction form
      // must return the same single edge (found from its IN endpoint) as the SQL reference.
      try (final ResultSet rs = database.query("opencypher",
          "MATCH ()<-[t:TRANSFER]-() WHERE t.transactionId='74529884' AND t.date=date('2026-02-28') RETURN t")) {
        int count = 0;
        while (rs.hasNext()) {
          assertThat((String) ((Edge) rs.next().getProperty("t")).get("transactionId")).isEqualTo("74529884");
          count++;
        }
        assertThat(count).isEqualTo(1);
      }
    }

    @Test
    void parameterizedValuesUseIndexAndReturnCorrectResult() {
      // Parameters are row-independent, so they must drive the same index seek as literals.
      final Map<String, Object> params = new HashMap<>();
      params.put("tx", "74529884");
      try (final ResultSet rs = database.query("opencypher",
          "MATCH ()-[t:TRANSFER]->() WHERE t.transactionId=$tx AND t.date=date('2026-02-28') RETURN t", params)) {
        int count = 0;
        while (rs.hasNext()) {
          assertThat((String) ((Edge) rs.next().getProperty("t")).get("transactionId")).isEqualTo("74529884");
          count++;
        }
        assertThat(count).isEqualTo(1);
      }
    }

    @Test
    void unindexedEdgePropertyStillReturnsCorrectResultViaFallback() {
      // A filter on a non-indexed edge property cannot use the seek and must fall back to the normal
      // scan+expand plan, still returning the correct rows. TRANSFER has no index on 'note'.
      database.getSchema().getType("TRANSFER").createProperty("note", Type.STRING);
      // tag the one known edge with a note
      database.transaction(() ->
          database.command("sql", "UPDATE TRANSFER SET note='flagged' WHERE transactionId='74529884'"));

      final ResultSet rs = database.query("opencypher",
          "PROFILE MATCH ()-[t:TRANSFER]->() WHERE t.note='flagged' RETURN t");
      int count = 0;
      while (rs.hasNext()) {
        rs.next();
        count++;
      }
      final String planString = rs.getExecutionPlan().get().prettyPrint(0, 2);
      rs.close();
      assertThat(count).isEqualTo(1);
      // No edge index covers 'note', so the edge-index seed must NOT be used.
      assertThat(planString).doesNotContain("MATCH EDGE BY INDEX");
    }

    @Test
    void sqlEquivalentUsesIndexForReference() {
      // Reference: the equivalent SQL query DOES use the edge-type index.
      final ResultSet rs = database.query("sql",
          "SELECT FROM TRANSFER WHERE transactionId='74529884' AND date='2026-02-28'");
      final ExecutionPlan plan = rs.getExecutionPlan().get();
      final String planString = plan.prettyPrint(0, 2);
      rs.close();

      assertThat(planString.toUpperCase()).contains("INDEX");
    }
  }

  /**
   * Follow-up to #740/#741 (Locstat): the OpenCypher edge-index seed introduced for
   * {@code MATCH ()-[t:TRANSFER]->() WHERE t.transactionId = ... AND t.date = ...} only fired when equality
   * predicates covered the <em>whole</em> index key. The same client's next two queries - the leading column
   * alone, and an {@code IN} list on it - still scanned every edge, while their SQL twins used the index:
   * <pre>
   *   MATCH ()-[t:TRANSFER]->() WHERE t.transactionId IN ['S28719720', '74529884'] RETURN t
   *   MATCH ()-[t:TRANSFER]->() WHERE t.transactionId = 'S28719720' OR t.transactionId = '74529884' RETURN t
   * </pre>
   * The seed now accepts a leading prefix of the key (walked as a range of the ordered index, as the vertex
   * {@code NodeIndexSeek} already did) and an {@code IN} list or an {@code OR} of equalities on a column (one seek
   * per value, results de-duplicated). The MATCH's WHERE filter is still re-applied above the seed, so every
   * shape here is checked for the exact rows it returns, not only for the plan it takes.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue741EdgeIndexInListAndPrefix extends TestHelper {
    private static final int NOISE = 200;

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.getSchema().createVertexType("Account").createProperty("accountNumber", Type.STRING);
        final EdgeType transfer = database.getSchema().createEdgeType("TRANSFER");
        transfer.createProperty("transactionId", Type.STRING);
        transfer.createProperty("date", Type.DATE);
        database.getSchema().buildTypeIndex("TRANSFER", new String[] { "transactionId", "date" })
            .withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(true).withIndexName("TRANSFER_PK").create();
      });

      database.transaction(() -> {
        final var a1 = database.newVertex("Account").set("accountNumber", "A1").save();
        final var a2 = database.newVertex("Account").set("accountNumber", "A2").save();
        a1.newEdge("TRANSFER", a2).set("transactionId", "S28719720", "date", "2026-01-01").save();
        a1.newEdge("TRANSFER", a2).set("transactionId", "74529884", "date", "2026-02-28").save();
        a1.newEdge("TRANSFER", a2).set("transactionId", "74529884", "date", "2026-02-27").save();
        for (int i = 0; i < NOISE; i++) {
          final var c = database.newVertex("Account").set("accountNumber", "N" + i).save();
          a1.newEdge("TRANSFER", c).set("transactionId", "NOISE-" + i, "date", "2026-03-%02d".formatted(i % 28 + 1)).save();
        }
      });
    }

    @Test
    void inListOnLeadingColumnUsesTheIndexAndReturnsExactlyTheListedEdges() {
      assertSeeksTheIndex("MATCH ()-[t:TRANSFER]->() WHERE t.transactionId IN ['S28719720', '74529884'] RETURN t",
          Map.of(), "74529884/2026-02-27", "74529884/2026-02-28", "S28719720/2026-01-01");
    }

    @Test
    void orOfEqualitiesOnTheSameColumnSeeksLikeAnInList() {
      assertSeeksTheIndex("MATCH ()-[t:TRANSFER]->() WHERE t.transactionId = 'S28719720' OR t.transactionId = '74529884' RETURN t",
          Map.of(), "74529884/2026-02-27", "74529884/2026-02-28", "S28719720/2026-01-01");
    }

    @Test
    void equalityOnTheLeadingColumnAloneWalksThePrefixRange() {
      assertSeeksTheIndex("MATCH ()-[t:TRANSFER]->() WHERE t.transactionId = '74529884' RETURN t",
          Map.of(), "74529884/2026-02-27", "74529884/2026-02-28");
    }

    @Test
    void inListOnTheLeadingColumnAndEqualityOnTheTrailingOneSeekTheWholeKey() {
      assertSeeksTheIndex(
          "MATCH ()-[t:TRANSFER]->() WHERE t.transactionId IN ['S28719720', '74529884'] AND t.date = date('2026-02-28') RETURN t",
          Map.of(), "74529884/2026-02-28");
    }

    @Test
    void parameterListSeeksOneKeyPerElement() {
      assertSeeksTheIndex("MATCH ()-[t:TRANSFER]->() WHERE t.transactionId IN $ids RETURN t",
          Map.of("ids", List.of("74529884", "S28719720", "MISSING")), "74529884/2026-02-27", "74529884/2026-02-28",
          "S28719720/2026-01-01");
    }

    @Test
    void repeatedListValuesReturnEachEdgeOnce() {
      assertSeeksTheIndex("MATCH ()-[t:TRANSFER]->() WHERE t.transactionId IN ['74529884', '74529884', 'S28719720', 'S28719720'] RETURN t",
          Map.of(), "74529884/2026-02-27", "74529884/2026-02-28", "S28719720/2026-01-01");
    }

    @Test
    void incomingDirectionBindsTheEndpointsTheWrittenWay() {
      database.transaction(() -> {
        final ResultSet rs = database.query("opencypher",
            "PROFILE MATCH (a)<-[t:TRANSFER]-(b) WHERE t.transactionId IN ['S28719720', '74529884'] RETURN a.accountNumber AS a, b.accountNumber AS b");
        final List<String> rows = new ArrayList<>();
        while (rs.hasNext()) {
          final var r = rs.next();
          rows.add(r.getProperty("a") + "<-" + r.getProperty("b"));
        }
        assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("MATCH EDGE BY INDEX");
        assertThat(rows).containsExactlyInAnyOrder("A2<-A1", "A2<-A1", "A2<-A1");
      });
    }

    @Test
    void orAcrossDifferentPropertiesCannotSeedTheSeekAndStillAnswersCorrectly() {
      // The OR pins transactionId on one side only: seeking it would lose every row the other side admits.
      database.transaction(() -> {
        final ResultSet rs = database.query("opencypher",
            "PROFILE MATCH ()-[t:TRANSFER]->() WHERE t.transactionId = 'S28719720' OR t.date = date('2026-02-28') RETURN t");
        final List<String> rows = collect(rs);
        assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).doesNotContain("MATCH EDGE BY INDEX");
        assertThat(rows).containsExactlyInAnyOrder("74529884/2026-02-28", "S28719720/2026-01-01");
      });
    }

    @Test
    void inListOnTheTrailingColumnAloneIsNotAPrefixAndFallsBack() {
      database.transaction(() -> {
        final ResultSet rs = database.query("opencypher",
            "PROFILE MATCH ()-[t:TRANSFER]->() WHERE t.date IN [date('2026-02-28'), date('2026-01-01')] RETURN t");
        final List<String> rows = collect(rs);
        assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).doesNotContain("MATCH EDGE BY INDEX");
        assertThat(rows).containsExactlyInAnyOrder("74529884/2026-02-28", "S28719720/2026-01-01");
      });
    }

    @Test
    void emptyListAndUnboundParameterYieldNoRows() {
      database.transaction(() -> {
        assertThat(collect(database.query("opencypher", "MATCH ()-[t:TRANSFER]->() WHERE t.transactionId IN [] RETURN t"))).isEmpty();
        assertThat(collect(database.query("opencypher", "MATCH ()-[t:TRANSFER]->() WHERE t.transactionId IN $ids RETURN t",
            Map.of("ids", List.of())))).isEmpty();
      });
    }

    @Test
    void seekReadsOnlyTheListedKeysNotEveryEdge() {
      database.transaction(() -> {
        final ResultSet rs = database.query("opencypher",
            "PROFILE MATCH ()-[t:TRANSFER]->() WHERE t.transactionId IN ['S28719720', '74529884'] RETURN t");
        collect(rs);
        final String plan = rs.getExecutionPlan().get().prettyPrint(0, 2);
        // The profiled seed reports the rows it pulled from the index: the three listed edges, not the NOISE ones.
        assertThat(plan).contains("MATCH EDGE BY INDEX").contains("TRANSFER_PK on transactionId,date");
        assertThat(plan).contains("transactionId IN ['S28719720', '74529884']");
        assertThat(plan).doesNotContain("MATCH RELATIONSHIP");
      });
    }

    private void assertSeeksTheIndex(final String query, final Map<String, Object> params, final String... expectedRows) {
      database.transaction(() -> {
        final ResultSet rs = database.query("opencypher", "PROFILE " + query, params);
        final List<String> rows = collect(rs);
        assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("MATCH EDGE BY INDEX").contains("TRANSFER_PK");
        assertThat(rows).containsExactlyInAnyOrder(expectedRows);
      });
    }

    private static List<String> collect(final ResultSet rs) {
      final List<String> rows = new ArrayList<>();
      while (rs.hasNext()) {
        final Edge edge = rs.next().getProperty("t");
        rows.add(edge.get("transactionId") + "/" + edge.get("date"));
      }
      rs.close();
      return rows;
    }
  }

  /**
   * Reproduction for GitHub issue #7008.
   * <p>
   * The edge-index scan seed introduced for issue #740 accepts a single-hop pattern without noticing that
   * the two endpoint variables may be the <em>same</em> variable. For the explicit self-loop shape
   * {@code (a)-[t:TRANSFER]->(a)} the seed bound the edge's OUT vertex to {@code a} and then immediately
   * overwrote it with the IN vertex, so the pattern's implicit {@code out == in} constraint was silently
   * dropped and edges between two different vertices came back as if they were self-loops.
   */
  @Nested
  class Issue7008EdgeIndexSelfLoop {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/issue-7008-edge-index-self-loop").create();

      database.getSchema().createVertexType("Account");
      final var transfer = database.getSchema().createEdgeType("TRANSFER");
      transfer.createProperty("transactionId", Type.STRING);
      transfer.createProperty("date", Type.DATE);
      database.getSchema().buildTypeIndex("TRANSFER", new String[] { "transactionId" })
          .withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(false).create();
      // A second, composite index. The seed picks the longest index its equality predicates fully cover, so a
      // WHERE on transactionId alone still seeks the single-property one and a WHERE on both seeks this one.
      database.getSchema().buildTypeIndex("TRANSFER", new String[] { "transactionId", "date" })
          .withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(false).create();

      database.transaction(() -> {
        final MutableVertex a = database.newVertex("Account").set("name", "A").save();
        final MutableVertex b = database.newVertex("Account").set("name", "B").save();
        final MutableVertex c = database.newVertex("Account").set("name", "C").save();

        // A plain edge between two DIFFERENT accounts: no self-loop shape must ever match it.
        a.newEdge("TRANSFER", b).set("transactionId", "74529884").set("date", "2026-02-28").save();
        // A genuine self-loop on C: the self-loop shape must find exactly this one.
        c.newEdge("TRANSFER", c).set("transactionId", "11112222").set("date", "2026-02-28").save();
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    @Test
    void repeatedEndpointVariableDoesNotMatchANonSelfLoopEdge() {
      // The edge carrying '74529884' runs A -> B, so the self-loop pattern must return nothing.
      assertThat(namesOf("MATCH (a)-[t:TRANSFER]->(a) WHERE t.transactionId = '74529884' RETURN a.name AS n"))
          .isEmpty();
    }

    @Test
    void controlDistinctEndpointVariablesStillSeeTheNonSelfLoopEdge() {
      // Control for the assertion above: with two distinct variables the same edge IS matched, and its
      // endpoints really are two different accounts.
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (x)-[t:TRANSFER]->(y) WHERE t.transactionId = '74529884' RETURN x.name AS xn, y.name AS yn")) {
        assertThat(rs.hasNext()).isTrue();
        final Result r = rs.next();
        assertThat((String) r.getProperty("xn")).isEqualTo("A");
        assertThat((String) r.getProperty("yn")).isEqualTo("B");
        assertThat(rs.hasNext()).isFalse();
      }
    }

    @Test
    void repeatedEndpointVariableFindsAGenuineSelfLoop() {
      // The fix must not simply refuse every repeated-variable pattern: the real self-loop is still found.
      assertThat(namesOf("MATCH (a)-[t:TRANSFER]->(a) WHERE t.transactionId = '11112222' RETURN a.name AS n"))
          .containsExactly("C");
    }

    @Test
    void repeatedEndpointVariableHonoursTheIncomingDirectionForm() {
      // The written direction only decides which endpoint binds to which variable; for a repeated variable
      // both forms must behave identically.
      assertThat(namesOf("MATCH (a)<-[t:TRANSFER]-(a) WHERE t.transactionId = '74529884' RETURN a.name AS n"))
          .isEmpty();
      assertThat(namesOf("MATCH (a)<-[t:TRANSFER]-(a) WHERE t.transactionId = '11112222' RETURN a.name AS n"))
          .containsExactly("C");
    }

    @Test
    void repeatedEndpointVariableWithoutAWhereFilterIsStillCorrect() {
      // Without a WHERE on the edge the index seed does not apply at all; this pins the reference semantics
      // the seeded plan has to agree with.
      assertThat(namesOf("MATCH (a)-[t:TRANSFER]->(a) RETURN a.name AS n")).containsExactly("C");
    }

    @Test
    void selfLoopPatternStillUsesTheEdgeIndexSeed() {
      // The self-loop constraint has to be enforced without giving up the index speedup issue #740 added.
      // Pinning the plan shape is what keeps this file honest: the alternative fix - refusing the seed for a
      // repeated variable - would make every assertion above pass while silently losing the optimization.
      assertThat(profiledPlanOf("MATCH (a)-[t:TRANSFER]->(a) WHERE t.transactionId = '11112222' RETURN a.name AS n"))
          .contains("MATCH EDGE BY INDEX");
    }

    @Test
    void selfLoopConstraintSurvivesACompositeIndexSeek() {
      // A multi-column key drives a different branch of the seed's index choice, so the constraint has to hold
      // there too. Assert the composite index really is the one seeded, otherwise this only re-tests the
      // single-property path under a longer WHERE clause.
      final String nonSelfLoop = "MATCH (a)-[t:TRANSFER]->(a) "
          + "WHERE t.transactionId = '74529884' AND t.date = date('2026-02-28') RETURN a.name AS n";
      assertThat(profiledPlanOf(nonSelfLoop)).contains("on transactionId,date");
      assertThat(namesOf(nonSelfLoop)).isEmpty();

      final String selfLoop = "MATCH (a)-[t:TRANSFER]->(a) "
          + "WHERE t.transactionId = '11112222' AND t.date = date('2026-02-28') RETURN a.name AS n";
      assertThat(profiledPlanOf(selfLoop)).contains("on transactionId,date");
      assertThat(namesOf(selfLoop)).containsExactly("C");
    }

    @Test
    void labelledEndpointRoutesToTheOptimizerAndStaysCorrect() {
      // A label on the endpoint makes the cost-based optimizer accept the pattern (ExpandInto BOUND-TARGET)
      // instead of the legacy seed, so this pins the OTHER execution path against the same defect.
      final String nonSelfLoop =
          "MATCH (a:Account)-[t:TRANSFER]->(a) WHERE t.transactionId = '74529884' RETURN a.name AS n";
      assertThat(planOf(nonSelfLoop)).contains("Cost-Based Query Optimizer");
      assertThat(namesOf(nonSelfLoop)).isEmpty();

      final String selfLoop =
          "MATCH (a:Account)-[t:TRANSFER]->(a) WHERE t.transactionId = '11112222' RETURN a.name AS n";
      assertThat(planOf(selfLoop)).contains("Cost-Based Query Optimizer");
      assertThat(namesOf(selfLoop)).containsExactly("C");
    }

    /** Drains a PROFILEd run so the plan reflects what actually executed, not just what was planned. */
    private String profiledPlanOf(final String cypher) {
      try (final ResultSet rs = database.query("opencypher", "PROFILE " + cypher)) {
        while (rs.hasNext())
          rs.next();
        return rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
    }

    private String planOf(final String cypher) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + cypher)) {
        assertThat(rs.hasNext()).isTrue();
        return rs.next().getProperty("executionPlanAsString");
      }
    }

    private List<String> namesOf(final String cypher) {
      final List<String> names = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", cypher)) {
        while (rs.hasNext())
          names.add(rs.next().getProperty("n"));
      }
      return names;
    }
  }

  /**
   * Issue #11481: an openCypher lookup of one relationship by an indexed property used the relationship index for one spelling only -
   * a single type, anonymous endpoints and the predicate in a {@code WHERE} clause. An inline property map, a label on either endpoint
   * and a union of types were planned as a scan of every vertex (of the label) and an expansion of every edge. Every spelling now
   * seeks the index, on both planners: the step-by-step one, and the cost-based one that takes labelled endpoints with a {@code WHERE}
   * clause. Each variant is checked for its plan AND for the rows the scan returns.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue11481RelationshipIndexSpellings extends TestHelper {
    private static final int VERTICES = 300;
    private static final int EDGES    = 3_000;

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.command("opencypher", "CREATE INDEX entity_uuid IF NOT EXISTS FOR (n:Entity) ON (n.uuid)");
        database.command("opencypher", "CREATE INDEX relates_uuid IF NOT EXISTS FOR ()-[e:RELATES_TO]-() ON (e.uuid)");
        database.command("opencypher", "CREATE INDEX mentions_uuid IF NOT EXISTS FOR ()-[e:MENTIONS]-() ON (e.uuid)");
      });
      database.transaction(() -> database.command("opencypher",
          "UNWIND range(1, $n) AS i CREATE (:Entity {uuid: 'v' + toString(i)})", Map.of("n", VERTICES)));
      database.transaction(() -> database.command("opencypher",
          "UNWIND range(1, $e) AS i MATCH (s:Entity {uuid: 'v' + toString(1 + i % $v)}), (t:Entity {uuid: 'v' + toString(1 + (i * 7 + 1) % $v)}) "
              + "CREATE (s)-[:RELATES_TO {uuid: 'e' + toString(i), fact: 'f' + toString(i % 3)}]->(t)",
          Map.of("e", EDGES, "v", VERTICES)));
      database.transaction(() -> database.command("opencypher",
          "MATCH (s:Entity {uuid: 'v1'}), (t:Entity {uuid: 'v2'}) CREATE (s)-[:MENTIONS {uuid: 'm1'}]->(t)"));
    }

    @Test
    void variantAAnonymousEndsSingleTypeWhere() {
      assertSeeks("MATCH (n)-[e:RELATES_TO]->(m) WHERE e.uuid = $u RETURN e.uuid AS uuid", Map.of("u", "e1500"), "e1500");
    }

    @Test
    void variantBWhereInList() {
      assertSeeks("MATCH (n)-[e:RELATES_TO]->(m) WHERE e.uuid IN $us RETURN e.uuid AS uuid ORDER BY uuid",
          Map.of("us", List.of("e1500", "e1000")), "e1000", "e1500");
    }

    @Test
    void variantCInlineMapOnTheRelationship() {
      assertSeeks("MATCH (n)-[e:RELATES_TO {uuid: $u}]->(m) RETURN e.uuid AS uuid", Map.of("u", "e1500"), "e1500");
    }

    @Test
    void variantDLabelledEndpointsWhereOnTheCostBasedPlan() {
      assertSeeks("MATCH (n:Entity)-[e:RELATES_TO]->(m:Entity) WHERE e.uuid = $u RETURN e.uuid AS uuid", Map.of("u", "e1500"),
          "e1500");

      // The cost-based planner takes this shape, and anchors it on the relationship rather than on a scan of Entity
      final List<String> rows = new ArrayList<>();
      final String plan = run("MATCH (n:Entity)-[e:RELATES_TO]->(m:Entity) WHERE e.uuid = $u RETURN e.uuid AS uuid",
          Map.of("u", "e1500"), rows);
      assertThat(plan).contains("Cost-Based").contains("EdgeIndexSeek").doesNotContain("NodeByLabelScan");

      // A longer pattern goes on from the endpoints the seek bound
      rows.clear();
      final String longer = run("MATCH (n:Entity)-[e:RELATES_TO]->(m:Entity)-[f:RELATES_TO]->(o:Entity) WHERE e.uuid = $u "
          + "RETURN f.uuid AS uuid ORDER BY uuid", Map.of("u", "e10"), rows);
      assertThat(longer).contains("EdgeIndexSeek");
      // e10 reaches v72, whose outgoing edges are the i with 1 + i % 300 = 72
      final List<String> expected = new ArrayList<>();
      for (int i = 71; i <= EDGES; i += VERTICES)
        expected.add("e" + i);
      expected.sort(null);
      assertThat(rows).containsExactlyElementsOf(expected);
    }

    @Test
    void variantELabelledEndpointsAndInlineMap() {
      assertSeeks("MATCH (n:Entity)-[e:RELATES_TO {uuid: $u}]->(m:Entity) RETURN e.uuid AS uuid", Map.of("u", "e1500"), "e1500");
    }

    @Test
    void variantFOneLabelledEndpointWhere() {
      assertSeeks("MATCH (n:Entity)-[e:RELATES_TO]->(m) WHERE e.uuid = $u RETURN e.uuid AS uuid", Map.of("u", "e1500"), "e1500");
    }

    @Test
    void variantGTypeUnionWhere() {
      assertSeeks("MATCH (n)-[e:MENTIONS|RELATES_TO]->(m) WHERE e.uuid = $u RETURN e.uuid AS uuid", Map.of("u", "e1500"), "e1500");
      assertSeeks("MATCH (n)-[e:MENTIONS|RELATES_TO]->(m) WHERE e.uuid = $u RETURN e.uuid AS uuid", Map.of("u", "m1"), "m1");
    }

    @Test
    void variantHTypeUnionAndInlineMapDeletes() {
      assertSeeks("MATCH (n)-[e:MENTIONS|RELATES_TO {uuid: $u}]->(m) RETURN e.uuid AS uuid", Map.of("u", "m1"), "m1");

      // The delete shape of the report: the edge goes, nothing else does
      database.transaction(() -> database.command("opencypher", "MATCH (n)-[e:MENTIONS|RELATES_TO {uuid: $u}]->(m) DELETE e",
          Map.of("u", "e42")));
      assertThat(count("MATCH ()-[e:RELATES_TO]->() RETURN count(e) AS c")).isEqualTo(EDGES - 1);
      assertThat(count("MATCH ()-[e:RELATES_TO {uuid: 'e42'}]->() RETURN count(e) AS c")).isZero();
    }

    @Test
    void theNestedParameterShapeOfIssue11480SeeksTheRelationshipIndexToo() {
      assertSeeks("MATCH ()-[e:RELATES_TO {uuid: $d.u}]->() RETURN e.uuid AS uuid", Map.of("d", Map.of("u", "e7")), "e7");
    }

    @Test
    void theInlineMapStillFiltersOnTheEntriesTheIndexDoesNotHold() {
      // e1500 has fact f0 (1500 % 3): a fact that does not match leaves no row, as the scan does
      assertSeeks("MATCH (n)-[e:RELATES_TO {uuid: $u, fact: 'f0'}]->(m) RETURN e.uuid AS uuid", Map.of("u", "e1500"), "e1500");
      assertSeeks("MATCH (n)-[e:RELATES_TO {uuid: $u, fact: 'f1'}]->(m) RETURN e.uuid AS uuid", Map.of("u", "e1500"));
    }

    @Test
    void anEndpointLabelThatDoesNotMatchLeavesNoRow() {
      database.transaction(() -> database.command("opencypher",
          "MATCH (s:Entity {uuid: 'v1'}) CREATE (s)-[:RELATES_TO {uuid: 'x1'}]->(:Other {uuid: 'o1'})"));
      assertSeeks("MATCH (n:Entity)-[e:RELATES_TO {uuid: 'x1'}]->(m:Entity) RETURN e.uuid AS uuid", Map.of());
      assertSeeks("MATCH (n:Entity)-[e:RELATES_TO {uuid: 'x1'}]->(m:Other) RETURN m.uuid AS uuid", Map.of(), "o1");
      assertSeeks("MATCH (n:Entity)-[e:RELATES_TO]->(m:Entity|Other) WHERE e.uuid = 'x1' RETURN m.uuid AS uuid", Map.of(), "o1");
    }

    @Test
    void theIncomingDirectionBindsTheEndpointsTheWrittenWay() {
      final List<String> rows = new ArrayList<>();
      final String plan = run("MATCH (m:Entity)<-[e:RELATES_TO {uuid: 'e10'}]-(n:Entity) RETURN n.uuid + '->' + m.uuid AS uuid",
          Map.of(), rows);
      assertThat(plan).contains("MATCH EDGE BY INDEX");
      // e10 goes from v(1 + 10 % 300) = v11 to v(1 + 71 % 300) = v72
      assertThat(rows).containsExactly("v11->v72");
    }

    @Test
    void aTypeOfTheUnionWithNoIndexKeepsTheScan() {
      database.transaction(() -> database.command("opencypher",
          "MATCH (s:Entity {uuid: 'v1'}), (t:Entity {uuid: 'v3'}) CREATE (s)-[:NOINDEX {uuid: 'e1500'}]->(t)"));
      final List<String> rows = new ArrayList<>();
      final String plan = run("MATCH (n)-[e:NOINDEX|RELATES_TO]->(m) WHERE e.uuid = $u RETURN type(e) AS uuid ORDER BY uuid",
          Map.of("u", "e1500"), rows);
      assertThat(plan).doesNotContain("MATCH EDGE BY INDEX");
      assertThat(rows).containsExactly("NOINDEX", "RELATES_TO");
    }

    @Test
    void aSubtypeNamedWithItsParentIsReturnedOnce() {
      database.transaction(() -> {
        database.getSchema().createEdgeType("RELATES_TO_CHILD").addSuperType("RELATES_TO");
        database.command("opencypher",
            "MATCH (s:Entity {uuid: 'v1'}), (t:Entity {uuid: 'v3'}) CREATE (s)-[:RELATES_TO_CHILD {uuid: 'c1'}]->(t)");
      });
      assertSeeks("MATCH (n)-[e:RELATES_TO|RELATES_TO_CHILD {uuid: 'c1'}]->(m) RETURN type(e) AS uuid", Map.of(), "RELATES_TO_CHILD");
    }

    @Test
    void aSelectiveEndpointOfANonUniqueSeekStillAnchorsTheNodeIndex() {
      // The endpoint pinned by its index is one vertex: expanding its edges beats a seek of a third of the edges
      database.command("opencypher", "CREATE INDEX relates_fact IF NOT EXISTS FOR ()-[e:RELATES_TO]-() ON (e.fact)");
      final List<String> rows = new ArrayList<>();
      final String plan = run("MATCH (n:Entity)-[e:RELATES_TO]->(m) WHERE n.uuid = 'v11' AND e.fact = 'f1' RETURN e.uuid AS uuid ORDER BY uuid",
          Map.of(), rows);
      assertThat(plan).doesNotContain("MATCH EDGE BY INDEX");
      assertThat(rows).isNotEmpty();
    }

    @Test
    void aViewBackedChainAfterTheSeekKeepsTheRelationshipTheSeekBound() throws InterruptedException {
      // The seek binds e below two hops a graph analytical view walks: fused into one operator, those hops would emit only their own
      // variables, and e.uuid would read null
      database.transaction(() -> {
        database.command("opencypher", "UNWIND range(1, 60) AS i CREATE (:P {name: 'p' + toString(i)})");
        database.command("opencypher",
            "MATCH (a:P {name: 'p1'}), (b:P {name: 'p2'}), (c:P {name: 'p3'}), (d:P {name: 'p4'}) "
                + "CREATE (a)-[:KNOWS {uuid: 'k1'}]->(b)-[:FOLLOWS]->(c)-[:LIKES]->(d)");
        database.command("opencypher",
            "MATCH (a:P), (b:P) WHERE a.name STARTS WITH 'p5' AND b.name = 'p6' CREATE (a)-[:KNOWS {uuid: 'n' + a.name}]->(b)");
      });
      database.command("opencypher", "CREATE CONSTRAINT FOR ()-[k:KNOWS]-() REQUIRE k.uuid IS UNIQUE");
      database.command("sql", "CREATE GRAPH ANALYTICAL VIEW gav11481 VERTEX TYPES (Entity, P) EDGE TYPES (FOLLOWS, LIKES) UPDATE MODE OFF");
      final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, "gav11481");
      final long deadline = System.currentTimeMillis() + 60_000;
      while (!view.isReady() && System.currentTimeMillis() < deadline)
        Thread.sleep(20);
      assertThat(view.isReady()).isTrue();
      try {
        final List<String> rows = new ArrayList<>();
        final String plan = run("MATCH (a:P)-[e:KNOWS]->(b:P)-[:FOLLOWS]->(c:P)-[:LIKES]->(d:P) WHERE e.uuid = 'k1' "
            + "RETURN e.uuid + '/' + d.name AS uuid", Map.of(), rows);
        assertThat(plan).contains("EdgeIndexSeek").contains("GAV");
        assertThat(rows).containsExactly("k1/p4");
      } finally {
        database.command("sql", "DROP GRAPH ANALYTICAL VIEW gav11481");
      }
    }

    private void assertSeeks(final String query, final Map<String, Object> parameters, final String... expected) {
      final List<String> rows = new ArrayList<>();
      final String plan = run(query, parameters, rows);
      assertThat(plan).contains("MATCH EDGE BY INDEX");
      assertThat(rows).containsExactly(expected);
    }

    private String run(final String query, final Map<String, Object> parameters, final List<String> rows) {
      try (final ResultSet rs = database.query("opencypher", "PROFILE " + query, parameters)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          rows.add(row.getProperty("uuid"));
        }
        return rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
    }

    private long count(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return ((Number) rs.next().getProperty("c")).longValue();
      }
    }
  }

  /**
   * Follow-up to issue #13268: the relationship index seek looked up the one DECIMAL key a DOUBLE converts to, where openCypher calls
   * equal every DECIMAL that rounds to the DOUBLE. The directed pattern missed those rows, and so did the undirected one once it was
   * given the same seek. Relationship type {@code T} holds an index and {@code S} is its twin with none: every statement must answer on
   * the indexed type what it answers on the one with no index.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  // Regression: #13268
  @Nested
  class DecimalRelationshipIndexSeek extends TestHelper {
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

  /**
   * Issue #13268: a lookup of relationships by an indexed property through an UNDIRECTED pattern never sought the relationship index:
   * {@code MATCH (n:Entity)-[e:RELATES_TO]-(m:Entity) WHERE e.uuid IN $ids} scanned every Entity and expanded every edge, where the
   * directed spelling seeks the index. The seek now answers the undirected hop too, binding each edge it finds in both orders of its
   * endpoints and a self-loop once, as the expansion does. Every statement is checked against the same statement written so that no
   * index can answer it ({@code e.uuid + ''}), which the expansion answers.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  // Regression: #13268
  @Nested
  class UndirectedRelationshipIndexSeek extends TestHelper {
    private static final int VERTICES = 200;
    private static final int EDGES    = 1_000;

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.command("opencypher", "CREATE INDEX entity_uuid IF NOT EXISTS FOR (n:Entity) ON (n.uuid)");
        database.command("opencypher", "CREATE INDEX relates_uuid IF NOT EXISTS FOR ()-[e:RELATES_TO]-() ON (e.uuid)");
      });
      database.transaction(() -> database.command("opencypher",
          "UNWIND range(1, $n) AS i CREATE (:Entity {uuid: 'v' + toString(i)})", Map.of("n", VERTICES)));
      database.transaction(() -> database.command("opencypher",
          "UNWIND range(1, $e) AS i MATCH (s:Entity {uuid: 'v' + toString(1 + i % $v)}), (t:Entity {uuid: 'v' + toString(1 + (i * 7 + 1) % $v)}) "
              + "CREATE (s)-[:RELATES_TO {uuid: 'e' + toString(i)}]->(t)", Map.of("e", EDGES, "v", VERTICES)));
      database.transaction(() -> {
        // a self-loop, and edges to and from a vertex of another label
        database.command("opencypher", "MATCH (s:Entity {uuid: 'v5'}) CREATE (s)-[:RELATES_TO {uuid: 'loop'}]->(s)");
        database.command("opencypher",
            "MATCH (s:Entity {uuid: 'v1'}) CREATE (s)-[:RELATES_TO {uuid: 'toOther'}]->(:Other {uuid: 'o1'})");
        database.command("opencypher",
            "MATCH (s:Entity {uuid: 'v2'}) CREATE (s)<-[:RELATES_TO {uuid: 'fromOther'}]-(:Other {uuid: 'o2'})");
      });
    }

    @Test
    void theCostBasedPlanSeeksTheIndexAndBindsBothOrders() {
      final Map<String, Object> params = Map.of("ids", List.of("e10", "e500", "loop", "toOther", "fromOther", "missing"));
      final String query = "MATCH (n:Entity)-[e:RELATES_TO]-(m:Entity) WHERE e.uuid IN $ids RETURN n.uuid + '-' + e.uuid + '-' + m.uuid AS r";

      final List<String> rows = new ArrayList<>();
      final String plan = run(query, params, rows);
      assertThat(plan).contains("EdgeIndexSeek").doesNotContain("NodeByLabelScan");
      // two orders of each edge between two Entity vertices, a self-loop once, none for an edge to another label
      assertThat(rows).hasSize(5).containsExactlyInAnyOrderElementsOf(expected(query, params));
      assertThat(rows).contains("v5-loop-v5");
    }

    @Test
    void aDistinctProjectionAnswersEachEdgeOnce() {
      final Map<String, Object> params = Map.of("ids", List.of("e10", "e11", "e12", "loop"));
      final String query = "MATCH (n:Entity)-[e:RELATES_TO]-(m:Entity) WHERE e.uuid IN $ids RETURN DISTINCT e.uuid AS r";
      final List<String> rows = new ArrayList<>();
      assertThat(run(query, params, rows)).contains("EdgeIndexSeek");
      assertThat(rows).containsExactlyInAnyOrder("e10", "e11", "e12", "loop");
    }

    @Test
    void anEndpointLabelIsCheckedInEachOrder() {
      // enough vertices of the other label that a scan of it is no cheaper start than the seek
      database.transaction(() -> database.command("opencypher", "UNWIND range(1, $n) AS i CREATE (:Other {uuid: 'x' + toString(i)})",
          Map.of("n", VERTICES)));
      final Map<String, Object> params = Map.of("ids", List.of("toOther", "fromOther", "e10"));
      final String query = "MATCH (n:Entity)-[e:RELATES_TO]-(m:Other) WHERE e.uuid IN $ids RETURN n.uuid + '-' + e.uuid + '-' + m.uuid AS r";
      final List<String> rows = new ArrayList<>();
      assertThat(run(query, params, rows)).contains("EdgeIndexSeek");
      assertThat(rows).containsExactlyInAnyOrder("v1-toOther-o1", "v2-fromOther-o2");
      assertThat(rows).containsExactlyInAnyOrderElementsOf(expected(query, params));
    }

    @Test
    void anEqualityAndAnInlineMapSeekToo() {
      final String byWhere = "MATCH (n:Entity)-[e:RELATES_TO]-(m:Entity) WHERE e.uuid = $u RETURN n.uuid + '-' + m.uuid AS r";
      final List<String> rows = new ArrayList<>();
      assertThat(run(byWhere, Map.of("u", "e10"), rows)).contains("EdgeIndexSeek");
      assertThat(rows).containsExactlyInAnyOrderElementsOf(expected(byWhere, Map.of("u", "e10"))).hasSize(2);

      rows.clear();
      assertThat(run("MATCH (n)-[e:RELATES_TO {uuid: $u}]-(m) RETURN n.uuid + '-' + m.uuid AS r", Map.of("u", "e10"), rows))
          .contains("MATCH EDGE BY INDEX");
      assertThat(rows).containsExactlyInAnyOrderElementsOf(expected(byWhere, Map.of("u", "e10")));
    }

    @Test
    void theStepByStepPlanSeeksTheUndirectedHopToo() {
      // anonymous endpoints: the step-by-step plan seeds the pattern from the index
      final Map<String, Object> params = Map.of("ids", List.of("e10", "loop", "toOther"));
      final String query = "MATCH (n)-[e:RELATES_TO]-(m) WHERE e.uuid IN $ids RETURN n.uuid + '-' + e.uuid + '-' + m.uuid AS r";
      final List<String> rows = new ArrayList<>();
      assertThat(run(query, params, rows)).contains("MATCH EDGE BY INDEX");
      assertThat(rows).hasSize(5).containsExactlyInAnyOrderElementsOf(expected(query, params));
    }

    @Test
    void aRepeatedEndpointVariableFindsTheSelfLoopOnce() {
      final Map<String, Object> params = Map.of("ids", List.of("e10", "loop"));
      final String query = "MATCH (n)-[e:RELATES_TO]-(n) WHERE e.uuid IN $ids RETURN n.uuid + '-' + e.uuid AS r";
      final List<String> rows = new ArrayList<>();
      run(query, params, rows);
      assertThat(rows).containsExactly("v5-loop");
      assertThat(rows).containsExactlyInAnyOrderElementsOf(expected(query, params));
    }

    @Test
    void aCountAndALongerPatternAgreeWithTheExpansion() {
      final Map<String, Object> params = Map.of("ids", List.of("e10", "e20", "loop"));
      final String count = "MATCH (n:Entity)-[e:RELATES_TO]-(m:Entity) WHERE e.uuid IN $ids RETURN toString(count(*)) AS r";
      final List<String> rows = new ArrayList<>();
      run(count, params, rows);
      assertThat(rows).containsExactlyElementsOf(expected(count, params)).containsExactly("5");

      rows.clear();
      final String longer = "MATCH (n:Entity)-[e:RELATES_TO]-(m:Entity)-[f:RELATES_TO]->(o:Entity) WHERE e.uuid IN $ids "
          + "RETURN n.uuid + '-' + e.uuid + '-' + m.uuid + '-' + f.uuid + '-' + o.uuid AS r";
      assertThat(run(longer, params, rows)).contains("EdgeIndexSeek");
      assertThat(rows).isNotEmpty().containsExactlyInAnyOrderElementsOf(expected(longer, params));
    }

    /** The rows of the statement with its relationship predicate written so that no index can answer it: what the expansion answers. */
    private List<String> expected(final String query, final Map<String, Object> params) {
      final String unseekable = query.replace("e.uuid IN $ids", "e.uuid + '' IN $ids").replace("e.uuid = $u", "e.uuid + '' = $u");
      assertThat(unseekable).isNotEqualTo(query);
      final List<String> rows = new ArrayList<>();
      final String plan = run(unseekable, params, rows);
      assertThat(plan).doesNotContain("EdgeIndexSeek").doesNotContain("MATCH EDGE BY INDEX");
      return rows;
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

  /**
   * Regression tests for GitHub issue #15654: OpenCypher range predicates ({@code >}, {@code >=}, {@code <}, {@code <=},
   * {@code STARTS WITH}) on indexed edge properties, including keyset pagination with {@code ORDER BY ... LIMIT}.
   */
  @Nested
  class Issue15654EdgeIndexRangeSeek {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/issue-15654-edge-index-range");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.getSchema().createVertexType("V");
      database.getSchema().getType("V").createProperty("k", Type.STRING);
      database.getSchema().buildTypeIndex("V", new String[] { "k" }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(true).create();

      final EdgeType member = database.getSchema().createEdgeType("MEMBER");
      member.createProperty("group_key", Type.STRING);
      member.createProperty("score", Type.INTEGER);
      member.createProperty("active", Type.BOOLEAN);
      database.getSchema().buildTypeIndex("MEMBER", new String[] { "group_key" })
          .withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(true).create();
      database.getSchema().buildTypeIndex("MEMBER", new String[] { "score" })
          .withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(false).create();

      database.transaction(() -> {
        final MutableVertex g1 = database.newVertex("V").set("k", "g1").save();
        final MutableVertex g2 = database.newVertex("V").set("k", "g2").save();
        for (int i = 0; i < 300; i++) {
          final String padded = String.format("%04d", i);
          final MutableVertex u1 = database.newVertex("V").set("k", "u1_" + padded).save();
          g1.newEdge("MEMBER", u1)
              .set("group_key", "g1:" + padded)
              .set("score", i)
              .set("active", i % 2 == 0)
              .save();
          final MutableVertex u2 = database.newVertex("V").set("k", "u2_" + padded).save();
          g2.newEdge("MEMBER", u2)
              .set("group_key", "g2:" + padded)
              .set("score", 1000 + i)
              .set("active", true)
              .save();
        }
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null)
        database.drop();
    }

    @Test
    void keysetPaginationUsesEdgeIndexRangeAndElidesSort() {
      final String query =
          "MATCH (g)-[r:MEMBER]->(u) WHERE r.group_key > 'g1:' AND r.group_key < 'g1;' RETURN u.k AS k ORDER BY r.group_key LIMIT 51";

      final String plan;
      final List<String> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", "PROFILE " + query)) {
        while (rs.hasNext())
          rows.add(rs.next().getProperty("k"));
        plan = rs.getExecutionPlan().get().prettyPrint(0, 2);
      }

      assertThat(plan).contains("MATCH EDGE BY INDEX");
      assertThat(plan).doesNotContain("MATCH EDGE BY TYPE SCAN");
      assertThat(plan).doesNotContain("ORDER BY");
      assertThat(rows).hasSize(51);
      for (int i = 0; i < 51; i++)
        assertThat(rows.get(i)).isEqualTo(String.format("u1_%04d", i));
    }

    @Test
    void descendingOrderByLimitReadsEdgeIndexInReverseWithoutSort() {
      final String query =
          "MATCH (g)-[r:MEMBER]->(u) WHERE r.group_key >= 'g1:0010' AND r.group_key <= 'g1:0025' "
              + "RETURN r.group_key AS gk ORDER BY r.group_key DESC LIMIT 5";

      final String plan;
      final List<String> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
        plan = rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rows.add(rs.next().getProperty("gk"));
      }

      assertThat(plan).contains("MATCH EDGE BY INDEX").contains("DESC").doesNotContain("ORDER BY");
      assertThat(rows).containsExactly("g1:0025", "g1:0024", "g1:0023", "g1:0022", "g1:0021");
    }

    @Test
    void labelledEndpointsUseEdgeIndexSeekWithParameterRebinding() {
      final String query =
          "MATCH (g:V)-[r:MEMBER]->(u:V) WHERE r.group_key >= $lo AND r.group_key < $hi "
              + "RETURN r.group_key AS gk ORDER BY r.group_key LIMIT 5";

      final String plan;
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query, Map.of("lo", "g1:0005", "hi", "g1:0010"))) {
        plan = rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
      assertThat(plan).contains("EdgeIndexSeek").doesNotContain("EdgeTypeScan").doesNotContain("ORDER BY");

      final List<String> page1 = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query, Map.of("lo", "g1:0005", "hi", "g1:0010"))) {
        while (rs.hasNext())
          page1.add(rs.next().getProperty("gk"));
      }
      assertThat(page1).containsExactly("g1:0005", "g1:0006", "g1:0007", "g1:0008", "g1:0009");

      // Re-execute the cached plan with different bounds
      final List<String> page2 = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query, Map.of("lo", "g2:0100", "hi", "g2:0103"))) {
        while (rs.hasNext())
          page2.add(rs.next().getProperty("gk"));
      }
      assertThat(page2).containsExactly("g2:0100", "g2:0101", "g2:0102");
    }

    @Test
    void startsWithReversedComparisonsResidualFilterAndNumericBounds() {
      // STARTS WITH combined with keyset cursor >
      final List<String> prefixRows = new ArrayList<>();
      final String prefixQuery =
          "MATCH ()-[r:MEMBER]->() WHERE r.group_key STARTS WITH 'g1:002' AND r.group_key > 'g1:0027' "
              + "RETURN r.group_key AS gk ORDER BY r.group_key LIMIT 10";
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + prefixQuery)) {
        assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("MATCH EDGE BY INDEX");
      }
      try (final ResultSet rs = database.query("opencypher", prefixQuery)) {
        while (rs.hasNext())
          prefixRows.add(rs.next().getProperty("gk"));
      }
      assertThat(prefixRows).containsExactly("g1:0028", "g1:0029");

      // Residual filter + reversed numeric bounds + fractional double bounds on INTEGER index
      final List<Integer> scores = new ArrayList<>();
      final String numQuery =
          "MATCH ()-[r:MEMBER]->() WHERE 10.5 < r.score AND r.score < 16.5 AND r.active = true "
              + "RETURN r.score AS s ORDER BY r.score";
      try (final ResultSet rs = database.query("opencypher", numQuery)) {
        while (rs.hasNext())
          scores.add(((Number) rs.next().getProperty("s")).intValue());
      }
      assertThat(scores).containsExactly(12, 14, 16);

      // Impossible integer interval between 11.5 and 11.9 -> empty
      try (final ResultSet rs = database.query("opencypher",
          "MATCH ()-[r:MEMBER]->() WHERE r.score > 11.5 AND r.score < 11.9 RETURN r")) {
        assertThat(rs.hasNext()).isFalse();
      }

      // Null bound -> empty
      final Map<String, Object> nullParams = new HashMap<>();
      nullParams.put("lo", null);
      try (final ResultSet rs = database.query("opencypher",
          "MATCH ()-[r:MEMBER]->() WHERE r.group_key > $lo RETURN r", nullParams)) {
        assertThat(rs.hasNext()).isFalse();
      }
    }

    @Test
    void writeToIndexedPropertyDuringRangeSeekUpdatesEachEdgeOnce() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher",
            "MATCH ()-[r:MEMBER]->() WHERE r.group_key >= 'g1:0000' AND r.group_key < 'g1:0005' "
                + "SET r.group_key = r.group_key + '_moved' RETURN count(r) AS c")) {
          assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(5L);
        }
      });
      try (final ResultSet rs = database.query("opencypher",
          "MATCH ()-[r:MEMBER]->() WHERE r.group_key STARTS WITH 'g1:000' AND r.group_key ENDS WITH '_moved' RETURN count(r) AS c")) {
        assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(5L);
      }
    }
  }

  /**
   * The range seek of an edge index (issue #15654) against its oracle: SEEN and PLAIN hold the same edges, created in no order of
   * their keys, and only SEEN has indexes, so every statement must answer alike on both.
   */
  @Nested
  class Issue15654EdgeIndexRangeAnswersAsTheScan {
    private static final int  EDGES       = 400;
    /** From here on a DOUBLE holds the even integers only. */
    private static final long PAST_DOUBLE = 1L << 53;

    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/issue-15654-edge-index-range-oracle");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      final Schema schema = database.getSchema();
      schema.createVertexType("P").createProperty("k", Type.INTEGER);
      schema.buildTypeIndex("P", new String[] { "k" }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(true).create();
      schema.createVertexType("Q").createProperty("k", Type.INTEGER);
      for (final String name : List.of("SEEN", "PLAIN")) {
        final EdgeType type = schema.createEdgeType(name);
        type.createProperty("n", Type.INTEGER);
        type.createProperty("s", Type.STRING);
        type.createProperty("at", Type.DATETIME);
        type.createProperty("micros", Type.DATETIME_MICROS);
        type.createProperty("d", Type.DOUBLE);
        type.createProperty("grp", Type.STRING);
        type.createProperty("seq", Type.INTEGER);
        schema.createEdgeType(name + "_SUB").addSuperType(name);
        schema.createEdgeType(name + "_SUB2").addSuperType(name);
      }
      for (final String property : List.of("n", "s", "at", "micros", "d"))
        schema.buildTypeIndex("SEEN", new String[] { property }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(false).create();
      schema.buildTypeIndex("SEEN", new String[] { "seq", "grp" }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(false).create();

      database.transaction(() -> {
        final MutableVertex[] vertices = new MutableVertex[50];
        for (int i = 0; i < vertices.length; i++)
          vertices[i] = database.newVertex(i % 5 == 0 ? "Q" : "P").set("k", i).save();
        for (int i = 0; i < EDGES; i++) {
          // 149 is prime to 400: every key once, in no order
          final int key = i * 149 % EDGES;
          final MutableVertex from = vertices[i % vertices.length];
          final MutableVertex to = vertices[(i * 7 + 1) % vertices.length];
          final String suffix = i % 4 == 1 ? "_SUB" : i % 4 == 2 ? "_SUB2" : "";
          for (final String name : List.of("SEEN", "PLAIN")) {
            final MutableEdge edge = from.newEdge(name + suffix, to);
            // One edge in 40 has no key
            if (key % 40 != 0)
              edge.set("n", key).set("s", String.format("s%04d", key)).set("at", LocalDateTime.of(2026, 1, 1, 0, 0).plusHours(key))
                  .set("micros", LocalDateTime.of(2026, 1, 1, 0, 0).plusHours(key)).set("d", (double) (PAST_DOUBLE + 2L * key));
            edge.set("grp", "g" + key % 3).set("seq", key).save();
          }
        }
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null)
        database.drop();
    }

    @Test
    void ordersAsTheSortWhateverTheBoundsAre() {
      final List<Object[]> cases = List.of(
          new Object[] { "r.n > $a", 100, null },
          new Object[] { "r.n >= $a AND r.n < $b", 100, 130 },
          new Object[] { "$a < r.n AND $b >= r.n", 100.5, 130.5 },
          new Object[] { "r.n < $a", 50, null },
          new Object[] { "r.n > $a AND r.n < $b", 130, 100 },
          new Object[] { "r.n > $a AND r.n > $b", 10, 300L },
          new Object[] { "r.n < $a AND r.n <= $b", 300.0, 20 },
          // a bound of another kind than the key
          new Object[] { "r.n > $a", "100", null },
          new Object[] { "r.n > $a", true, null },
          new Object[] { "r.n > $a", Double.NaN, null },
          new Object[] { "r.n > $a", null, null },
          new Object[] { "r.s > $a", 5, null },
          new Object[] { "r.s > $a AND r.s < $b", "s02", "s03" },
          new Object[] { "r.s > $a AND r.s < $b", "s03", "s02" },
          new Object[] { "r.s STARTS WITH $a", "s01", null },
          new Object[] { "r.s STARTS WITH $a", "", null },
          new Object[] { "r.s STARTS WITH $a AND r.s > $b", "s01", "s0150" },
          new Object[] { "r.s STARTS WITH $a AND r.s > $b", "", "s0150" },
          new Object[] { "r.s STARTS WITH $a", 5, null },
          new Object[] { "r.s STARTS WITH $a", null, null },
          new Object[] { "r.at > $a", "2026-01-03T00:00:00", null },
          new Object[] { "r.at > $a AND r.at <= $b", LocalDateTime.of(2026, 1, 3, 0, 0), LocalDateTime.of(2026, 1, 5, 0, 0) },
          new Object[] { "r.at > $a", "2026-01-03 00:00:00", null },
          new Object[] { "r.micros > $a", LocalDateTime.of(2026, 1, 3, 0, 0), null },
          new Object[] { "r.micros > localdatetime('2026-01-03T00:00:00')", null, null },
          // an integer no DOUBLE key equals: the index cannot tell where the range starts, and the rows are in order all the same
          new Object[] { "r.d > $a", PAST_DOUBLE + 101, null },
          new Object[] { "r.d > $a AND r.d < $b", PAST_DOUBLE + 101, (double) (PAST_DOUBLE + 200) },
          new Object[] { "r.seq > $a", 100, null },
          new Object[] { "r.seq > $a AND r.grp = $b", 100, "g1" });

      for (final Object[] test : cases) {
        final String where = (String) test[0];
        final String property = where.replaceAll("^.*?r\\.(\\w+).*$", "$1");
        final Map<String, Object> params = new HashMap<>();
        params.put("a", test[1]);
        params.put("b", test[2]);
        for (final String pattern : List.of("(a)-[r:%s]->(b)", "(a)<-[r:%s]-(b)", "(a)-[r:%s]-(b)", "(a:P)-[r:%s]->(b:P)",
            "(a)-[r:%s]->(b:Q)", "(a)-[r:%s_SUB]->(b)", "(a)-[r:%s_SUB|%1$s_SUB2]->(b)"))
          for (final String tail : List.of("ORDER BY r." + property + " LIMIT 7", "ORDER BY r." + property + " DESC LIMIT 7",
              "ORDER BY r." + property + " SKIP 3 LIMIT 7", "ORDER BY r." + property, "ORDER BY r.grp, r.seq LIMIT 9")) {
            final String query = "MATCH " + pattern + " WHERE " + where + " RETURN r." + property + " AS p " + tail;
            assertThat(rows(query.formatted("SEEN"), params)).as(query + " " + params).isEqualTo(rows(query.formatted("PLAIN"), params));
            BothPaths.assertBothPathsAgree(database, query.formatted("SEEN"), params);
          }
        final String count = "MATCH (a)-[r:%s]->(b) WHERE " + where + " RETURN count(r) AS p";
        assertThat(rows(count.formatted("SEEN"), params)).as(count + " " + params).isEqualTo(rows(count.formatted("PLAIN"), params));
      }
    }

    @Test
    void readsTheIndexOrderInPlaceOfTheSortOnlyWhenItIsTheOneAskedFor() {
      for (final String query : List.of(
          "MATCH (a)-[r:SEEN]->(b) WHERE r.n > 100 RETURN b ORDER BY r.n LIMIT 5",
          "MATCH (a)-[r:SEEN]-(b) WHERE r.n > 100 RETURN r.n AS key ORDER BY key DESC LIMIT 5",
          "MATCH (a:P)-[r:SEEN]->(b:P) WHERE r.n > 100 RETURN b ORDER BY r.n LIMIT 5",
          "MATCH (a)-[r:SEEN_SUB]->(b) WHERE r.n > 100 RETURN b ORDER BY r.n LIMIT 5",
          // the first row of each value is kept, in the order they come
          "MATCH (a)-[r:SEEN]->(b) WHERE r.n > 100 RETURN DISTINCT r.n AS n ORDER BY n LIMIT 5",
          // the first column of a composite index
          "MATCH (a)-[r:SEEN]->(b) WHERE r.seq > 100 RETURN b ORDER BY r.seq LIMIT 5"))
        assertThat(plan(query, Map.of())).as(query).containsPattern("MATCH EDGE BY INDEX").doesNotContain("ORDER BY");

      for (final String query : List.of(
          "MATCH (a)-[r:SEEN]->(b) WHERE r.n > 100 RETURN b ORDER BY r.n",
          "MATCH (a)-[r:SEEN]->(b) WHERE r.n > 100 RETURN b ORDER BY r.s LIMIT 5",
          "MATCH (a)-[r:SEEN]->(b) WHERE r.n > 100 RETURN b ORDER BY r.n, r.s LIMIT 5",
          // two seeks: each is in order, their rows are not
          "MATCH (a)-[r:SEEN_SUB|SEEN_SUB2]->(b) WHERE r.n > 100 RETURN b ORDER BY r.n LIMIT 5",
          // an equality on another index is sought in place of the range
          "MATCH (a)-[r:SEEN]->(b) WHERE r.n > 100 AND r.s = 's0101' RETURN b ORDER BY r.n LIMIT 5"))
        assertThat(plan(query, Map.of())).as(query).contains("MATCH EDGE BY INDEX").contains("ORDER BY");
    }

    @Test
    void aColumnThatHidesTheRelationshipIsSorted() {
      final String query = "MATCH (a)-[r:%s]->(b) WHERE r.n > 100 RETURN {n: -r.n} AS r ORDER BY r.n LIMIT 5";
      assertThat(rows(query.formatted("SEEN"), Map.of(), "r")).isEqualTo(rows(query.formatted("PLAIN"), Map.of(), "r"));
    }

    @Test
    void relationshipsCreatedInTheRangeAreNotMatched() {
      database.transaction(() -> {
        final long matched = (Long) rows("MATCH (a)-[r:SEEN]->(b) WHERE r.n > 390 RETURN count(r) AS p", Map.of()).getFirst();
        assertThat(rows("MATCH (a)-[r:SEEN]->(b) WHERE r.n > 390 CREATE (a)-[x:SEEN {n: r.n + 1}]->(b) RETURN count(x) AS p", Map.of()))
            .containsExactly(matched);
      });
    }

    @Test
    void aRangeWhoseLastKeysAreDeletedEndsThere() {
      database.transaction(() -> database.command("opencypher", "MATCH (a)-[r:SEEN]->(b) WHERE r.n > 380 DELETE r").close());
      assertThat(rows("MATCH (a)-[r:SEEN]->(b) WHERE r.n > 375 RETURN r.n AS p", Map.of())).containsExactly(376, 377, 378, 379, 380);
      assertThat(rows("MATCH (a)-[r:SEEN]->(b) WHERE r.n > 385 RETURN r.n AS p", Map.of())).isEmpty();
    }

    @Test
    void aNarrowedStartIsWalked() {
      final String id = (String) rows("MATCH (a:P {k: 1}) RETURN elementId(a) AS p", Map.of()).getFirst();
      for (final String where : List.of("elementId(a) = $id", "a.k = 1", "a.k %% 10 = 1")) {
        final String query = "MATCH (a)-[r:%s]->(b) WHERE " + where + " AND r.n > 0 RETURN r.n AS p ORDER BY r.n LIMIT 5";
        assertThat(plan(query.formatted("SEEN"), Map.of("id", id))).as(query).doesNotContain("MATCH EDGE BY INDEX");
        assertThat(rows(query.formatted("SEEN"), Map.of("id", id))).isEqualTo(rows(query.formatted("PLAIN"), Map.of("id", id)));
      }
    }

    @Test
    void aRangeOfMostOfTheTypeGivesWayToAScanOfIt() {
      for (final String pattern : List.of("(a)-[r:%s]->(b)", "(a:P)-[r:%s]->(b:P)", "(a)-[r:%s_SUB|%1$s_SUB2]->(b)")) {
        final String query = "MATCH " + pattern + " WHERE r.n > $a RETURN count(r) AS p";
        for (final int bound : List.of(5, 390, 5)) {
          final String text = query.formatted("SEEN");
          assertThat(rows(text, Map.of("a", bound))).as(text).isEqualTo(rows(query.formatted("PLAIN"), Map.of("a", bound)));
          final String plan = plan("PROFILE " + text, Map.of("a", bound));
          if (bound == 5)
            assertThat(plan).as(text).contains("read by a scan of the type");
          else
            assertThat(plan).as(text).contains("MATCH EDGE BY INDEX").doesNotContain("read by a scan of the type");
        }
      }
    }

    @Test
    void aPageReadsItsOwnEntriesOnly() {
      final String plan = plan("PROFILE MATCH (a)-[r:SEEN]->(b) WHERE r.n > 100 RETURN r.n AS p ORDER BY r.n LIMIT 5", Map.of());
      assertThat(plan).contains("in key order").containsPattern("PROJECT RETURN p \\(.*, 5 rows\\)").doesNotContain("ORDER BY");
    }

    @Test
    void thePageOfTheLastKeysOfAnIndexThatHoldsTheNullOnes() {
      database.getSchema().getType("PLAIN").createProperty("z", Type.INTEGER);
      database.getSchema().buildTypeIndex("PLAIN", new String[] { "z" }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(false)
          .withNullStrategy(LSMTreeIndexAbstract.NULL_STRATEGY.INDEX).create();
      database.transaction(() -> database.command("opencypher", "MATCH (a)-[r:PLAIN]->(b) WHERE r.seq < 5 SET r.z = r.seq").close());
      assertThat(rows("MATCH (a)-[r:PLAIN]->(b) WHERE r.z < 3 RETURN r.z AS p ORDER BY r.z LIMIT 10", Map.of())).containsExactly(0, 1, 2);
      assertThat(rows("MATCH (a)-[r:PLAIN]->(b) WHERE r.z < 3 RETURN r.z AS p ORDER BY r.z DESC LIMIT 10", Map.of()))
          .containsExactly(2, 1, 0);
    }

    private String plan(final String query, final Map<String, Object> params) {
      try (final ResultSet rs = database.query("opencypher", query.startsWith("PROFILE") ? query : "EXPLAIN " + query, params)) {
        while (rs.hasNext())
          rs.next();
        return rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
    }

    private List<Object> rows(final String query, final Map<String, Object> params) {
      return rows(query, params, "p");
    }

    private List<Object> rows(final String query, final Map<String, Object> params, final String column) {
      final List<Object> rows = new ArrayList<>();
      try (final ResultSet rs = database.command("opencypher", query, params)) {
        while (rs.hasNext())
          rows.add(rs.next().getProperty(column));
      }
      return rows;
    }
  }
}
