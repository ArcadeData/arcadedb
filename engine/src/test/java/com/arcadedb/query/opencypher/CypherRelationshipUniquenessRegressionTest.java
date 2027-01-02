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
import com.arcadedb.graph.olap.GraphAnalyticalView;
import com.arcadedb.query.opencypher.paths.BothPaths;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for relationship uniqueness in Cypher: it is scoped to one MATCH clause, so a relationship an earlier clause
 * (CALL ... YIELD, a carried path, an OPTIONAL MATCH) bound does not silence a later MATCH, while every relationship of one MATCH,
 * comma separated parts and index-seeded parts included, binds a different relationship.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class CypherRelationshipUniquenessRegressionTest {
  /**
   * Regression tests for GitHub issue #7165: a {@code MATCH} written straight after {@code CALL ... YIELD}
   * returned no rows at all, and inserting a {@code WITH} that changed nothing else made the same query
   * return the expected ones.
   * <p>
   * Cypher scopes relationship uniqueness to a single MATCH clause: within one clause every relationship
   * pattern binds a distinct edge, and an edge some earlier clause bound is not a relationship of this
   * clause's pattern. The planner used to decide that by exclusion - every edge the incoming row carried
   * counted against the pattern unless its variable name was on a list of names bound earlier - and only
   * {@code MATCH}, {@code WITH}, {@code UNWIND} and {@code LOAD CSV} ever put a name on that list. So a
   * {@code CALL ... YIELD relationship AS rel} handed the following MATCH an edge under a name the list did
   * not carry, the MATCH read it as one of its own relationships, and the uniqueness rule rejected the only
   * edge that could have matched. Silently: no error, just an empty result.
   * <p>
   * {@code CALL { }} subqueries, {@code CREATE} and {@code MERGE} lost rows the same way, so the tests below
   * cover them too. The scope is now stated positively - the clause's own variables - which is a property of
   * the clause rather than of everything that came before it.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class ClauseScopedRelationshipUniqueness extends TestHelper {

    @Override
    public void beginTest() {
      database.transaction(() -> {
        database.command("sql", "CREATE VERTEX TYPE P IF NOT EXISTS");
        database.command("sql", "CREATE EDGE TYPE LINK IF NOT EXISTS");
        database.command("sql", "CREATE PROPERTY LINK.uuid IF NOT EXISTS STRING");
        database.command("sql", "CREATE PROPERTY LINK.fact IF NOT EXISTS STRING");
        database.command("sql", "CREATE PROPERTY LINK.srcUuid IF NOT EXISTS STRING");
        database.command("sql", "CREATE INDEX IF NOT EXISTS ON LINK (fact) FULL_TEXT");
      });

      database.transaction(() -> database.command("opencypher",
          "CREATE (a:P {uuid:'a'})-[:LINK {uuid:'r1', fact:'alpha beta', srcUuid:'a'}]->(b:P {uuid:'b'})"));
    }

    // Regression: #7165
    /**
     * The reporter's query verbatim. The {@code WITH} variant is the control: the two forms differ by nothing
     * but that clause, so they have to answer the same.
     */
    @Test
    void matchAfterCallYieldMatchesTheYieldedRelationship() {
      final String withoutWith = """
          CALL db.index.fulltext.queryRelationships('LINK[fact]', 'alpha')
          YIELD relationship AS rel, score
          MATCH (n)-[e:LINK]->(m) WHERE e.uuid = rel.uuid
          RETURN e.uuid AS uuid""";
      final String withWith = """
          CALL db.index.fulltext.queryRelationships('LINK[fact]', 'alpha')
          YIELD relationship AS rel, score
          WITH rel, score
          MATCH (n)-[e:LINK]->(m) WHERE e.uuid = rel.uuid
          RETURN e.uuid AS uuid""";

      assertThat(queryColumn(withoutWith, "uuid")).containsExactly("r1");
      assertThat(queryColumn(withoutWith, "uuid"))
          .as("an interposed WITH changes nothing else about the query, so it cannot change the rows")
          .isEqualTo(queryColumn(withWith, "uuid"));
    }

    // Regression: #7165
    /**
     * The predicate is not what failed: the MATCH dropped every row even when it never mentioned the yielded
     * relationship, because the uniqueness rule rejected the edge before any WHERE ran.
     */
    @Test
    void matchAfterCallYieldIsUnaffectedByAnUnrelatedYieldedRelationship() {
      final List<Object> uuids = queryColumn("""
          CALL db.index.fulltext.queryRelationships('LINK[fact]', 'alpha')
          YIELD relationship AS rel, score
          MATCH (n)-[e:LINK]->(m)
          RETURN e.uuid AS uuid""", "uuid");

      assertThat(uuids).containsExactly("r1");
    }

    // Regression: #7165
    /**
     * {@code YIELD *} and a bare {@code CALL} name no aliases, so the planner reads the procedure's declared
     * output fields instead. Both shapes have to chain into a following MATCH the same way an explicit YIELD does.
     */
    @Test
    void yieldStarAndABareCallChainIntoAFollowingMatchToo() {
      assertThat(queryColumn("""
          CALL db.index.fulltext.queryRelationships('LINK[fact]', 'alpha')
          YIELD *
          MATCH (n)-[e:LINK]->(m)
          RETURN e.uuid AS uuid""", "uuid")).containsExactly("r1");

      assertThat(queryColumn("CALL db.labels() MATCH (n)-[e:LINK]->(m) RETURN e.uuid AS uuid", "uuid"))
          .containsExactly("r1");
    }

    // Regression: #7165
    /**
     * A procedure name the Cypher procedure registry does not know - here an ArcadeDB SQL function reached
     * through {@code CALL} - cannot reintroduce the bug. Stating the uniqueness scope as the MATCH clause's own
     * variables is what makes that true: the rule no longer consults what earlier clauses bound, so a name the
     * planner cannot resolve to declared output fields is simply not one of this clause's relationships.
     */
    @Test
    void aProcedureTheRegistryDoesNotKnowCannotReintroduceTheBug() {
      final List<Object> bare = new ArrayList<>();
      final List<Object> yielded = new ArrayList<>();
      database.transaction(() -> {
        // the SQL function through the explicit sql. prefix: CALL math.abs(...) only reached it by its last segment (issue #12110)
        bare.addAll(commandColumn("CALL sql.abs(-3) MATCH (n)-[e:LINK]->(m) RETURN e.uuid AS uuid", "uuid"));
        yielded.addAll(commandColumn(
            "CALL sql.abs(-3) YIELD value AS v MATCH (n)-[e:LINK]->(m) RETURN e.uuid AS uuid", "uuid"));
      });

      assertThat(bare).containsExactly("r1");
      assertThat(yielded).containsExactly("r1");
    }

    // Regression: #7165
    /**
     * The other half of registering a CALL's outputs in the planner's scope: a WHERE that reads a yielded name
     * is now pushed into the following MATCH's scan instead of being evaluated on every row it produces. Asserted
     * on the plan, because the rows alone are the same either way - which is exactly why a regression here would
     * otherwise go unnoticed.
     */
    @Test
    void aPredicateReadingAYieldedVariableIsPushedIntoTheMatchScan() {
      final String query = """
          CALL db.index.fulltext.queryRelationships('LINK[fact]', 'alpha')
          YIELD relationship AS rel, score
          MATCH (n:P) WHERE n.uuid = rel.srcUuid
          RETURN n.uuid AS uuid""";

      assertThat(queryColumn(query, "uuid")).containsExactly("a");

      final String plan;
      try (final ResultSet result = LegacySteps.query(database, "EXPLAIN " + query)) {
        plan = result.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }

      assertThat(plan)
          .as("the scan itself must carry the predicate, not just the FILTER behind it")
          .contains("MATCH NODE (n:P) [filter: n.uuid = rel.srcUuid]");
    }

    // Regression: #7165
    /** What a {@code CALL { }} subquery returns reaches the following MATCH's scan the same way a YIELD does. */
    @Test
    void aPredicateReadingASubqueryOutputIsPushedIntoTheMatchScanToo() {
      final String query = """
          CALL { MATCH (z)-[q:LINK]->(w) RETURN q.srcUuid AS src }
          MATCH (n:P) WHERE n.uuid = src
          RETURN n.uuid AS uuid""";

      assertThat(queryColumn(query, "uuid")).containsExactly("a");

      try (final ResultSet result = LegacySteps.query(database, "EXPLAIN " + query)) {
        assertThat(result.getExecutionPlan().orElseThrow().prettyPrint(0, 2))
            .contains("MATCH NODE (n:P) [filter: n.uuid = src]");
      }
    }

    // Regression: #7165
    /**
     * A {@code RETURN *} subquery forwards its body's own variables rather than listing them, and a following MATCH
     * that names one must join against the value the row carries rather than scanning and rebinding it. Pinned against
     * both an explicit {@code RETURN} list and {@code WITH}, and with two subquery rows, so a Cartesian product would
     * show up as four rows rather than two.
     */
    @Test
    void aSubqueryReturningStarStillJoinsTheFollowingMatchOnItsCarriedBinding() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (c:P {uuid:'c'})-[:LINK {uuid:'r2', fact:'gamma', srcUuid:'c'}]->(d:P {uuid:'d'})"));

      final String star = "CALL { MATCH (n:P) RETURN * } MATCH (n)-[:LINK]->(m) RETURN n.uuid + '/' + m.uuid AS pair";
      final String explicit = "CALL { MATCH (n:P) RETURN n } MATCH (n)-[:LINK]->(m) RETURN n.uuid + '/' + m.uuid AS pair";
      final String with = "MATCH (n:P) WITH n MATCH (n)-[:LINK]->(m) RETURN n.uuid + '/' + m.uuid AS pair";

      assertThat(queryColumn(star, "pair")).containsExactlyInAnyOrder("a/b", "c/d");
      assertThat(queryColumn(star, "pair")).isEqualTo(queryColumn(explicit, "pair"));
      assertThat(queryColumn(star, "pair")).isEqualTo(queryColumn(with, "pair"));
    }

    /**
     * The same for a relationship, on both execution paths (#15593): the steps took its name for a new one after a RETURN *, and
     * answered four rows here.
     */
    @Test
    void aRelationshipASubqueryReturnsWithAStarIsTheOneTheFollowingMatchNames() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (c:P {uuid:'c'})-[:LINK {uuid:'r2', fact:'gamma', srcUuid:'c'}]->(d:P {uuid:'d'})"));

      for (final String body : new String[] { "MATCH ()-[r:LINK]->() RETURN *", "MATCH ()-[r:LINK]->() RETURN r",
          "CALL { MATCH ()-[r:LINK]->() RETURN * } RETURN *" }) {
        final String query = "CALL { " + body + " } MATCH (n)-[r:LINK]->(m) RETURN n.uuid + '/' + m.uuid AS pair";
        assertThat(queryColumn(query, "pair")).as(query).containsExactlyInAnyOrder("a/b", "c/d");
        try (final ResultSet rows = LegacySteps.query(database, query)) {
          assertThat(rows.stream().map(row -> row.<Object>getProperty("pair"))).as("the steps: " + query)
              .containsExactlyInAnyOrder("a/b", "c/d");
        }
      }
      // no relationship to match
      assertThat(queryColumn("OPTIONAL CALL { MATCH ()-[r:LINK {uuid: 'none'}]->() RETURN * } MATCH (n)-[r:LINK]->(m) RETURN n.uuid AS u",
          "u")).isEmpty();
    }

    // Regression: #7165
    /** A yielded scalar was never the problem, and must keep working: the control for the two tests above. */
    @Test
    void matchAfterCallYieldingAScalarStillChainsOnTheCallRows() {
      final List<Object> uuids = queryColumn(
          "CALL db.labels() YIELD label MATCH (n)-[e:LINK]->(m) RETURN e.uuid AS uuid", "uuid");

      assertThat(uuids).containsExactly("r1");
    }

    // Regression: #7165
    /**
     * A quantified path pattern does its own relationship-isomorphism bookkeeping in {@code QuantifiedPathWalk},
     * off the same scope, so it lost rows to a preceding CALL exactly as a plain relationship pattern did.
     */
    @Test
    void aQuantifiedPathPatternAfterCallYieldMatchesTheYieldedRelationship() {
      final String afterCall = """
          CALL db.index.fulltext.queryRelationships('LINK[fact]', 'alpha')
          YIELD relationship AS rel
          MATCH (a:P)((x:P)-[:LINK]->(y:P)){1,2}(b:P)
          RETURN b.uuid AS uuid""";

      assertThat(queryColumn(afterCall, "uuid"))
          .as("the same rows the pattern produces on its own")
          .isEqualTo(queryColumn("MATCH (a:P)((x:P)-[:LINK]->(y:P)){1,2}(b:P) RETURN b.uuid AS uuid", "uuid"));
      assertThat(queryColumn(afterCall, "uuid")).containsExactly("b");
    }

    // Regression: #7165
    /** {@code CALL { }} exports its relationship the same way an in-query CALL yields one. */
    @Test
    void matchAfterASubqueryExportingARelationshipMatchesThatRelationship() {
      final List<Object> uuids = queryColumn("""
          CALL { MATCH (a)-[q:LINK]->(b) RETURN q }
          MATCH (n)-[e:LINK]->(m)
          RETURN e.uuid AS uuid""", "uuid");

      assertThat(uuids).containsExactly("r1");
    }

    // Regression: #7165
    /**
     * A relationship a {@code CREATE} just bound belongs to the CREATE, not to the MATCH that follows, so the
     * MATCH must still be able to match it.
     */
    @Test
    void matchAfterCreateMatchesTheCreatedRelationship() {
      final List<Object> uuids = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet result = database.command("opencypher", """
            CREATE (a:P {uuid:'c'})-[r:LINK {uuid:'r2'}]->(b:P {uuid:'d'})
            MATCH (n)-[e:LINK]->(m)
            RETURN e.uuid AS uuid""")) {
          while (result.hasNext())
            uuids.add(result.next().getProperty("uuid"));
        }
      });

      assertThat(uuids).containsExactlyInAnyOrder("r1", "r2");
    }

    // Regression: #7165
    /** Same for a relationship {@code MERGE} bound, whether it created it or found it. */
    @Test
    void matchAfterMergeMatchesTheMergedRelationship() {
      final List<Object> uuids = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet result = database.command("opencypher", """
            MERGE (a:P {uuid:'a'})-[r:LINK {uuid:'r1'}]->(b:P {uuid:'b'})
            MATCH (n)-[e:LINK]->(m)
            RETURN e.uuid AS uuid""")) {
          while (result.hasNext())
            uuids.add(result.next().getProperty("uuid"));
        }
      });

      assertThat(uuids)
          .as("MERGE found the existing edge, and the following MATCH is a clause of its own")
          .containsExactly("r1");
    }

    // Regression: #7165
    /**
     * A relationship variable an earlier clause bound is still one of this clause's relationship patterns when
     * the clause names it again, so the clause's other patterns must be distinct from it. The clause's freshly
     * bound variables alone cannot say that - they deliberately omit an already-bound name, since OPTIONAL MATCH
     * nulls what it lists and must not null a carried binding - so the scope also carries every relationship
     * variable the clause writes.
     * <p>
     * Without it {@code su} could rebind the very edge {@code ru} carries, and the answer depended on the order
     * the patterns happened to be written in. Both spellings of the shape are checked: the {@code CALL ... YIELD}
     * one this issue is about, and the {@code WITH} one, which behaved the same way before the fix.
     */
    @Test
    void aRelationshipVariableReusedFromAnEarlierClauseStillExcludesItsEdge() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (c:P {uuid:'c'})-[:LINK {uuid:'r2', fact:'alpha gamma', srcUuid:'c'}]->(d:P {uuid:'d'})"));

      final String afterCall = """
          CALL db.index.fulltext.queryRelationships('LINK[fact]', 'alpha')
          YIELD relationship AS r
          MATCH (a)-[r:LINK]->(b), (c)-[s:LINK]->(d)
          RETURN r.uuid + '/' + s.uuid AS pair""";
      final String afterWith = """
          MATCH (x)-[r:LINK]->(y)
          WITH r
          MATCH (a)-[r:LINK]->(b), (c)-[s:LINK]->(d)
          RETURN r.uuid + '/' + s.uuid AS pair""";

      assertThat(queryColumn(afterCall, "pair"))
          .as("s must never bind the edge r already carries")
          .containsExactlyInAnyOrder("r1/r2", "r2/r1");
      assertThat(queryColumn(afterWith, "pair")).containsExactlyInAnyOrder("r1/r2", "r2/r1");
    }

    // Regression: #7165
    /**
     * The same reuse, with a write clause as the one that bound the name. Where the name came from is not
     * something the scope asks about - it is read off the MATCH clause's own patterns - so this holds for the
     * same reason the CALL spelling above does, and is here to keep that reason honest.
     */
    @Test
    void aRelationshipVariableReusedFromAWriteClauseAlsoExcludesItsEdge() {
      final List<Object> afterCreate = new ArrayList<>();
      final List<Object> afterMerge = new ArrayList<>();
      database.transaction(() -> {
        afterCreate.addAll(commandColumn("""
            CREATE (x:P {uuid:'x'})-[r:LINK {uuid:'r2'}]->(y:P {uuid:'y'})
            MATCH (a)-[r:LINK]->(b), (c)-[s:LINK]->(d)
            RETURN r.uuid + '/' + s.uuid AS pair""", "pair"));
        afterMerge.addAll(commandColumn("""
            MERGE (a:P {uuid:'a'})-[r:LINK {uuid:'r1'}]->(b:P {uuid:'b'})
            MATCH (p)-[r:LINK]->(q), (c)-[s:LINK]->(d)
            RETURN r.uuid + '/' + s.uuid AS pair""", "pair"));
      });

      assertThat(afterCreate).as("s must not rebind the edge CREATE bound to r").containsExactly("r2/r1");
      assertThat(afterMerge).as("s must not rebind the edge MERGE bound to r").containsExactly("r1/r2");
    }

    // Regression: #7165
    /**
     * The one combination the shapes above leave implicit: {@code OPTIONAL MATCH} runs through the same builder,
     * so the scope reaches it the same way, but it also nulls the variables its clause binds when it finds
     * nothing - and a relationship variable carried in from the CALL must not be among them. Both halves are
     * checked: the reuse still excludes its edge, and a failed optional match leaves the carried binding alone.
     */
    @Test
    void anOptionalMatchAfterCallYieldKeepsTheCarriedRelationshipBinding() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (c:P {uuid:'c'})-[:LINK {uuid:'r2', fact:'alpha gamma', srcUuid:'c'}]->(d:P {uuid:'d'})"));

      final String reuse = """
          CALL db.index.fulltext.queryRelationships('LINK[fact]', 'alpha')
          YIELD relationship AS r
          OPTIONAL MATCH (a)-[r:LINK]->(b), (c)-[s:LINK]->(d)
          RETURN r.uuid + '/' + s.uuid AS pair""";
      final String withSpelling = """
          MATCH (x)-[r:LINK]->(y)
          WITH r
          OPTIONAL MATCH (a)-[r:LINK]->(b), (c)-[s:LINK]->(d)
          RETURN r.uuid + '/' + s.uuid AS pair""";

      assertThat(queryColumn(reuse, "pair")).containsExactlyInAnyOrder("r1/r2", "r2/r1");
      assertThat(queryColumn(reuse, "pair")).isEqualTo(queryColumn(withSpelling, "pair"));

      assertThat(queryColumn("""
          CALL db.index.fulltext.queryRelationships('LINK[fact]', 'alpha')
          YIELD relationship AS r
          OPTIONAL MATCH (a:P {uuid:'nope'})-[r:LINK]->(b)
          RETURN r.uuid AS uuid""", "uuid"))
          .as("the optional match finds nothing, and nulls nothing the CALL bound")
          .containsExactlyInAnyOrder("r1", "r2");
    }

    // Regression: #7165
    /**
     * The rule the fix must not weaken: two relationship patterns of the SAME clause still bind distinct
     * edges, so a two-hop pattern cannot walk the single edge out and back again.
     */
    @Test
    void twoHopsOfTheSameClauseStillCannotShareOneRelationship() {
      final List<Object> uuids = queryColumn(
          "MATCH (n)-[e1:LINK]-(m)-[e2:LINK]-(o) RETURN e1.uuid AS uuid", "uuid");

      assertThat(uuids).as("only one LINK edge exists, so no pair of distinct relationships can match").isEmpty();
    }

    // Regression: #7165
    /** The same rule across a comma, where the two patterns are separate parts of one clause. */
    @Test
    void twoPatternPartsOfTheSameClauseStillCannotShareOneRelationship() {
      final List<Object> uuids = queryColumn(
          "MATCH (n)-[e1:LINK]->(m), (o)-[e2:LINK]->(p) RETURN e1.uuid AS uuid", "uuid");

      assertThat(uuids).isEmpty();
    }

    // Regression: #7165
    /** And a variable-length hop must still refuse an edge another hop of its own path already bound. */
    @Test
    void variableLengthHopStillCannotReuseARelationshipOfItsOwnPath() {
      final List<Object> uuids = queryColumn(
          "MATCH (n)-[e:LINK]->(m)-[rest:LINK*1..3]->(o) RETURN e.uuid AS uuid", "uuid");

      assertThat(uuids).isEmpty();
    }

    /** {@code command} rather than {@code query}: an unresolved procedure name reads as possibly-writing. */
    private List<Object> commandColumn(final String cypher, final String column) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet result = database.command("opencypher", cypher)) {
        while (result.hasNext())
          values.add(result.next().getProperty(column));
      }
      return values;
    }

    private List<Object> queryColumn(final String cypher, final String column) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet result = database.query("opencypher", cypher)) {
        while (result.hasNext()) {
          final Result row = result.next();
          values.add(row.getProperty(column));
        }
      }
      return values;
    }
  }

  /**
   * Regression tests for GitHub issue #7366: a named path left in scope silenced the {@code MATCH} that came
   * after it. The reporter's two queries differ by a {@code collect}/{@code UNWIND} round trip that restores
   * exactly the same bindings, and only the one that carried the path variable across the {@code MATCH}
   * returned no rows.
   * <p>
   * Cypher scopes relationship uniqueness to a single MATCH clause: within one clause every relationship pattern
   * binds a distinct edge, and an edge some earlier clause bound is not a relationship of this clause's pattern.
   * A named path is the sharpest way to hit a scope stated by exclusion, because a single variable carries every
   * edge of the pattern that created it: the reporter's {@code MATCH} had to rebind two of {@code p0}'s three
   * edges, so leaving {@code p0} in scope took away the only match there was. The {@code collect}/{@code UNWIND}
   * form answered correctly for no better reason than that its projections dropped {@code p0} on the way through
   * - and, before the fix, that a {@code WITH} was one of the four clause kinds whose output names the old
   * exclusion list happened to carry, which is why the reporter's variant with an intervening {@code WITH} was
   * never affected while the {@code CALL} one was.
   * <p>
   * The fix is the one issue #7165 made - the scope is now the clause's own variables, so nothing a previous
   * clause bound is consulted at all - and these tests pin the named-path half of it, which
   * {@link ClauseScopedRelationshipUniqueness} does not cover: there the carried value is a
   * single edge under its own name, here it is a whole path under one name, reached through the
   * {@code TraversalPath} branch of the same check.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class CarriedPathRelationshipUniqueness extends TestHelper {

    /**
     * The graph of the report: a directed path whose {@code :C} vertex has one outgoing edge to {@code n0} and
     * one to the {@code :D} vertex, so the MATCH below has exactly one valid match.
     */
    private static final String CREATE_NAMED_PATH = """
        CREATE p0 = (:A {id: 1}) -[:E]-> (n0:B {klist: [], k7: 'q'}) <-[:R]- (:C {k4: 'f', k8: true}) -[:E2]-> (:D {klist: []})
        """;

    /** Rebinds two of the three edges the named path holds: the {@code :E2} one as {@code r4}, the {@code :R} one anonymously. */
    private static final String MATCH_BACK_OVER_THE_PATH = """
        MATCH (n5:D {klist: []}) <-[r4]- (n4 {k4: 'f', k8: true}) -[]-> (n1)
        RETURN labels(n4)[0] + '/' + labels(n5)[0] + '/' + n1.k7 AS binding
        """;

    // Regression: #7366
    /** The reporter's LEFT query: the named path stays in scope across the subquery and the MATCH that follows. */
    @Test
    void aNamedPathInScopeDoesNotBlockTheFollowingMatch() {
      final List<Object> bindings = commandColumn(CREATE_NAMED_PATH + """
          CALL (*) { RETURN n0 AS n1 OFFSET 0 }
          """ + MATCH_BACK_OVER_THE_PATH, "binding");

      assertThat(bindings)
          .as("the :C vertex reaches n1 and the :D vertex by one edge each, so the pattern has one match")
          .containsExactly("C/D/q");
    }

    // Regression: #7366
    /**
     * The subquery was never needed to show it: the {@code CREATE} that binds the path can be followed straight
     * by the {@code MATCH}. The smallest shape there is, and the one a regression would reintroduce first.
     */
    @Test
    void aMatchStraightAfterTheCreateThatBoundThePathIsEnoughToShowIt() {
      assertThat(commandColumn(CREATE_NAMED_PATH + """
          MATCH (n5:D {klist: []}) <-[r4]- (n4 {k4: 'f', k8: true}) -[]-> (n0)
          RETURN labels(n4)[0] + '/' + labels(n5)[0] + '/' + n0.k7 AS binding""", "binding"))
          .containsExactly("C/D/q");
    }

    // Regression: #7366
    /**
     * The reporter's RIGHT query and their control, which differ from the first query above by nothing that can
     * change a row: the first materializes the single row into a map and restores the same bindings from it, the
     * second replaces the subquery with the identity projection it amounts to. Both answered correctly while the
     * direct form did not, and that discrepancy is the whole of the report - so they are pinned against it rather
     * than against a literal.
     */
    @Test
    void theMaterializedAndProjectedFormsAnswerTheSame() {
      final String direct = CREATE_NAMED_PATH + """
          CALL (*) { RETURN n0 AS n1 OFFSET 0 }
          """ + MATCH_BACK_OVER_THE_PATH;
      final String materialized = CREATE_NAMED_PATH + """
          CALL (*) { RETURN n0 AS n1 OFFSET 0 }
          WITH {n0: n0, n1: n1} AS row
          WITH collect(row) AS rows
          UNWIND rows AS row
          WITH row.n0 AS n0, row.n1 AS n1
          """ + MATCH_BACK_OVER_THE_PATH;
      final String projected = CREATE_NAMED_PATH + """
          WITH n0 AS n1
          """ + MATCH_BACK_OVER_THE_PATH;

      assertThat(commandColumn(direct, "binding")).isEqualTo(commandColumn(materialized, "binding"));
      assertThat(commandColumn(direct, "binding")).isEqualTo(commandColumn(projected, "binding"));
      assertThat(commandColumn(direct, "binding")).containsExactly("C/D/q");
    }

    // Regression: #7366
    /**
     * A {@code WITH} that keeps the path answered correctly even before the fix, because the old exclusion list
     * carried what a WITH bound. It is the control the reporter's failing form has to agree with, and it has to
     * keep answering this way now that the rule reaches it by a different route.
     */
    @Test
    void aWithThatKeepsThePathAnswersTheSameWay() {
      assertThat(commandColumn(CREATE_NAMED_PATH + """
          WITH p0, n0 AS n1
          """ + MATCH_BACK_OVER_THE_PATH, "binding")).containsExactly("C/D/q");
    }

    // Regression: #7366
    /** A path a previous {@code MATCH} bound is no more one of the next clause's relationships than a created one is. */
    @Test
    void aPathBoundByAnEarlierMatchDoesNotBlockTheFollowingMatchEither() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (:A {id: 1}) -[:E]-> (:B {klist: [], k7: 'q'}) <-[:R]- (:C {k4: 'f', k8: true}) -[:E2]-> (:D {klist: []})"));

      assertThat(queryColumn("""
          MATCH p1 = (:A)-[:E]->(n0:B)<-[:R]-(:C)-[:E2]->(:D)
          WITH p1, n0 AS n1
          """ + MATCH_BACK_OVER_THE_PATH, "binding")).containsExactly("C/D/q");
    }

    // Regression: #7366
    /**
     * The guard against fixing this the other way round. Uniqueness has to keep firing for a path the MATCH
     * itself binds: {@code p} and the hop beside it belong to one clause, so they must take different edges,
     * and with only one edge in the graph there is nothing to return. Split across two clauses the same two
     * patterns are free to take it twice.
     */
    @Test
    void aPathTheSameClauseBindsStillTakesItsEdgesOutOfReach() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1})-[:E]->(:B {id: 2})"));

      assertThat(queryColumn("MATCH p = (x:A)-[:E]->(y:B), (x)-[r]->(z) RETURN z.id AS id", "id"))
          .as("r would have to be the edge p already holds")
          .isEmpty();
      assertThat(queryColumn("MATCH p = (x:A)-[:E]->(y:B), (x)-[r*1..1]->(z) RETURN z.id AS id", "id"))
          .as("a variable-length hop reads the same scope")
          .isEmpty();
      assertThat(queryColumn("MATCH p = (x:A)-[:E]->(y:B), (x)((u)-[:E]->(v)){1,1}(z) RETURN z.id AS id", "id"))
          .as("and so does a quantified path pattern")
          .isEmpty();

      assertThat(queryColumn("""
          MATCH p = (x:A)-[:E]->(y:B)
          MATCH (x)-[r]->(z)
          RETURN z.id AS id""", "id"))
          .as("two clauses, so the second is free to bind the edge the first one's path holds")
          .containsExactly(2);
    }

    // Regression: #7366
    /** A carried path leaves a variable-length hop free to walk the edges it holds. */
    @Test
    void aCarriedPathDoesNotBlockAVariableLengthHop() {
      assertThat(commandColumn(CREATE_NAMED_PATH + """
          CALL (*) { RETURN n0 AS n1 OFFSET 0 }
          MATCH (n1)<-[r*1..1]-(w)
          RETURN labels(w)[0] AS label""", "label"))
          .as("both edges into n0 are p0's, and both are still reachable")
          .containsExactlyInAnyOrder("A", "C");
    }

    // Regression: #7366
    /** Nor a quantified path pattern, which does its own isomorphism bookkeeping off the same scope. */
    @Test
    void aCarriedPathDoesNotBlockAQuantifiedPathPattern() {
      assertThat(commandColumn(CREATE_NAMED_PATH + """
          CALL (*) { RETURN n0 AS n1 OFFSET 0 }
          MATCH (c:C)((u)-[:E2]->(v)){1,1}(d:D)
          RETURN labels(d)[0] AS label""", "label"))
          .as("the group walks p0's :E2 edge")
          .containsExactly("D");
    }

    /**
     * {@code command} rather than {@code query}: the reporter's queries write before they read. The transaction
     * is opened here rather than at the call sites, since every one of them needs it and none of them nests.
     */
    private List<Object> commandColumn(final String cypher, final String column) {
      final List<Object> values = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet result = database.command("opencypher", cypher)) {
          while (result.hasNext())
            values.add(result.next().getProperty(column));
        }
      });
      return values;
    }

    private List<Object> queryColumn(final String cypher, final String column) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet result = database.query("opencypher", cypher)) {
        while (result.hasNext()) {
          final Result row = result.next();
          values.add(row.getProperty(column));
        }
      }
      return values;
    }
  }

  /**
   * Issue #6310: the row count of one MATCH must not depend on the shape of the clauses around it.
   * <p>
   * The reported pair - the same {@code OPTIONAL MATCH} read once through {@code WITH *} and once through a
   * {@code map -> collect -> UNWIND} round trip - was the Cartesian-product defect of issue #6311 and is covered
   * by {@link CypherWithStarScopeIssue6311Test}; it is pinned again here in the reporter's own spelling because
   * that spelling routes the MATCH through the traditional (non-optimizer) plan, which #6311's tests do not.
   * <p>
   * What the reported invariant also uncovered is a second, independent way the same MATCH could answer
   * differently depending on which plan ran it: Cypher scopes relationship uniqueness to the whole MATCH clause,
   * so two comma-separated pattern parts of one clause may never bind the same relationship. The traditional plan
   * decided per pattern part whether a hop had to bind its edge at all, so a part that could not collide with
   * itself - typically a single-hop part - bound nothing, and the uniqueness check of a later part had nothing to
   * compare against. The cost-based optimizer got this right, so the very same MATCH answered 0 rows on its own
   * and 4 inside a {@code CALL} subquery, after an {@code OPTIONAL}, or next to a named path.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class MatchClauseUniqueness extends TestHelper {

    @Override
    protected void beginTest() {
      // Three disjoint C -> E -> A chains, plus one extra C that feeds the first E, so that a pattern which
      // ignores relationship uniqueness has a strictly larger answer than one which honours it.
      database.command("opencypher", "CREATE (a1:A {n:'a1'})<-[:R]-(e1:E {n:'e1'})<-[:R]-(c1:C {n:'c1'})");
      database.command("opencypher", "CREATE (a2:A {n:'a2'})<-[:R]-(e2:E {n:'e2'})<-[:R]-(c2:C {n:'c2'})");
      database.command("opencypher", "CREATE (a3:A {n:'a3'})<-[:R]-(e3:E {n:'e3'})<-[:R]-(c3:C {n:'c3'})");
      database.command("opencypher", "MATCH (e:E {n:'e1'}), (c:C {n:'c2'}) CREATE (c)-[:R]->(e)");
    }

    // ---------------------------------------------------------------------------------------------------------
    // The reported pair: materialising the bindings through collect/UNWIND must not change the row count.
    // ---------------------------------------------------------------------------------------------------------

    // Regression: #6310
    @Test
    void materializingThroughCollectAndUnwindKeepsTheCardinality() {
      final long direct = count("""
          CALL {
            OPTIONAL MATCH (n0:A), (n3:C)-[]->(:E)-[]->(n0)
            WITH *
            UNWIND [1] AS k
            RETURN count(*) AS rows
          }
          RETURN rows""");

      final long materialized = count("""
          CALL {
            OPTIONAL MATCH (n0:A), (n3:C)-[]->(:E)-[]->(n0)
            WITH {n0: n0, n3: n3} AS x
            WITH collect(x) AS xs
            UNWIND xs AS x
            WITH x.n0 AS n0, x.n3 AS n3
            UNWIND [1] AS k
            RETURN count(*) AS rows
          }
          RETURN rows""");

      // c1 -> e1 -> a1, c2 -> e1 -> a1, c2 -> e2 -> a2, c3 -> e3 -> a3: the join on n0 is what makes it 4 and
      // not 3 x 4, and the two anonymous hops of the single pattern part are always distinct edges.
      // This asserts the two forms AGREE; the pre-fix 4-vs-2 divergence itself is demonstrated in
      // CypherWithStarScopeIssue6311Test, which pins the WITH * Cartesian product that caused it.
      assertThat(direct).isEqualTo(4);
      assertThat(materialized).isEqualTo(direct);
    }

    // ---------------------------------------------------------------------------------------------------------
    // Relationship uniqueness spans the comma: the answer may not depend on which plan ran the clause.
    // ---------------------------------------------------------------------------------------------------------

    /**
     * The only {@code (:E)-[]->(n0:A)} edge for a given {@code n0} is the one {@code r1} already holds, so
     * {@code r2} can never be a different relationship and the clause matches nothing at all.
     */
    private static final String COLLIDING = "MATCH (n0:A)<-[r1]-(:E), (n3:C)-[]->(:E)-[r2]->(n0)";

    // Regression: #6310
    @Test
    void aRelationshipIsNotSharedBetweenTwoCommaSeparatedPatternParts() {
      assertThat(rows(COLLIDING + " RETURN n0.n AS a, n3.n AS c")).isEmpty();
    }

    // Regression: #6310
    @Test
    void optionalMatchScopesUniquenessToTheWholeClause() {
      // An OPTIONAL MATCH that matches nothing still yields its one all-null row.
      assertThat(rows(COLLIDING.replace("MATCH", "OPTIONAL MATCH") + " RETURN n0.n AS a, n3.n AS c"))
          .containsExactly("null|null");
    }

    // Regression: #6310
    @Test
    void aCallSubqueryScopesUniquenessToTheWholeClause() {
      assertThat(rows("CALL { " + COLLIDING + " RETURN n0.n AS a, n3.n AS c } RETURN a, c")).isEmpty();
      assertThat(count("CALL { " + COLLIDING + " WITH * UNWIND [1] AS k RETURN count(*) AS rows } RETURN rows"))
          .isEqualTo(0);
    }

    // Regression: #6310
    @Test
    void aNamedPathOnOnePartScopesUniquenessToTheWholeClause() {
      assertThat(rows("MATCH (n0:A)<-[r1]-(:E), p = (n3:C)-[]->(:E)-[r2]->(n0) RETURN n0.n AS a, n3.n AS c"))
          .isEmpty();
    }

    // Regression: #6310
    @Test
    void anExistsSubqueryScopesUniquenessToTheWholeClause() {
      assertThat(rows("""
          MATCH (n3:C)
          WHERE EXISTS { MATCH (n0:A)<-[r1]-(:E), (n3)-[]->(:E)-[r2]->(n0) }
          RETURN n3.n AS a, '' AS c""")).isEmpty();
    }

    // Regression: #6310
    @Test
    void anonymousHopsAreHeldToTheSameRule() {
      // Nothing names the relationships, so the plan has to bind them itself to be able to compare them.
      assertThat(rows("CALL { MATCH (n0:A)<-[]-(:E), (n3:C)-[]->(:E)-[]->(n0) RETURN n0.n AS a, n3.n AS c } RETURN a, c"))
          .isEmpty();
    }

    // Regression: #6310
    /**
     * A variable-length hop's declared endpoints are the endpoints of the whole path, not of any one edge it
     * binds: everything between the first and the last edge starts and ends at a node the pattern says nothing
     * about. So {@code (x:C)-[*1..2]->(y:A)} and {@code (p:E)-[]->(q:A)} look endpoint-disjoint on their written
     * ends - no vertex is both a {@code :C} and an {@code :E} - while the second edge of every path the first
     * one walks is exactly an edge the second part matches.
     */
    @Test
    void aVariableLengthHopMayNotBorrowAnEdgeFromAnotherPart() {
      // 4 paths x 3 (:E)-[]->(:A) edges, less the 4 pairings in which they are the same edge.
      assertThat(rows("MATCH (x:C)-[*1..2]->(y:A), (p:E)-[]->(q:A) RETURN x.n AS a, p.n AS c")).hasSize(8);
      assertThat(rows(
          "CALL { MATCH (x:C)-[*1..2]->(y:A), (p:E)-[]->(q:A) RETURN x.n AS a, p.n AS c } RETURN a, c")).hasSize(8);
    }

    // Regression: #6310, #14996
    /**
     * A shortestPath() part takes part in no relationship uniqueness with the other parts of its clause (as on Neo4j): 4
     * shortest paths x 3 {@code (:E)-[]->(:A)} edges, whether the path is named or not and whichever part is written first.
     * The named form used to answer 8, excluding the path's edges from the hop written after it only.
     */
    @Test
    void aShortestPathPartTakesPartInNoUniqueness() {
      assertThat(rows("MATCH p1 = shortestPath((x:C)-[*1..2]->(y:A)), (p:E)-[]->(q:A) RETURN x.n AS a, p.n AS c"))
          .hasSize(12);
      assertThat(rows("MATCH shortestPath((x:C)-[*1..2]->(y:A)), (p:E)-[]->(q:A) RETURN x.n AS a, p.n AS c"))
          .hasSize(12);
      assertThat(rows("MATCH (p:E)-[]->(q:A), p1 = shortestPath((x:C)-[*1..2]->(y:A)) RETURN x.n AS a, p.n AS c"))
          .hasSize(12);
    }

    // Regression: #6310
    @Test
    void aSingleEdgeVariableLengthHopKeepsTheEndpointProof() {
      // Capped at one edge, so its written endpoints ARE the edge's and the proof applies again - here it
      // proves nothing (both ends are :E -> :A), and uniqueness still removes the 3 same-edge pairings.
      assertThat(rows("MATCH (x:E)-[*1..1]->(y:A), (p:E)-[]->(q:A) RETURN x.n AS a, p.n AS c")).hasSize(6);
    }

    // ---------------------------------------------------------------------------------------------------------
    // The rule stops at the clause boundary, and the fast path it costs must not be paid where it is not owed.
    // ---------------------------------------------------------------------------------------------------------

    // Regression: #6310
    @Test
    void twoMatchClausesMayShareTheSameRelationship() {
      // Uniqueness is per MATCH clause: split across two clauses the same edge is allowed in both.
      assertThat(rows("MATCH (n0:A)<-[r1]-(:E) MATCH (n3:C)-[]->(:E)-[r2]->(n0) RETURN n0.n AS a, n3.n AS c"))
          .containsExactlyInAnyOrder("a1|c1", "a1|c2", "a2|c2", "a3|c3");
    }

    // Regression: #6310
    @Test
    void typeDisjointPartsStillMatch() {
      // No shared edge is possible between an :S hop and an :R hop, so the clause matches normally.
      database.command("opencypher", "MATCH (a:A {n:'a1'}) CREATE (a)-[:S]->(:D {n:'d1'})");
      assertThat(rows("MATCH (n0:A)-[s:S]->(:D), (n3:C)-[]->(:E)-[r:R]->(n0) RETURN n0.n AS a, n3.n AS c"))
          .containsExactlyInAnyOrder("a1|c1", "a1|c2");
    }

    // Regression: #6310
    @Test
    void endpointDisjointPartsStillMatch() {
      // Same edge type on both parts, but no vertex is both an :E and a :C, so the two hops cannot be the
      // same edge and the clause matches normally.
      // c2 twice per :A - it has two outgoing :R edges into :E - for the full 3 x 4 product.
      assertThat(rows("MATCH (:E)-[r1:R]->(n0:A), (n3:C)-[r2:R]->(:E) RETURN n0.n AS a, n3.n AS c"))
          .containsExactlyInAnyOrder("a1|c1", "a1|c2", "a1|c2", "a1|c3", "a2|c1", "a2|c2", "a2|c2", "a2|c3",
              "a3|c1", "a3|c2", "a3|c2", "a3|c3");
    }

    // Regression: #6310
    @Test
    void aSupertypeHopAndASubtypeHopCanBeTheSameEdge() {
      // An edge of a sub-type matches the super-type pattern too, so [:BASE] and [:SUB] are not disjoint and
      // the two parts may not both bind the one edge that exists.
      database.command("sql", "CREATE VERTEX TYPE V");
      database.command("sql", "CREATE EDGE TYPE BASE");
      database.command("sql", "CREATE EDGE TYPE SUB EXTENDS BASE");
      database.command("opencypher", "CREATE (:V {n:'v1'})-[:SUB]->(:V {n:'v2'})");

      assertThat(rows("CALL { MATCH (x:V)-[r1:BASE]->(:V), (y:V)-[r2:SUB]->(:V) RETURN x.n AS a, y.n AS c } RETURN a, c"))
          .isEmpty();
      assertThat(rows("MATCH (x:V)-[r1:BASE]->(:V), (y:V)-[r2:SUB]->(:V) RETURN x.n AS a, y.n AS c")).isEmpty();
    }

    // Regression: #6310
    /**
     * An undirected hop has no OUT and no IN end to compare, so the endpoint proof has to decline outright.
     * Were it to guess - reading {@code (x:E)-[]-(y:A)} as if it were written {@code <-}, so that :A is the
     * edge's OUT vertex - it would find :A disjoint from the other part's :E and "prove" the two hops
     * distinct. They are not: undirected, this hop walks the very edge the other part matches.
     */
    @Test
    void aBothDirectionHopGetsNoEndpointProof() {
      // 3 undirected :E-:A edges x 3 (:E)-[]->(:A) edges, less the 3 pairings that are the same edge.
      assertThat(rows("MATCH (x:E)-[]-(y:A), (p:E)-[]->(q:A) RETURN x.n AS a, p.n AS c")).hasSize(6);
    }

    // Regression: #6310
    @Test
    void aZeroLengthHopSharesNoEdgeWithAnybody() {
      // [*0..0] binds no edge, so it neither collides with the other part nor costs it its fast path:
      // 3 zero-length :C bindings x the 3 (:E)-[]->(:A) edges, nothing removed.
      assertThat(rows("MATCH (x:C)-[*0..0]->(y), (p:E)-[]->(q:A) RETURN x.n AS a, p.n AS c")).hasSize(9);
    }

    // Regression: #6310
    @Test
    void aTypeDisjointVariableLengthHopStillMatches() {
      // The type proof survives the variable length - every edge of a [:R*1..2] hop is an :R - so an :S hop
      // next to it keeps the fast path and the clause matches in full.
      database.command("opencypher", "MATCH (a:A {n:'a1'}) CREATE (a)-[:S]->(:D {n:'d1'})");
      assertThat(rows("MATCH (n0:A)-[:S]->(:D), (x:C)-[:R*1..2]->(y:A) RETURN n0.n AS a, x.n AS c"))
          .containsExactlyInAnyOrder("a1|c1", "a1|c2", "a1|c2", "a1|c3");
    }

    // Regression: #6310
    @Test
    void aSelfContainedSinglePartIsUnaffected() {
      assertThat(rows("MATCH (n3:C)-[]->(:E)-[]->(n0:A) RETURN n0.n AS a, n3.n AS c"))
          .containsExactlyInAnyOrder("a1|c1", "a1|c2", "a2|c2", "a3|c3");
    }

    // Regression: #6310
    /**
     * Which plan runs a clause decides which implementation supplies its uniqueness, so pin the routing
     * rather than assuming it. Ordinary variable-length MATCH now uses {@code VarLengthExpand}; when a
     * comma separates disconnected relationship components, the physical Cartesian product applies the
     * clause-wide relationship-uniqueness check to each candidate pair before merging it into a row,
     * rather than merging first and filtering afterward. A shortestPath takes no part in the uniqueness
     * of the clause (#14996), and is searched for by {@code ShortestPathJoin} (#15593).
     */
    @Test
    void theOptimizerRoutesVariableLengthHopsAndShortestPaths() {
      assertThat(planOf("MATCH (x:C)-[*1..2]->(y:A), (p:E)-[]->(q:A) RETURN x.n AS a"))
          .contains("VarLengthExpand")
          .contains("RelationshipUniquenessFilter")
          .doesNotContain("Traditional Execution");
      assertThat(planOf("MATCH p1 = shortestPath((x:C)-[*1..2]->(y:A)), (p:E)-[]->(q:A) RETURN x.n AS a"))
          .contains("ShortestPathJoin")
          .doesNotContain("RelationshipUniquenessFilter")
          .doesNotContain("Traditional Execution");
      assertThat(planOf("MATCH (x:C)-[*1..2]->(y:A) RETURN x.n AS a"))
          .contains("VarLengthExpand")
          .doesNotContain("Traditional Execution");
      assertThat(planOf("MATCH (n0:A)<-[r1]-(:E), (n3:C)-[]->(:E)-[r2]->(n0) RETURN n0.n AS a"))
          .doesNotContain("Traditional Execution");
    }

    // Regression: #6310
    /**
     * The pushdown check runs incrementally, one join at a time, so a conflict between the FIRST and
     * THIRD of three disconnected components - never adjacent in the join chain - has to be caught by
     * the second join carrying the first component's binding forward in its merged row, not by any
     * single join comparing the two directly.
     */
    @Test
    void uniquenessIsEnforcedAcrossThreeDisconnectedComponents() {
      database.command("opencypher", "CREATE (:N {n:'x1'})-[:R]->(:N {n:'y1'})");
      database.command("opencypher", "CREATE (:N {n:'x2'})-[:R]->(:N {n:'y2'})");
      database.command("opencypher", "CREATE (:N {n:'x3'})-[:R]->(:N {n:'y3'})");

      final String match = "MATCH (a1:N)-[r1:R]->(b1:N), (a2:N)-[r2:R]->(b2:N), (a3:N)-[r3:R]->(b3:N) ";

      assertThat(planOf(match + "RETURN count(*) AS rows")).doesNotContain("Traditional Execution");

      // 3 x 3 x 3 = 27 candidate triples, minus every triple that reuses an edge: only the 3! = 6
      // permutations where r1, r2 and r3 are pairwise distinct edges survive.
      assertThat(count(match + "RETURN count(*) AS rows")).isEqualTo(6);
    }

    private String planOf(final String query) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
        assertThat(rs.hasNext()).isTrue();
        return String.valueOf(rs.next().<Object>getProperty("executionPlan"));
      }
    }

    private List<String> rows(final String query) {
      final List<String> out = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          out.add(r.<Object>getProperty("a") + "|" + r.<Object>getProperty("c"));
        }
      }
      return out;
    }

    private long count(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return ((Number) rs.next().getProperty("rows")).longValue();
      }
    }
  }

  /**
   * Regression test for #11585: when the first part of a MATCH is an anonymous relationship with an indexed inline property,
   * {@code MATCH EDGE BY INDEX} answered it without binding the relationship to anything, so a later part of the same MATCH
   * could bind the very same relationship again. Every relationship of one MATCH binds a different relationship, comma
   * separated parts included.
   */
  @Nested
  class EdgeIndexSeedRelationshipUniqueness extends TestHelper {

    private static final String[] QUERIES = {
        "MATCH (s)-[:REL {k: 2}]->(o), (s)-[]->(o2) RETURN count(*) AS c",
        "MATCH (s:Entity)-[:REL {k: 2}]->(o:Entity), (s)-[:REL]->(o2:Entity) RETURN count(*) AS c",
        "MATCH ()-[:REL {k: 2}]->(o), ()-[:REL]->(o) RETURN count(*) AS c",
        "MATCH (s)-[r:REL {k: 2}]->(o), (s)-[]->(o2) RETURN count(*) AS c" };

    @Override
    protected void beginTest() {
      database.command("sql", "CREATE VERTEX TYPE Entity");
      database.command("sql", "CREATE EDGE TYPE REL");
      database.command("sql", "CREATE PROPERTY REL.k INTEGER");
      database.transaction(() -> database.command("opencypher", "CREATE (:Entity {id: 1})-[:REL {k: 2}]->(:Entity {id: 2})"));
    }

    // Regression: #11585
    @Test
    void theSeededRelationshipIsNotBoundAgainByALaterPart() {
      for (final String query : QUERIES)
        assertThat(count(query)).as("no index: %s", query).isZero();

      database.command("sql", "CREATE INDEX ON REL (k) NOTUNIQUE");

      for (final String query : QUERIES) {
        assertThat(plan(query)).as(query).contains("MATCH EDGE BY INDEX");
        assertThat(count(query)).as("index: %s", query).isZero();
      }
    }

    // Regression: #11585
    @Test
    void aSecondRelationshipStillMatches() {
      database.command("sql", "CREATE INDEX ON REL (k) NOTUNIQUE");
      database.transaction(() -> database.command("opencypher",
          "MATCH (s:Entity {id: 1}) CREATE (s)-[:REL {k: 7}]->(:Entity {id: 3})"));

      assertThat(count("MATCH (s)-[:REL {k: 2}]->(o), (s)-[]->(o2) RETURN count(*) AS c")).isEqualTo(1L);
      assertThat(count("MATCH (s)-[:REL {k: 2}]->(o), (s)-[:REL]->(o2) RETURN o2.id AS c")).isEqualTo(3L);
    }

    // Regression: #11585
    @Test
    void aSeparateMatchClauseMayRebindTheSeededRelationship() {
      database.command("sql", "CREATE INDEX ON REL (k) NOTUNIQUE");
      final String query = "MATCH (s)-[:REL {k: 2}]->(o) MATCH (s)-[]->(o2) RETURN count(*) AS c";

      assertThat(plan(query)).contains("MATCH EDGE BY INDEX");
      assertThat(count(query)).isEqualTo(1L);
    }

    private long count(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }

    private String plan(final String query) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
        return rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
    }
  }

  // Regression: #13867
  /**
   * Regression for issue #13867: a MATCH clause that named the same relationship variable in two of its patterns
   * answered one row per edge, with the same edge bound to the variable in both patterns. Cypher's relationship
   * uniqueness says that a relationship must not occur more than once in a result, so the clause cannot match, and
   * Neo4j 5.26 answers it with no rows at all (with the RepeatedRelationshipReference notification).
   * <p>
   * The controls are the two spellings that are not a contradiction: the same variable in two MATCH clauses, and
   * two variables compared with a WHERE.
   *
   * @author shaunpatterson
   */
  @Nested
  class RepeatedRelationshipVariable extends TestHelper {
    @BeforeEach
    void createIssueGraph() {
      database.transaction(() -> database.command("opencypher", """
          CREATE (a:RepeatedRel {nid: 0}), (b:RepeatedRel {nid: 1}), (c:RepeatedRel {nid: 2}),
                 (a)-[:RR {rid: 0}]->(b), (b)-[:RR {rid: 1}]->(c), (c)-[:RR {rid: 2}]->(a)"""));
    }

    /**
     * The failure the issue is about: the clause cannot match, so it answers no rows.
     */
    @Test
    void aRelationshipVariableRepeatedInOneClauseAnswersNoRows() {
      assertThat(count("MATCH (a)-[r]->(b), (c)-[r]->(d) RETURN count(*) AS c")).isZero();
    }

    /**
     * The same clause, with the rows it must not answer: no row carries an edge twice.
     */
    @Test
    void noRowCarriesTheSameEdgeTwice() {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (a)-[r]->(b), (c)-[r]->(d) RETURN a.nid AS id, b.nid AS b, c.nid AS c, d.nid AS d, r.rid AS rid")) {
        assertThat(rs.hasNext()).isFalse();
      }
    }

    /**
     * The labelled spelling, which the optimizer would otherwise be allowed to plan.
     */
    @Test
    void aLabelledRepeatedVariableAnswersNoRows() {
      assertThat(count("MATCH (a:RepeatedRel)-[r:RR]->(b:RepeatedRel), (c:RepeatedRel)-[r:RR]->(d:RepeatedRel) RETURN count(*) AS c"))
          .isZero();
    }

    /**
     * The variable-length spelling: the second [r*1..2] was not checked against the list the first one bound, and the
     * clause answered the whole cross product of the two patterns.
     */
    @Test
    void aVariableLengthVariableRepeatedInOneClauseAnswersNoRows() {
      assertThat(count("MATCH (a)-[r*1..2]->(b), (c)-[r*1..2]->(d) RETURN count(*) AS c")).isZero();
    }

    /**
     * The variable-length spelling with every node labelled, which the planner's optimizer gate let through to the
     * optimizer, so a check on the step path alone missed it.
     */
    @Test
    void aLabelledVariableLengthVariableRepeatedInOneClauseAnswersNoRows() {
      assertThat(count("""
          MATCH (a:RepeatedRel)-[r:RR*1..2]->(b:RepeatedRel), (c:RepeatedRel)-[r:RR*1..2]->(d:RepeatedRel)
          RETURN count(*) AS c""")).isZero();
    }

    /**
     * A variable-length repetition where only one occurrence allows zero hops: the other needs a relationship, so the
     * list cannot be empty, and a non-empty list cannot be in the row twice.
     */
    @Test
    void aVariableLengthRepetitionWithOneNonEmptyOccurrenceAnswersNoRows() {
      assertThat(count("MATCH (a)-[r*0..2]->(b), (c)-[r*1..2]->(d) RETURN count(*) AS c")).isZero();
    }

    /**
     * Under OPTIONAL MATCH the clause matches nothing, so each input row comes out once with the clause's variables null.
     */
    @Test
    void anOptionalMatchAnswersOneNullRowPerInputRow() {
      final List<Object[]> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", """
          MATCH (n:RepeatedRel)
          OPTIONAL MATCH (n)-[r]->(b), (c)-[r]->(d)
          RETURN n.nid AS nid, r AS r, b AS b, c AS c, d AS d ORDER BY nid""")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          rows.add(new Object[] { row.getProperty("nid"), row.getProperty("r"), row.getProperty("b"), row.getProperty("c"),
              row.getProperty("d") });
        }
      }
      assertThat(rows).hasSize(3);
      for (int i = 0; i < rows.size(); i++) {
        assertThat(((Number) rows.get(i)[0]).intValue()).isEqualTo(i);
        assertThat(rows.get(i)[1]).isNull();
        assertThat(rows.get(i)[2]).isNull();
        assertThat(rows.get(i)[3]).isNull();
        assertThat(rows.get(i)[4]).isNull();
      }
    }

    /**
     * A leading OPTIONAL MATCH that cannot match answers one row of nulls.
     */
    @Test
    void aLeadingOptionalMatchAnswersOneRowOfNulls() {
      try (final ResultSet rs = database.query("opencypher", "OPTIONAL MATCH (a)-[r]->(b), (c)-[r]->(d) RETURN a AS a, r AS r")) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        assertThat((Object) row.getProperty("a")).isNull();
        assertThat((Object) row.getProperty("r")).isNull();
        assertThat(rs.hasNext()).isFalse();
      }
    }

    /**
     * The clause answers no row, but a write before it still runs for every row it was handed.
     */
    @Test
    void aWriteBeforeTheClauseStillRunsForEveryRow() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            UNWIND range(1, 3) AS i
            CREATE (m:RepeatedRelMarker {i: i})
            WITH m
            MATCH (a)-[r]->(b), (c)-[r]->(d)
            RETURN count(*) AS c""")) {
          assertThat(((Number) rs.next().getProperty("c")).longValue()).isZero();
        }
      });
      assertThat(count("MATCH (m:RepeatedRelMarker) RETURN count(m) AS c")).isEqualTo(3);
    }

    /**
     * The clause is planned to no row without building the scans of its patterns.
     */
    @Test
    void theClauseBuildsNoScan() {
      try (final ResultSet rs = database.query("opencypher",
          "PROFILE MATCH (a:RepeatedRel)-[r:RR]->(b:RepeatedRel), (c:RepeatedRel)-[r:RR]->(d:RepeatedRel) RETURN a")) {
        assertThat(rs.hasNext()).isFalse();
        final String plan = rs.getExecutionPlan().get().prettyPrint(0, 2);
        assertThat(plan).contains("NoRows");
        assertThat(plan).doesNotContain("Scan").doesNotContain("Expand");
      }
    }

    /**
     * The control: the same variable in two MATCH clauses is two clauses, and both bind the edge once.
     */
    @Test
    void theVariableInTwoClausesAnswersItsRows() {
      assertThat(count("MATCH (a)-[r]->(b) MATCH (c)-[r]->(d) RETURN count(*) AS c")).isEqualTo(3);
    }

    /**
     * The control: two variables compared with a WHERE cannot be the same edge in one clause, and answer no rows.
     */
    @Test
    void twoVariablesComparedAnswerNoRows() {
      assertThat(count("MATCH (a)-[r]->(b), (c)-[r2]->(d) WHERE r = r2 RETURN count(*) AS c")).isZero();
    }

    private long count(final String cypher) {
      try (final ResultSet rs = database.query("opencypher", cypher)) {
        final Result row = rs.next();
        return ((Number) row.getProperty("c")).longValue();
      }
    }
  }

  // Regression: #14996
  /**
   * Issue #14996: a named shortestPath() / allShortestPaths() path took part in relationship uniqueness against the hops
   * written after it in the same MATCH, so {@code MATCH p=shortestPath((x)-[*]->(y)), (x)-[r]->(y)} answered no row, while the
   * same clause with the path unnamed or written second answered one. A shortest path takes part in no relationship uniqueness
   * with the other patterns of its clause. Expected values are Neo4j 5.26's answers.
   */
  @Nested
  class ShortestPathUniqueness extends TestHelper {
    private static final String ENDS = "MATCH (x:N {id: 0}), (y:N {id: 1}) ";

    @Test
    void aHopAfterANamedShortestPathCanBindAnEdgeOfThePath() {
      oneEdge();
      assertThat(rows(ENDS + "MATCH p = shortestPath((x)-[*]->(y)), (x)-[r]->(y) RETURN r.k AS k, length(p) AS l"))
          .containsExactly("1/1");
      assertThat(rows(ENDS + "MATCH p = allShortestPaths((x)-[*]->(y)), (x)-[r]->(y) RETURN r.k AS k, length(p) AS l"))
          .containsExactly("1/1");
      assertThat(rows(ENDS + "MATCH p = shortestPath((x)-[*]->(y)), (x)-[r]->(y) WHERE length(p) = 1 "
          + "RETURN r.k AS k, length(p) AS l")).containsExactly("1/1");
      // A relationship variable written inside the shortest path does not bring its edges into the scope either
      assertThat(rows(ENDS + "MATCH p = shortestPath((x)-[rs*]->(y)), (x)-[r]->(y) RETURN r.k AS k, length(p) AS l"))
          .containsExactly("1/1");
      // Unchanged forms: the path unnamed, and the order swapped
      assertThat(rows(ENDS + "MATCH shortestPath((x)-[*]->(y)), (x)-[r]->(y) RETURN r.k AS k, 1 AS l")).containsExactly("1/1");
      assertThat(rows(ENDS + "MATCH (x)-[r]->(y), p = shortestPath((x)-[*]->(y)) RETURN r.k AS k, length(p) AS l"))
          .containsExactly("1/1");
    }

    @Test
    void optionalMatchKeepsTheRowAndStillNullsThePathWhenNothingMatches() {
      oneEdge();
      assertThat(rows(ENDS + "OPTIONAL MATCH p = shortestPath((x)-[*]->(y)), (x)-[r]->(y) RETURN r.k AS k, length(p) AS l"))
          .containsExactly("1/1");
      assertThat(rows(ENDS + "OPTIONAL MATCH p = shortestPath((y)-[*]->(x)), (x)-[r]->(y) RETURN r.k AS k, length(p) AS l"))
          .containsExactly("null/null");
    }

    @Test
    void thePathVariableStaysBoundForLaterClauses() {
      oneEdge();
      assertThat(rows(ENDS + "MATCH p = shortestPath((x)-[*]->(y)), (x)-[r]->(y) WITH p, r "
          + "MATCH ()-[s]->() WHERE s IN relationships(p) RETURN r.k AS k, s.k AS l")).containsExactly("1/1");
    }

    @Test
    void aMultiHopPatternAfterTheShortestPathCanWalkItsEdges() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (a:N {id: 0})-[:R {k: 1}]->(b:N {id: 1}), (b)-[:R {k: 2}]->(:N {id: 2})"));
      assertThat(rows("MATCH (x:N {id: 0}), (z:N {id: 2}) MATCH p = shortestPath((x)-[*]->(z)), (x)-[r]->(m)-[s]->(z) "
          + "RETURN r.k * 10 + s.k AS k, length(p) AS l")).containsExactly("12/2");
    }

    @Test
    void allShortestPathsOverParallelEdgesCombinesWithEveryEdge() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (a:N {id: 0})-[:R {k: 1}]->(b:N {id: 1}), (a)-[:R {k: 2}]->(b)"));
      assertThat(rows(ENDS + "MATCH p = allShortestPaths((x)-[*]->(y)), (x)-[r]->(y) "
          + "RETURN r.k AS k, relationships(p)[0].k AS l ORDER BY k, l")).containsExactly("1/1", "1/2", "2/1", "2/2");
    }

    /** The relationship list of an UNNAMED shortest path is kept out of the scope too: only the path variable used to be. */
    @Test
    void aHopAfterAnUnnamedShortestPathWithARelationshipVariableCanBindAnEdgeOfThePath() {
      oneEdge();
      assertThat(rows(ENDS + "MATCH shortestPath((x)-[rs*]->(y)), (x)-[r]->(y) RETURN r.k AS k, size(rs) AS l"))
          .containsExactly("1/1");
      assertThat(rows(ENDS + "MATCH p = allShortestPaths((x)-[rs*]->(y)), (x)-[r]->(y) RETURN r.k AS k, size(rs) AS l"))
          .containsExactly("1/1");
    }

    /** A later pattern's WHERE and inline map that read the path or its relationship list still see them bound. */
    @Test
    void aPredicateOfALaterPatternReadsTheShortestPath() {
      oneEdge();
      assertThat(rows(ENDS + "MATCH p = shortestPath((x)-[*]->(y)), (x)-[r]->(y) WHERE r.k = length(p) "
          + "RETURN r.k AS k, length(p) AS l")).containsExactly("1/1");
      assertThat(rows(ENDS + "MATCH p = shortestPath((x)-[rs*]->(y)), (x)-[r {k: size(rs)}]->(y) "
          + "RETURN r.k AS k, length(p) AS l")).containsExactly("1/1");
      assertThat(rows(ENDS + "MATCH p = shortestPath((x)-[rs*]->(y)), (x)-[r]->(y) WHERE r IN rs "
          + "RETURN r.k AS k, length(p) AS l")).containsExactly("1/1");
    }

    /** The relationship variable of a shortest path stays bound in its clause: a second shortest path cannot name it again. */
    @Test
    void aRelationshipVariableOfAShortestPathIsStillBoundInItsClause() {
      oneEdge();
      assertThatThrownBy(() -> rows(ENDS + "MATCH p = shortestPath((x)-[rs*]->(y)), q = shortestPath((x)-[rs*]->(y)) "
          + "RETURN 1 AS k, 1 AS l")).hasMessageContaining("VariableAlreadyBound");
    }

    /** The hops of the other patterns keep relationship uniqueness among themselves when the clause has a shortest path. */
    @Test
    void theOtherPatternsKeepRelationshipUniquenessAmongThemselves() {
      oneEdge();
      assertThat(rows(ENDS + "MATCH p = shortestPath((x)-[*]->(y)), (x)-[r]->(y), (x)-[s]->(y) RETURN r.k AS k, s.k AS l"))
          .isEmpty();
      assertThat(rows(ENDS + "MATCH (x)-[r]->(y), p = shortestPath((x)-[*]->(y)), (x)-[s]->(y) RETURN r.k AS k, s.k AS l"))
          .isEmpty();
    }

    /** An ordinary named path keeps relationship uniqueness with the other patterns of its clause, as on Neo4j. */
    @Test
    void anOrdinaryNamedPathKeepsRelationshipUniqueness() {
      oneEdge();
      assertThat(rows(ENDS + "MATCH p = (x)-[*]->(y), (x)-[r]->(y) RETURN r.k AS k, length(p) AS l")).isEmpty();
      assertThat(rows(ENDS + "MATCH p = (x)-[:R]->(y), (x)-[r]->(y) RETURN r.k AS k, length(p) AS l")).isEmpty();
    }

    private void oneEdge() {
      database.transaction(() -> database.command("opencypher", "CREATE (:N {id: 0})-[:R {k: 1}]->(:N {id: 1})"));
    }

    private List<String> rows(final String query) {
      final List<String> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          rows.add(row.getProperty("k") + "/" + row.getProperty("l"));
        }
      }
      return rows;
    }
  }

  /**
   * Regression tests for GitHub issue #15768: two hops over the types K1 and K2 can walk one relationship when its type extends both,
   * although neither type extends the other. The optimizer and the count push-downs took the two hops for disjoint and answered
   * matches that walk the relationship twice.
   */
  @Nested
  class RelationshipOfATypeThatExtendsTheTypesOfTwoHops extends TestHelper {
    @Override
    protected void beginTest() {
      for (final String type : new String[] { "VERTEX TYPE N", "EDGE TYPE K1", "EDGE TYPE K2", "EDGE TYPE E", "EDGE TYPE R" })
        database.command("sql", "CREATE " + type);
    }

    // Issue #15768
    @Test
    void twoHopsDoNotShareIt() {
      createBoth();
      createGraph();
      assertGraphRows();
    }

    // Issue #15768
    @Test
    void twoHopsDoNotShareItThroughAView() {
      createBoth();
      createGraph();
      final GraphAnalyticalView view = GraphAnalyticalView.builder(database).withName("commonSubtype").build();
      try {
        assertGraphRows();
      } finally {
        view.drop();
      }
    }

    // Issue #15768
    @Test
    void theTypeCanExtendThemThroughOthers() {
      database.command("sql", "CREATE EDGE TYPE S1 EXTENDS K1");
      database.command("sql", "CREATE EDGE TYPE BOTH EXTENDS S1, K2");
      createGraph();
      assertGraphRows();
    }

    // Issue #15768
    @Test
    void aTypeCreatedAfterThePlanCounts() {
      final String query = "MATCH (a:N)-[:K1]->(b:N)-[:K2]->(c:N) RETURN a.id, b.id, c.id";
      final String count = "MATCH (a:N)-[:K1]->(b:N)-[:K2]->(c:N) RETURN count(*)";
      database.transaction(() -> database.command("opencypher", "CREATE (:N {id: 2})-[:K1]->(:N {id: 1})-[:K2]->(:N {id: 3})").close());
      for (int i = 0; i < 3; i++) {
        assertThat(rows(query)).containsExactly("2-1-3");
        assertThat(rows(count)).containsExactly("1");
      }
      createBoth();
      database.transaction(() -> database.command("opencypher", "MATCH (n:N {id: 1}) CREATE (n)-[:BOTH]->(n)").close());
      assertThat(rows(query)).containsExactlyInAnyOrder("1-1-3", "2-1-1", "2-1-3");
      assertThat(rows(count)).containsExactly("3");
    }

    // Issue #15768
    @Test
    void theHopsOfACountWithANegatedPatternDoNotShareIt() {
      final String end = "(a:N)-[:E]->(b:N)<-[:E]-(c:N)-[:R]->(d:N) WHERE NOT (a)-[:E]->(c) AND a <> c";
      final String middle = "(a:N)<-[:E]-(b:N)<-[:R]-(c:N)-[:E]->(d:N) WHERE NOT (c)-[:E]->(a) AND a <> d";
      database.command("sql", "CREATE EDGE TYPE ER EXTENDS E, R");
      database.transaction(() -> database.command("opencypher",
          "CREATE (:N {id: 1})-[:E]->(b:N {id: 2})<-[:ER]-(:N {id: 3}), (b)-[:E]->(:N {id: 4})").close());
      // 3-2 is the one relationship of 3: it would have to be the second hop and the third, or the middle hop and the last
      assertRows(end);
      assertRows(middle);
      database.transaction(() -> database.command("opencypher", "MATCH (c:N {id: 3}) CREATE (c)-[:R]->(:N {id: 5})").close());
      assertRows(end, "1-2-3-5");
      assertRows(middle);
    }

    private void createBoth() {
      database.command("sql", "CREATE EDGE TYPE BOTH EXTENDS K1, K2");
    }

    /** A loop on 1 of both types, 2-1 of the first type and 1-3 of the second, and 5-6 of both types apart from them. */
    private void createGraph() {
      database.transaction(() -> database.command("opencypher", """
          CREATE (one:N {id: 1})-[:BOTH]->(one), (:N {id: 2})-[:K1]->(one)-[:K2]->(:N {id: 3}),
            (:N {id: 5})-[:BOTH]->(:N {id: 6})""").close());
    }

    private void assertGraphRows() {
      assertRows("(a:N)-[:K1]->(b:N)-[:K2]->(c:N)", "1-1-3", "2-1-1", "2-1-3");
      assertRows("(a:N)-[:K1|E]->(b:N)-[:K2|R]->(c:N)", "1-1-3", "2-1-1", "2-1-3");
      assertRows("(a:N)-[:K2]->(b:N)-[:K1]->(c:N)");
      // 5-6 would be walked there and back
      assertRows("(a:N)-[:K1]->(b:N)<-[:K2]-(c:N)", "2-1-1");
      assertRows("(a:N)-[:K1]->(b:N), (c:N)-[:K2]->(d:N) WHERE a.id = 5 AND c.id = 5");
      assertRows("(a:N)-[:K1]->(b:N), (c:N)-[:K2]->(d:N) WHERE a.id = 5 AND c.id = 1", "5-6-1-1", "5-6-1-3");
    }

    /** The pattern has these matches, one string of node ids each, on both paths, and as many when they are only counted. */
    private void assertRows(final String pattern, final String... expected) {
      final String nodes = pattern.contains("(d:N)") ? "a.id, b.id, c.id, d.id" : "a.id, b.id, c.id";
      assertThat(rows("MATCH " + pattern + " RETURN " + nodes)).as(pattern).containsExactlyInAnyOrder(expected);
      assertThat(rows("MATCH " + pattern + " RETURN count(*)")).as("count of " + pattern).containsExactly("" + expected.length);
      BothPaths.assertBothPathsAgree(database, "MATCH " + pattern + " RETURN " + nodes, Map.of());
      BothPaths.assertBothPathsAgree(database, "MATCH " + pattern + " RETURN count(*)", Map.of());
    }

    private List<String> rows(final String query) {
      final List<String> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final List<String> values = new ArrayList<>();
          for (final String name : row.getPropertyNames())
            values.add(String.valueOf(row.<Object>getProperty(name)));
          rows.add(String.join("-", values));
        }
      }
      return rows;
    }
  }
}
