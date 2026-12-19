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
import com.arcadedb.exception.InvalidPropertyTypeException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.QueryStatistics;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Regression tests for how openCypher SET writes: the order and snapshot of the items of one clause, one save per
 * record, a map SET on a new node, an EXISTS pattern as a SET value, the dynamic {@code n[key]} SET/REMOVE and a node or a
 * relationship as the right-hand side of {@code SET a = b} and {@code SET a += b}.
 *
 * Each nested class holds the regression tests of one GitHub issue, named in its Javadoc.
 */
class CypherSetWriteRegressionTest {
  /**
   * Regression test for GitHub issue #13466: {@code SET n.p = EXISTS((n)-[:R]->(:L))} was refused as a pattern expression in a
   * SET value. A pattern inside a function-style {@code exists()} is a boolean check, as in RETURN (issue #4993); a bare pattern
   * is still refused.
   */
  @Nested
  class SetExistsPattern extends TestHelper {
    private void createGraph() {
      database.transaction(() -> database.command("opencypher", "CREATE (:U {id: 1})-[:R]->(:L {id: 9}), (:U {id: 2})").close());
    }

    private List<Object> flagsById() {
      final List<Object> flags = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", "MATCH (u:U) RETURN u.has AS has ORDER BY u.id")) {
        while (rs.hasNext())
          flags.add(rs.next().getProperty("has"));
      }
      return flags;
    }

    // Regression: #13466
    @Test
    void setStoresTheBooleanOfAnExistsPattern() {
      createGraph();

      database.transaction(() -> database.command("opencypher", "MATCH (u:U) SET u.has = EXISTS((u)-[:R]->(:L))").close());

      assertThat(flagsById()).containsExactly(true, false);
    }

    // Regression: #13466
    @Test
    void setStoresTheNegationOfAnExistsPattern() {
      createGraph();

      database.transaction(() -> database.command("opencypher", "MATCH (u:U) SET u.has = NOT exists((u)-[:R]->(:L))").close());

      assertThat(flagsById()).containsExactly(false, true);
    }

    // Regression: #13466
    @Test
    void aBarePatternInASetValueIsStillRefused() {
      createGraph();

      assertThatThrownBy(() -> database.command("opencypher", "MATCH (u:U) SET u.has = (u)-[:R]->(:L)").close())
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("Pattern expressions are not allowed in SET values");
    }

    // Regression: #13466
    @Test
    void aBarePatternBesideAnExistsPatternIsStillRefused() {
      createGraph();

      assertThatThrownBy(
          () -> database.command("opencypher", "MATCH (u:U) SET u.has = [EXISTS((u)-[:R]->(:L)), (u)-[:R]->(:L)]").close())
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("Pattern expressions are not allowed in SET values");
    }

    // Regression: #13466
    @Test
    void setOfADynamicPropertyStoresTheBooleanOfAnExistsPattern() {
      createGraph();

      database.transaction(() -> database.command("opencypher", "MATCH (u:U) SET u['has'] = exists((u)-[:R]->(:L))").close());

      assertThat(flagsById()).containsExactly(true, false);
    }

    // Regression: #13466
    @Test
    void aParenthesizedPatternIsStillTheWholeArgumentOfExists() {
      createGraph();

      database.transaction(() -> database.command("opencypher", "MATCH (u:U) SET u.has = exists(((u)-[:R]->(:L)))").close());

      assertThat(flagsById()).containsExactly(true, false);
    }

    // Regression: #13466
    @Test
    void anExistsPatternInsideALargerSetValueIsEvaluatedPerRow() {
      createGraph();

      database.transaction(() -> database.command("opencypher",
          "MATCH (u:U) SET u.has = CASE WHEN exists((u)-[:R]->(:L)) THEN 'y' ELSE 'n' END").close());

      assertThat(flagsById()).containsExactly("y", "n");
    }

    // Regression: #13466
    /**
     * exists() tests the pattern only when the pattern is its whole argument. A pattern that is a part of the argument used to be
     * picked out of it and tested alone, the list or the function around it silently dropped.
     */
    @Test
    void aPatternThatIsOnlyAPartOfTheExistsArgumentIsRefused() {
      createGraph();

      for (final String value : new String[] { "exists([(u)-[:R]->(:L)])", "exists(coalesce((u)-[:R]->(:L)))",
          "exists((u)-[:R]->(:L) = true)" }) {
        assertThatThrownBy(() -> database.command("opencypher", "MATCH (u:U) SET u.has = " + value).close())
            .as(value)
            .isInstanceOf(CommandParsingException.class)
            .hasMessageContaining("Pattern expressions are not allowed in SET values");
        assertThatThrownBy(() -> database.command("opencypher", "MATCH (u:U) SET u['has'] = " + value).close())
            .as(value)
            .isInstanceOf(CommandParsingException.class)
            .hasMessageContaining("Pattern expressions are not allowed in SET values");
        assertThatThrownBy(() -> database.query("opencypher", "MATCH (u:U) RETURN " + value + " AS has").close())
            .as(value)
            .isInstanceOf(CommandParsingException.class)
            .hasMessageContaining("Pattern expressions are not allowed in RETURN projections");
      }
    }

    // Regression: #13466
    @Test
    void returnRefusesABarePatternBehindAnExistsPattern() {
      createGraph();

      assertThatThrownBy(
          () -> database.query("opencypher", "MATCH (u:U) RETURN exists((u)-[:R]->(:L)) AS a, [(u)-[:R]->(:L)] AS b").close())
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("Pattern expressions are not allowed in RETURN projections");
      assertThatThrownBy(
          () -> database.query("opencypher", "MATCH (u:U) RETURN [exists((u)-[:R]->(:L)), (u)-[:R]->(:L)] AS a").close())
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("Pattern expressions are not allowed in RETURN projections");
    }

    // Regression: #13466
    @Test
    void withAndLetProjectTheBooleanOfAnExistsPattern() {
      createGraph();

      database.transaction(
          () -> database.command("opencypher", "MATCH (u:U) WITH u, exists((u)-[:R]->(:L)) AS has SET u.has = has").close());
      assertThat(flagsById()).containsExactly(true, false);

      database.transaction(
          () -> database.command("opencypher", "MATCH (u:U) LET has = NOT exists((u)-[:R]->(:L)) SET u.has = has").close());
      assertThat(flagsById()).containsExactly(false, true);
    }

    // Regression: #13466
    @Test
    void withAndLetStillRefuseABarePattern() {
      createGraph();

      assertThatThrownBy(() -> database.command("opencypher", "MATCH (u:U) WITH u, (u)-[:R]->(:L) AS has SET u.has = 1").close())
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("Pattern expressions are not allowed in WITH projections");
      assertThatThrownBy(
          () -> database.command("opencypher", "MATCH (u:U) WITH u, exists([(u)-[:R]->(:L)]) AS has SET u.has = has").close())
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("Pattern expressions are not allowed in WITH projections");
      assertThatThrownBy(() -> database.command("opencypher", "MATCH (u:U) LET has = (u)-[:R]->(:L) SET u.has = 1").close())
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("Pattern expressions are not allowed in LET");
    }

    // Regression: #13466
    /**
     * In a WHERE the pattern of a CASE WHEN condition is a boolean, and exists() around the CASE tests the value of the CASE:
     * null (no branch taken) for the node without the relationship. Lowering the call to the pattern alone gave the same rows
     * here only by accident, so the THEN value is chosen to tell the two apart: the pattern matches node 1, the CASE is null
     * for it.
     */
    @Test
    void existsAroundACaseTestsTheValueOfTheCaseNotThePatternOfItsCondition() {
      createGraph();

      database.transaction(() -> database.command("opencypher",
          "MATCH (u:U) WHERE exists(CASE WHEN (u)-[:R]->(:L) THEN null ELSE 1 END) SET u.has = true").close());

      assertThat(flagsById()).containsExactly(null, true);
    }

    // Regression: #13466
    @Test
    void anExistsSubqueryWithAPatternPredicateIsNotABarePattern() {
      createGraph();

      database.transaction(() -> database.command("opencypher",
          "MATCH (u:U) SET u.has = EXISTS { MATCH (u)-[:R]->(x) WHERE (x)<-[:R]-() }").close());

      assertThat(flagsById()).containsExactly(true, false);
    }
  }

  /**
   * Regression test for GitHub issue #12832: in one SET clause, an item read the record from before the clause when an earlier
   * item of the clause was a map item ({@code n += {...}}, {@code n = {...}}), a label item, or a property item on another
   * variable, so {@code SET n += {b: n.a + 1}, n += {c: n.b}} left {@code c} unset and {@code SET m.a = 5, n.l = m.a} read
   * the old {@code m.a}. Those items now see the effect of every earlier item.
   * <p>
   * A run of consecutive property items on the same variable stays one simultaneous assignment (issue #5190, covered by
   * {@code CypherSetSnapshotIssue5190Test}): {@code SET a.x = a.y, a.y = a.x} still swaps.
   * <p>
   * A labelled {@code MATCH} runs on the optimizer path, an unlabelled one on the legacy step chain.
   */
  @Nested
  class SetItemOrder extends TestHelper {

    // Regression: #12832
    @Test
    void mapItemSeesTheEarlierMapItem() {
      assertThat(properties("CREATE (n:ZF {a: 1}) SET n += {b: n.a + 1}, n += {c: n.b} RETURN properties(n) AS p"))
          .isEqualTo(Map.of("a", 1L, "b", 2L, "c", 2L));
    }

    // Regression: #12832
    @Test
    void propertyItemSeesTheEarlierMapItem() {
      assertThat(properties("CREATE (n:ZF {a: 1}) SET n += {b: n.a + 1}, n.c = n.b RETURN properties(n) AS p"))
          .isEqualTo(Map.of("a", 1L, "b", 2L, "c", 2L));
    }

    // Regression: #12832
    @Test
    void mapItemSeesTheEarlierPropertyItem() {
      assertThat(properties("CREATE (n:ZF {a: 1}) SET n.b = n.a + 1, n += {c: n.b} RETURN properties(n) AS p"))
          .isEqualTo(Map.of("a", 1L, "b", 2L, "c", 2L));
    }

    // Regression: #12832
    @Test
    void mergeMapSeesTheEarlierReplaceMap() {
      assertThat(properties("CREATE (n:ZF {a: 1}) SET n = {b: n.a + 1}, n += {c: n.b} RETURN properties(n) AS p"))
          .isEqualTo(Map.of("b", 2L, "c", 2L));
    }

    // Regression: #12832
    @Test
    void mapItemsOnTheOptimizerPath() {
      createZf();
      try (final ResultSet rs = database.command("opencypher", "MATCH (n:ZF {a: 1}) SET n += {x: 5}, n += {y: n.x} RETURN n.x AS x, n.y AS y")) {
        final Result row = rs.next();
        assertThat(longOf(row, "x")).isEqualTo(5L);
        assertThat(longOf(row, "y")).isEqualTo(5L);
      }
      assertStored("MATCH (n:ZF) RETURN n.y AS v", 5L);
    }

    // Regression: #12832
    @Test
    void mapItemsOnTheLegacyPath() {
      createZf();
      try (final ResultSet rs = database.command("opencypher", "MATCH (n) WHERE n.a = 1 SET n += {x: 5}, n += {y: n.x} RETURN n.x AS x, n.y AS y")) {
        final Result row = rs.next();
        assertThat(longOf(row, "x")).isEqualTo(5L);
        assertThat(longOf(row, "y")).isEqualTo(5L);
      }
      assertStored("MATCH (n:ZF) RETURN n.y AS v", 5L);
    }

    // Regression: #12832
    @Test
    void mergeOnCreateSetSeesTheEarlierItem() {
      assertThat(properties("MERGE (n:ZF {k: 200}) ON CREATE SET n += {b: n.k + 1}, n += {c: n.b} RETURN properties(n) AS p"))
          .isEqualTo(Map.of("k", 200L, "b", 201L, "c", 201L));
    }

    // Regression: #12832
    @Test
    void mergeOnMatchSetSeesTheEarlierItem() {
      createZf();
      assertThat(properties("MERGE (n:ZF {a: 1}) ON MATCH SET n += {x: 7}, n.y = n.x RETURN properties(n) AS p"))
          .isEqualTo(Map.of("a", 1L, "x", 7L, "y", 7L));
    }

    // Regression: #12832
    @Test
    void foreachSetSeesTheEarlierItem() {
      createZf();
      database.command("opencypher", "MATCH (n:ZF {a: 1}) FOREACH (i IN [3] | SET n += {x: i}, n += {y: n.x})").close();
      assertStored("MATCH (n:ZF) RETURN n.y AS v", 3L);
    }

    // Regression: #12832
    @Test
    void propertyItemSeesAnotherVariableWrittenEarlier() {
      try (final ResultSet rs = database.command("opencypher",
          "CREATE (n:ZW {a: 1}), (m:ZW {a: 10}) SET m.a = 5, n.l = m.a RETURN n.l AS l, m.a AS a")) {
        final Result row = rs.next();
        assertThat(longOf(row, "l")).isEqualTo(5L);
        assertThat(longOf(row, "a")).isEqualTo(5L);
      }
    }

    // Regression: #12832
    @Test
    void propertyItemSeesAnotherMatchedVariableWrittenEarlier() {
      database.command("opencypher", "CREATE (:ZW {a: 1}), (:ZW {a: 2})").close();
      database.command("opencypher", "MATCH (n:ZW {a: 1}), (m:ZW {a: 2}) SET m.z = 5, n.z = m.z").close();
      assertStored("MATCH (n:ZW {a: 1}) RETURN n.z AS v", 5L);
    }

    // Regression: #12832
    @Test
    void readOfAnotherVariableBeforeItsWriteSeesTheOldValue() {
      try (final ResultSet rs = database.command("opencypher",
          "CREATE (n:ZW {a: 1}), (m:ZW {a: 10}) SET n.l = m.a, m.a = 5 RETURN n.l AS l, m.a AS a")) {
        final Result row = rs.next();
        assertThat(longOf(row, "l")).isEqualTo(10L);
        assertThat(longOf(row, "a")).isEqualTo(5L);
      }
    }

    // Regression: #12832
    @Test
    void itemAfterALabelItemSeesTheEarlierItems() {
      assertThat(properties("CREATE (n:ZW {a: 1}) SET n.b = 5, n:ZX, n.c = n.b RETURN properties(n) AS p"))
          .isEqualTo(Map.of("a", 1L, "b", 5L, "c", 5L));
    }

    // Regression: #12832
    @Test
    void itemAfterALabelItemSeesTheEarlierItemsOnAMatchedNode() {
      database.command("opencypher", "CREATE (:ZW {a: 1})").close();
      assertThat(properties("MATCH (n:ZW {a: 1}) SET n.b = 5, n:ZX, n.c = n.b RETURN properties(n) AS p"))
          .isEqualTo(Map.of("a", 1L, "b", 5L, "c", 5L));
      assertStored("MATCH (n:ZX) RETURN n.c AS v", 5L);
    }

    // Regression: #12832
    @Test
    void runOfSameVariablePropertyItemsStaysSimultaneous() {
      database.command("opencypher", "CREATE (:ZS {x: 1, y: 2})").close();
      database.command("opencypher", "MATCH (a:ZS) SET a.x = a.y, a.y = a.x").close();
      assertStored("MATCH (a:ZS) RETURN a.x AS v", 2L);
      assertStored("MATCH (a:ZS) RETURN a.y AS v", 1L);
    }

    // Regression: #12832
    @Test
    void foldedCreateSetKeepsEveryItem() {
      // Values that read nothing the CREATE makes are folded into the first write of the node (issue #11925)
      assertThat(properties("CREATE (n:ZG) SET n = {a: 1, b: 1}, n += {b: 2, c: 3}, n.d = 4 RETURN properties(n) AS p"))
          .isEqualTo(Map.of("a", 1L, "b", 2L, "c", 3L, "d", 4L));
      assertStored("MATCH (n:ZG) RETURN n.b AS v", 2L);
    }

    // Regression: #12832
    @Test
    void foldedMergeOnCreateSetKeepsEveryItem() {
      assertThat(properties("MERGE (n:ZH {k: 1}) ON CREATE SET n = {k: 1, a: 1}, n += {a: 2, b: 3} RETURN properties(n) AS p"))
          .isEqualTo(Map.of("k", 1L, "a", 2L, "b", 3L));
    }

    // Regression: #12832
    /**
     * A later group is refused after the earlier groups were written (here a null for a NOTNULL property, issue #13227): the
     * statement fails as a whole, so a transaction it opened itself leaves none of the clause behind.
     */
    @Test
    void aRefusedLaterGroupLeavesNothingWrittenInTheStatementTransaction() {
      createNotNullNode();
      final Throwable thrown = catchThrowable(() -> database.command("opencypher", "MATCH (n:ZN) SET n.a = 1, n += {req: null}").close());
      assertThat(thrown).isNotNull();
      assertThat(storedPropertyNames()).containsExactlyInAnyOrder("req");
    }

    // Regression: #12832
    /** The same refusal inside a caller's transaction: the rollback the failure leads to undoes the earlier groups too. */
    @Test
    void aRefusedLaterGroupLeavesNothingWrittenAfterTheCallerRollsBack() {
      createNotNullNode();
      database.command("opencypher", "CREATE (:ZW {k: 1})").close();
      final Throwable thrown = catchThrowable(() -> database.transaction(
          () -> database.command("opencypher", "MATCH (n:ZN), (m:ZW {k: 1}) SET m.a = 1, n.a = m.a, n += {req: null}").close()));
      assertThat(thrown).isNotNull();
      assertThat(storedPropertyNames()).containsExactlyInAnyOrder("req");
      try (final ResultSet rs = database.query("opencypher", "MATCH (m:ZW {k: 1}) RETURN m.a AS v")) {
        assertThat(rs.next().<Object>getProperty("v")).isNull();
      }
    }

    private void createNotNullNode() {
      database.command("sql", "CREATE VERTEX TYPE ZN");
      database.command("sql", "CREATE PROPERTY ZN.req STRING (notnull true)");
      database.command("opencypher", "CREATE (:ZN {req: 'x'})").close();
    }

    private Set<String> storedPropertyNames() {
      try (final ResultSet rs = database.query("sql", "SELECT FROM ZN")) {
        final Set<String> names = rs.next().getPropertyNames();
        assertThat(rs.hasNext()).isFalse();
        return names;
      }
    }

    private void createZf() {
      database.command("opencypher", "CREATE (:ZF {a: 1})").close();
    }

    private Map<String, Object> properties(final String cypher) {
      try (final ResultSet rs = database.command("opencypher", cypher)) {
        final Map<String, Object> p = rs.next().getProperty("p");
        assertThat(rs.hasNext()).isFalse();
        return normalized(p);
      }
    }

    private void assertStored(final String cypher, final long expected) {
      try (final ResultSet rs = database.query("opencypher", cypher)) {
        assertThat(longOf(rs.next(), "v")).isEqualTo(expected);
      }
    }

    private static Map<String, Object> normalized(final Map<String, Object> p) {
      final Map<String, Object> out = new HashMap<>();
      for (final Map.Entry<String, Object> e : p.entrySet())
        out.put(e.getKey(), e.getValue() instanceof Number n ? n.longValue() : e.getValue());
      return out;
    }

    private static Long longOf(final Result row, final String property) {
      final Object v = row.getProperty(property);
      return v == null ? null : ((Number) v).longValue();
    }
  }

  /**
   * Regression test for GitHub issue #12824: an openCypher {@code SET n.a = 2, n.b = 2, n.c = 2} saved the record once per
   * item, so a BEFORE/AFTER UPDATE trigger fired once per item and saw half-applied records. The items of one SET clause
   * are now applied together and every record the clause touches is saved once, as SQL {@code UPDATE} with several
   * assignments and Cypher {@code SET n += {...}} already did.
   * <p>
   * A labelled {@code MATCH} runs on the optimizer path and an unlabelled one on the legacy step chain: both build the same
   * SET step, and both are exercised.
   */
  @Nested
  class SetSingleSave extends TestHelper {

    @BeforeEach
    void setUpSchema() {
      database.command("sql", "CREATE VERTEX TYPE T");
      database.command("sql", "CREATE DOCUMENT TYPE Audit BUCKETS 1");
      database.command("sql",
          "CREATE TRIGGER bu BEFORE UPDATE ON TYPE T EXECUTE SQL 'INSERT INTO Audit SET phase = \"before\", k = $record.k, a = $record.a, b = $record.b, c = $record.c'");
      database.command("sql",
          "CREATE TRIGGER au AFTER UPDATE ON TYPE T EXECUTE SQL 'INSERT INTO Audit SET phase = \"after\", k = $record.k, a = $record.a, b = $record.b, c = $record.c'");
      insert("INSERT INTO T SET k = 1, a = 0, b = 0, c = 0");
    }

    // Regression: #12824
    @Test
    void multiItemSetFiresUpdateTriggersOnceWithFinalStateOnOptimizerPath() {
      database.command("opencypher", "MATCH (n:T) SET n.a = 2, n.b = 2, n.c = 2").close();

      assertThat(audit()).containsExactly("before k=1 a=2 b=2 c=2", "after k=1 a=2 b=2 c=2");
    }

    // Regression: #12824
    @Test
    void multiItemSetFiresUpdateTriggersOnceWithFinalStateOnLegacyPath() {
      database.command("opencypher", "MATCH (n) WHERE n.k = 1 SET n.a = 2, n.b = 2, n.c = 2").close();

      assertThat(audit()).containsExactly("before k=1 a=2 b=2 c=2", "after k=1 a=2 b=2 c=2");
    }

    // Regression: #12824
    @Test
    void multiItemSetInsideAnExplicitTransactionFiresOnce() {
      database.transaction(() -> database.command("opencypher", "MATCH (n:T) SET n.a = 2, n.b = 2, n.c = 2").close());

      assertThat(audit()).containsExactly("before k=1 a=2 b=2 c=2", "after k=1 a=2 b=2 c=2");
    }

    // Regression: #12824
    @Test
    void mixedItemShapesFireOnce() {
      database.command("opencypher", "MATCH (n:T) SET n['a'] = 3, n.b = null, n += {c: 3}").close();

      assertThat(audit()).containsExactly("before k=1 a=3 b=null c=3", "after k=1 a=3 b=null c=3");
    }

    // Regression: #12824
    @Test
    void clauseWritingTwoRecordsSavesEachOnce() {
      insert("INSERT INTO T SET k = 2, a = 0, b = 0, c = 0");

      database.command("opencypher", "MATCH (x:T {k: 1}), (y:T {k: 2}) SET x.a = 1, y.a = 2, x.b = 3").close();

      assertThat(audit()).containsExactlyInAnyOrder("before k=1 a=1 b=3 c=0", "after k=1 a=1 b=3 c=0", "before k=2 a=2 b=0 c=0",
          "after k=2 a=2 b=0 c=0");
    }

    // Regression: #12824
    @Test
    void mergeOnMatchSetFiresOnce() {
      database.command("opencypher", "MERGE (n:T {k: 1}) ON MATCH SET n.a = 5, n.b = 5, n.c = 5").close();

      assertThat(audit()).containsExactly("before k=1 a=5 b=5 c=5", "after k=1 a=5 b=5 c=5");
    }

    // Regression: #12824
    @Test
    void mergeFollowedBySetClauseFiresOnce() {
      database.command("opencypher", "MERGE (n:T {k: 1}) SET n.a = 6, n.b = 6, n.c = 6").close();

      assertThat(audit()).containsExactly("before k=1 a=6 b=6 c=6", "after k=1 a=6 b=6 c=6");
    }

    // Regression: #12824
    @Test
    void foreachSetFiresOnce() {
      database.command("opencypher", "MATCH (n:T) FOREACH (i IN [7] | SET n.a = i, n.b = i, n.c = i)").close();

      assertThat(audit()).containsExactly("before k=1 a=7 b=7 c=7", "after k=1 a=7 b=7 c=7");
    }

    // Regression: #12824
    @Test
    void rowFanoutStillSavesOncePerRowAndAccumulates() {
      database.command("opencypher", "MATCH (n:T) UNWIND [1, 2] AS i SET n.a = n.a + i, n.b = i").close();

      assertThat(audit()).containsExactly("before k=1 a=1 b=1 c=0", "after k=1 a=1 b=1 c=0", "before k=1 a=3 b=2 c=0",
          "after k=1 a=3 b=2 c=0");
    }

    // Regression: #12824
    @Test
    void laterClausesReadTheFinalValues() {
      try (final ResultSet rs = database.command("opencypher",
          "MATCH (n:T) SET n.a = 8, n.b = 9, n.c = 8 WITH n MATCH (m:T) WHERE m.a = 8 RETURN n.a AS a, n.b AS b, m.c AS c")) {
        final Result row = rs.next();
        assertThat(intOf(row, "a")).isEqualTo(8);
        assertThat(intOf(row, "b")).isEqualTo(9);
        assertThat(intOf(row, "c")).isEqualTo(8);
        assertThat(rs.hasNext()).isFalse();
      }
    }

    // Regression: #12824
    @Test
    void labelWriteInTheSameClauseKeepsEveryItem() {
      try (final ResultSet rs = database.command("opencypher", "MATCH (n:T) SET n.a = 9, n:Extra, n.b = 9 RETURN n")) {
        final Vertex v = rs.next().<Vertex>getProperty("n");
        assertThat(v.getType().instanceOf("T")).isTrue();
        assertThat(v.getType().instanceOf("Extra")).isTrue();
        assertThat(v.getLong("a")).isEqualTo(9L);
        assertThat(v.getLong("b")).isEqualTo(9L);
      }
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:Extra) RETURN n.a AS a, n.b AS b, n.c AS c")) {
        final Result row = rs.next();
        assertThat(intOf(row, "a")).isEqualTo(9);
        assertThat(intOf(row, "b")).isEqualTo(9);
        assertThat(intOf(row, "c")).isEqualTo(0);
      }
    }

    // Regression: #12824
    @Test
    void labelWriteOnAnotherRecordDoesNotSaveTheFirstOneTwice() {
      insert("INSERT INTO T SET k = 2, a = 0, b = 0, c = 0");

      database.command("opencypher", "MATCH (x:T {k: 1}), (y:T {k: 2}) SET x.a = 1, y:Extra, x.b = 3").close();

      assertThat(audit()).containsExactly("before k=1 a=1 b=3 c=0", "after k=1 a=1 b=3 c=0");
    }

    // Regression: #12824
    @Test
    void labelItemThatAddsNoLabelDoesNotSaveTwice() {
      database.command("opencypher", "MATCH (n:T) SET n.a = 1, n:T, n.b = 3").close();

      assertThat(audit()).containsExactly("before k=1 a=1 b=3 c=0", "after k=1 a=1 b=3 c=0");
    }

    // Regression: #12824
    @Test
    void labelWriteOnTheWrittenVertexFiresNoUpdateOnAHalfAppliedRecord() {
      database.command("opencypher", "MATCH (n:T) SET n.a = 9, n:Extra, n.b = 9").close();

      // The vertex the label write moves is deleted, so it is never saved half-applied (a=9 with b still 0)
      assertThat(audit()).doesNotContain("before k=1 a=9 b=0 c=0", "after k=1 a=9 b=0 c=0");
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:Extra) RETURN n.a AS a, n.b AS b")) {
        final Result row = rs.next();
        assertThat(intOf(row, "a")).isEqualTo(9);
        assertThat(intOf(row, "b")).isEqualTo(9);
        assertThat(rs.hasNext()).isFalse();
      }
    }

    // Regression: #12824
    @Test
    void labelWriteOnANeighbourKeepsTheWrittenVertexAndItsEdge() {
      insert("INSERT INTO T SET k = 2, a = 0, b = 0, c = 0");
      database.command("sql", "CREATE EDGE TYPE E");
      database.transaction(() -> database.command("opencypher", "MATCH (x:T {k: 1}), (y:T {k: 2}) CREATE (x)-[:E {w: 0}]->(y)").close());

      // The move of y re-creates the edge from x, so x and the edge carry what the clause wrote before the move
      database.command("opencypher", "MATCH (x:T {k: 1})-[r:E]->(y:T {k: 2}) SET x.a = 1, r.w = 5, y:Extra, x.b = 3").close();

      try (final ResultSet rs = database.query("opencypher",
          "MATCH (x:T {k: 1})-[r:E]->(y:Extra) RETURN x.a AS a, x.b AS b, r.w AS w, y.k AS k")) {
        final Result row = rs.next();
        assertThat(intOf(row, "a")).isEqualTo(1);
        assertThat(intOf(row, "b")).isEqualTo(3);
        assertThat(intOf(row, "w")).isEqualTo(5);
        assertThat(intOf(row, "k")).isEqualTo(2);
        assertThat(rs.hasNext()).isFalse();
      }
      try (final ResultSet rs = database.query("sql", "SELECT count(*) AS n FROM E")) {
        assertThat(intOf(rs.next(), "n")).isEqualTo(1);
      }
      // The move rewrites the edge list of x, which is a save of x of its own: x cannot be saved only once here, but the last
      // UPDATE its triggers see is the final state of the clause
      final List<String> audit = audit();
      assertThat(audit).isNotEmpty();
      assertThat(audit.get(audit.size() - 2)).isEqualTo("before k=1 a=1 b=3 c=0");
      assertThat(audit.get(audit.size() - 1)).isEqualTo("after k=1 a=1 b=3 c=0");
    }

    // Regression: #12824
    @Test
    void expressionTargetWritesOnTheUnsavedCopyOfAnEarlierItem() {
      insert("INSERT INTO T SET k = 2, a = 0, b = 0, c = 0");
      database.command("sql", "CREATE EDGE TYPE E");
      database.transaction(() -> database.command("opencypher", "MATCH (x:T {k: 1}), (y:T {k: 2}) CREATE (x)-[:E]->(y)").close());

      // startNode(r) loads its own instance of n: the write lands on the copy n.a = 1 left unsaved, so neither item is lost
      database.command("opencypher", "MATCH (n:T {k: 1})-[r:E]->() SET n.a = 1, (CASE WHEN true THEN startNode(r) END).b = 2").close();

      assertThat(audit()).containsExactly("before k=1 a=1 b=2 c=0", "after k=1 a=1 b=2 c=0");
      try (final ResultSet rs = database.query("sql", "SELECT a, b FROM T WHERE k = 1")) {
        final Result row = rs.next();
        assertThat(intOf(row, "a")).isEqualTo(1);
        assertThat(intOf(row, "b")).isEqualTo(2);
      }
    }

    // Regression: #12824
    /**
     * Issue #13722: a map item starts a new group of the clause (#12832) that reads what the earlier group wrote, and the record
     * is still saved once, after the last group.
     */
    @Test
    void laterGroupReadsTheUnsavedWriteOfAnEarlierGroupAndSavesOnce() {
      database.command("opencypher", "MATCH (n:T) SET n.a = 5, n += {b: n.a}, n.c = n.b").close();

      assertThat(audit()).containsExactly("before k=1 a=5 b=5 c=5", "after k=1 a=5 b=5 c=5");
    }

    // Regression: #12824
    /** Issue #13722: items on two variables interleave into four groups, each record is saved once with its final state. */
    @Test
    void interleavedVariablesReadEachOtherAndSaveEachOnce() {
      insert("INSERT INTO T SET k = 2, a = 0, b = 0, c = 0");

      database.command("opencypher", "MATCH (x:T {k: 1}), (y:T {k: 2}) SET x.a = 4, y.a = x.a, x.b = y.a + 1, y.c = x.b").close();

      assertThat(audit()).containsExactlyInAnyOrder("before k=1 a=4 b=5 c=0", "after k=1 a=4 b=5 c=0", "before k=2 a=4 b=0 c=5",
          "after k=2 a=4 b=0 c=5");
    }

    // Regression: #12824
    /** Issue #13722: a property item after a label item lands on the moved vertex and reads the write before the move. */
    @Test
    void propertyAfterLabelMoveReadsTheEarlierWrite() {
      database.command("opencypher", "MATCH (n:T) SET n.b = 7, n:Extra, n.c = n.b").close();

      // The moved vertex is a T too: its one UPDATE is the final state, never the half-applied b=7 c=0
      assertThat(audit()).containsExactly("before k=1 a=0 b=7 c=7", "after k=1 a=0 b=7 c=7");
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:Extra) RETURN n.a AS a, n.b AS b, n.c AS c")) {
        final Result row = rs.next();
        assertThat(intOf(row, "a")).isEqualTo(0);
        assertThat(intOf(row, "b")).isEqualTo(7);
        assertThat(intOf(row, "c")).isEqualTo(7);
        assertThat(rs.hasNext()).isFalse();
      }
    }

    // Regression: #12824
    /**
     * Issue #13722: a later group refused after an earlier group wrote leaves nothing saved and nothing queued: the statement
     * fails, and the next statement saves only its own write.
     */
    @Test
    void refusedLaterGroupSavesNothing() {
      assertThatThrownBy(() -> database.command("opencypher", "MATCH (n:T) SET n.a = 1, n += {b: {nested: 1}}").close())
          .isInstanceOf(RuntimeException.class);

      assertThat(audit()).isEmpty();
      database.command("opencypher", "MATCH (n:T) SET n.c = 2").close();
      assertThat(audit()).containsExactly("before k=1 a=0 b=0 c=2", "after k=1 a=0 b=0 c=2");
    }

    // Regression: #12824
    @Test
    void maxConstraintStillRefusesTheClause() {
      database.command("sql", "CREATE VERTEX TYPE M");
      database.command("sql", "CREATE PROPERTY M.a INTEGER (max 100)");
      insert("INSERT INTO M SET a = 1, b = 1");

      assertThatThrownBy(() -> database.command("opencypher", "MATCH (n:M) SET n.b = 2, n.a = 1000").close())
          .hasRootCauseInstanceOf(ValidationException.class);

      try (final ResultSet rs = database.query("sql", "SELECT a, b FROM M")) {
        final Result row = rs.next();
        assertThat(intOf(row, "a")).isEqualTo(1);
        assertThat(intOf(row, "b")).isEqualTo(1);
      }
    }

    // Regression: #12824
    @Test
    void readonlyPropertyStillRefusesTheClause() {
      database.command("sql", "CREATE VERTEX TYPE R");
      database.command("sql", "CREATE PROPERTY R.code STRING (readonly true)");
      insert("INSERT INTO R SET code = 'A', x = 0");

      assertThatThrownBy(() -> database.command("opencypher", "MATCH (n:R) SET n.x = 1, n.code = 'B'").close())
          .hasRootCauseInstanceOf(ValidationException.class);

      try (final ResultSet rs = database.query("sql", "SELECT code, x FROM R")) {
        final Result row = rs.next();
        assertThat(row.<String>getProperty("code")).isEqualTo("A");
        assertThat(intOf(row, "x")).isEqualTo(0);
      }
    }

    private static int intOf(final Result row, final String property) {
      return ((Number) row.getProperty(property)).intValue();
    }

    private void insert(final String sql) {
      database.transaction(() -> database.command("sql", sql).close());
    }

    private List<String> audit() {
      final List<String> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", "SELECT FROM Audit ORDER BY @rid")) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          rows.add(r.getProperty("phase") + " k=" + r.getProperty("k") + " a=" + r.getProperty("a") + " b=" + r.getProperty("b")
              + " c=" + r.getProperty("c"));
        }
      }
      return rows;
    }
  }

  /**
   * Regression test for issue #5190: multiple property assignments in a single SET clause must be
   * evaluated against the graph state before the SET clause runs (snapshot / simultaneous
   * assignment), matching openCypher / Neo4j semantics, rather than sequentially reading earlier
   * updates.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class SetSnapshot {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/testopencypher-set5190").create();
      database.getSchema().createVertexType("N");
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    private int prop(final String name) {
      final ResultSet rs = database.query("opencypher", "MATCH (a:N) RETURN a." + name + " AS v");
      return ((Number) rs.next().getProperty("v")).intValue();
    }

    // Regression: #5190
    @Test
    void swapValues() {
      database.transaction(() -> database.command("opencypher", "CREATE (a:N {x: 1, y: 2})"));
      database.transaction(() -> database.command("opencypher", "MATCH (a:N) SET a.x = a.y, a.y = a.x"));
      // Expected: swap -> x=2, y=1
      assertThat(prop("x")).isEqualTo(2);
      assertThat(prop("y")).isEqualTo(1);
    }

    // Regression: #5190
    @Test
    void crossReference() {
      database.transaction(() -> database.command("opencypher", "CREATE (a:N {x: 5, y: 0})"));
      database.transaction(() -> database.command("opencypher", "MATCH (a:N) SET a.x = a.x + 1, a.y = a.x"));
      // a.y must read the pre-SET x (5), not the just-updated 6
      assertThat(prop("x")).isEqualTo(6);
      assertThat(prop("y")).isEqualTo(5);
    }

    // Regression: #5190
    @Test
    void orderIndependence() {
      // Same two assignments in both orders must give the same result.
      database.transaction(() -> database.command("opencypher", "CREATE (a:N {x: 100, y: 0})"));
      database.transaction(() -> database.command("opencypher", "MATCH (a:N) SET a.x = a.x + 5, a.y = a.x + 6"));
      final int x1 = prop("x"), y1 = prop("y");

      database.transaction(() -> database.command("opencypher", "MATCH (a:N) SET a.x = 100, a.y = 0"));
      database.transaction(() -> database.command("opencypher", "MATCH (a:N) SET a.y = a.x + 6, a.x = a.x + 5"));
      final int x2 = prop("x"), y2 = prop("y");

      assertThat(x1).isEqualTo(105);
      assertThat(y1).isEqualTo(106);
      assertThat(x2).isEqualTo(x1);
      assertThat(y2).isEqualTo(y1);
    }
  }

  /**
   * Regression test for GitHub issue #11925: {@code CREATE (n:N) SET n = r}, {@code SET n += r} and
   * {@code MERGE (n:N {k: r.k}) ON CREATE SET n += r} saved every new node empty and gave it its properties in a second
   * write at commit. By then each page held hundreds of empty records, so nearly every growth spilled the record into a
   * chunk chain after walking the page's slot table: 3-4x the time of the inline form. A map SET on a node the clause
   * creates is now written with the node, as {@code SET n.prop = value} already was (issue #8735).
   *
   * @author Shaun Patterson (shaunpatterson@gmail.com)
   */
  @Nested
  class MapSetOnNewNode extends TestHelper {
    private static long updates(final Database db) {
      return ((Number) db.getStats().get("updateRecord")).longValue();
    }

    private static List<Map<String, Object>> rows(final int count) {
      final List<Map<String, Object>> rows = new ArrayList<>();
      for (int i = 0; i < count; i++)
        rows.add(Map.of("k", (long) i, "name", "n" + i, "score", i * 0.5, "tags", List.of("a", "b")));
      return rows;
    }

    private void assertWrittenOnce(final String type, final String cypher) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".k LONG");
      database.command("sql", "CREATE INDEX ON " + type + " (k) UNIQUE");
      database.transaction(() -> {
        final long before = updates(database);
        database.command("opencypher", cypher.replace("$type", type), Map.of("rows", rows(2_000))).close();
        assertThat(updates(database) - before).isZero();
      });

      try (final ResultSet rs = database.query("opencypher", "MATCH (n:" + type
          + ") WHERE n.name = 'n' + toString(n.k) AND n.score = n.k * 0.5 AND n.tags = ['a', 'b'] RETURN count(n) AS c")) {
        assertThat(rs.next().<Long>getProperty("c")).isEqualTo(2_000L);
      }
    }

    // Regression: #11925
    @Test
    void replaceMapAfterCreateWritesEachNewNodeOnce() {
      assertWrittenOnce("V11925a", "UNWIND $rows AS r CREATE (n:$type) SET n = r");
    }

    // Regression: #11925
    @Test
    void mergeMapAfterCreateWritesEachNewNodeOnce() {
      assertWrittenOnce("V11925b", "UNWIND $rows AS r CREATE (n:$type) SET n += r");
    }

    // Regression: #11925
    @Test
    void mergeMapOnCreateWritesEachNewNodeOnce() {
      assertWrittenOnce("V11925c", "UNWIND $rows AS r MERGE (n:$type {k: r.k}) ON CREATE SET n += r");
    }

    // Regression: #11925
    @Test
    void foldedAndUnfoldedMapSetsStoreTheSameValuesAndCountTheSame() {
      // "+ 0 * size(keys(n))" reads the new node, so the second statement of each pair takes the SetClauseApplier path
      final String[][] pairs = {
          { "CREATE (n:$type {a: 1, b: 2}) SET n = {b: 3, c: null, d: 4}",
              "CREATE (n:$type {a: 1, b: 2}) SET n = {b: 3, c: null, d: 4 + 0 * size(keys(n))}" },
          { "CREATE (n:$type {a: 1, b: 2}) SET n += {b: 3, a: null, c: null, d: 4}",
              "CREATE (n:$type {a: 1, b: 2}) SET n += {b: 3, a: null, c: null, d: 4 + 0 * size(keys(n))}" },
          { "CREATE (n:$type {a: 1}) SET n.x = 5, n = {b: 2}, n += {c: 3}",
              "CREATE (n:$type {a: 1}) SET n.x = 5, n = {b: 2}, n += {c: 3 + 0 * size(keys(n))}" },
          { "MERGE (n:$type {a: 1}) ON CREATE SET n = {b: 2}",
              "MERGE (n:$type {a: 1}) ON CREATE SET n = {b: 2 + 0 * size(keys(n))}" } };

      int seq = 0;
      for (final String[] pair : pairs) {
        final String foldedType = "V11925f" + seq;
        final String unfoldedType = "V11925u" + seq++;
        final int folded = propertiesSet(pair[0].replace("$type", foldedType));
        final int unfolded = propertiesSet(pair[1].replace("$type", unfoldedType));
        assertThat(folded).as(pair[0]).isEqualTo(unfolded);
        assertThat(properties(foldedType)).as(pair[0]).isEqualTo(properties(unfoldedType));
      }
      assertThat(properties("V11925f0")).isEqualTo(Map.of("b", 3L, "d", 4L));
      assertThat(properties("V11925f1")).isEqualTo(Map.of("b", 3L, "d", 4L));
      assertThat(properties("V11925f2")).isEqualTo(Map.of("b", 2L, "c", 3L));
      assertThat(properties("V11925f3")).isEqualTo(Map.of("b", 2L));
    }

    // Regression: #11925, #13595
    @Test
    void aNullMapIsRefusedAsTheAppliedSetRefusesIt() {
      final Map<String, Object> params = new HashMap<>();
      params.put("p", null);
      database.getSchema().getOrCreateVertexType("V11925n");
      // a folded SET reads its map through the same resolution as an applied one: a null map is refused by both, as Neo4j
      // refuses it, and the statement creates nothing (#13595, it used to be a no-op)
      for (final String statement : new String[] { "CREATE (n:V11925n {a: 1}) SET n = $p", "CREATE (n:V11925n {a: 1}) SET n += $p",
          "CREATE (n:V11925n {a: 1}) SET n += $p, n.b = n.a" })
        assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", statement, params).close()))
            .as(statement).hasStackTraceContaining("must be a map");
      assertThat(database.countType("V11925n", true)).isZero();
    }

    // Regression: #11925
    @Test
    void anEntityRightHandSideCopiesItsProperties() {
      database.command("opencypher", "CREATE (:V11925src {a: 1, b: 'x'})").close();
      database.command("opencypher", "MATCH (m:V11925src) CREATE (n:V11925dst {c: 2}) SET n = m").close();
      assertThat(properties("V11925dst")).isEqualTo(Map.of("a", 1, "b", "x"));
    }

    // Regression: #11925
    @Test
    void aMapReadingTheNewNodeIsNotFolded() {
      database.command("opencypher", "CREATE (n:V11925r {a: 1}) SET n += {b: n.a + 1}").close();
      assertThat(properties("V11925r")).isEqualTo(Map.of("a", 1, "b", 2L));
    }

    // Regression: #11925
    @Test
    void aRightHandSideThatIsNotAMapStillFailsAndCreatesNothing() {
      assertThatThrownBy(() -> database.command("opencypher", "CREATE (n:V11925t) SET n = 5").close())
          .hasStackTraceContaining("must be a map, a node or a relationship");
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:V11925t) RETURN count(n) AS c")) {
        assertThat(rs.next().<Long>getProperty("c")).isZero();
      }
    }

    // Regression: #11925
    @Test
    void aFoldedMapHoldingAnInvalidEntryValueFailsAndCreatesNothing() {
      // a map nested in a property value is not a valid property value; the folded path must refuse it like the applier
      for (final String clause : new String[] { "SET n = {a: 1, b: {c: 2}}", "SET n += {a: 1, b: {c: 2}}" }) {
        assertThatThrownBy(() -> database.command("opencypher", "CREATE (n:V11925i) " + clause).close())
            .as(clause).isInstanceOf(RuntimeException.class);
        try (final ResultSet rs = database.query("opencypher", "MATCH (n:V11925i) RETURN count(n) AS c")) {
          assertThat(rs.next().<Long>getProperty("c")).as(clause).isZero();
        }
      }
    }

    // Regression: #11925
    @Test
    void onCreateMapSetStillMatchesADuplicateKeyInsideOneBatch() {
      final List<Map<String, Object>> rows = new ArrayList<>(rows(5));
      rows.addAll(rows(5));
      database.command("opencypher", "UNWIND $rows AS r MERGE (n:V11925d {k: r.k}) ON CREATE SET n += r", Map.of("rows", rows))
          .close();
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:V11925d) RETURN count(n) AS c, count(n.name) AS named")) {
        final Result r = rs.next();
        assertThat(r.<Long>getProperty("c")).isEqualTo(5L);
        assertThat(r.<Long>getProperty("named")).isEqualTo(5L);
      }
    }

    private Map<String, Object> properties(final String type) {
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:" + type + ") RETURN n")) {
        final Vertex v = rs.next().getVertex().orElseThrow();
        assertThat(rs.hasNext()).isFalse();
        return v.toMap(false);
      }
    }

    private int propertiesSet(final String cypher) {
      try (final ResultSet rs = database.command("opencypher", cypher)) {
        while (rs.hasNext())
          rs.next();
        return rs.getStatistics().orElseThrow().getPropertiesSet();
      }
    }
  }

  /**
   * Regression tests for issue #5141: dynamic bracket property mutations
   * ({@code SET n[key] = value} and {@code REMOVE n[key]}) were silently ignored.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class DynamicPropertyMutation {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/testopencypher-5141").create();
      database.getSchema().createVertexType("DS");
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #5141
    @Test
    void setBracketLiteralKey() {
      database.transaction(() -> database.command("opencypher", "CREATE (d:DS {name: 'dyn'})"));

      database.transaction(() -> {
        final ResultSet rs = database.command("opencypher",
            "MATCH (d:DS {name: 'dyn'}) SET d['propA'] = 'hello' RETURN d.propA AS propA");
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<String>getProperty("propA")).isEqualTo("hello");
      });

      final ResultSet verify = database.query("opencypher", "MATCH (d:DS {name: 'dyn'}) RETURN d.propA AS propA");
      assertThat(verify.next().<String>getProperty("propA")).isEqualTo("hello");
    }

    // Regression: #5141
    @Test
    void setBracketComputedKey() {
      database.transaction(() -> database.command("opencypher", "CREATE (d:DS {name: 'dyn'})"));

      database.transaction(() -> {
        final ResultSet rs = database.command("opencypher",
            "MATCH (d:DS {name: 'dyn'}) WITH d, 'key_' + toString(1) AS k SET d[k] = 'world' RETURN d[k] AS value");
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<String>getProperty("value")).isEqualTo("world");
      });

      final ResultSet verify = database.query("opencypher", "MATCH (d:DS {name: 'dyn'}) RETURN d.key_1 AS value");
      assertThat(verify.next().<String>getProperty("value")).isEqualTo("world");
    }

    // Regression: #5141
    @Test
    void removeBracketLiteralKey() {
      database.transaction(() -> database.command("opencypher", "CREATE (d:DS {name: 'dyn', toRemove: 42})"));

      database.transaction(() -> {
        final ResultSet rs = database.command("opencypher",
            "MATCH (d:DS {name: 'dyn'}) REMOVE d['toRemove'] RETURN d.toRemove AS toRemove");
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<Object>getProperty("toRemove")).isNull();
      });

      final ResultSet verify = database.query("opencypher", "MATCH (d:DS {name: 'dyn'}) RETURN d.toRemove AS toRemove");
      assertThat(verify.next().<Object>getProperty("toRemove")).isNull();
    }

    // Regression: #5141
    @Test
    void removeBracketComputedKey() {
      database.transaction(() -> database.command("opencypher", "CREATE (d:DS {name: 'dyn', toRemove: 42})"));

      database.transaction(() -> {
        final ResultSet rs = database.command("opencypher",
            "MATCH (d:DS {name: 'dyn'}) WITH d, 'to' + 'Remove' AS k REMOVE d[k] RETURN d.toRemove AS toRemove");
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<Object>getProperty("toRemove")).isNull();
      });

      final ResultSet verify = database.query("opencypher", "MATCH (d:DS {name: 'dyn'}) RETURN d.toRemove AS toRemove");
      assertThat(verify.next().<Object>getProperty("toRemove")).isNull();
    }

    // Regression: #5141
    @Test
    void setBracketNullKeyRemovesProperty() {
      database.transaction(() -> database.command("opencypher", "CREATE (d:DS {name: 'dyn', toRemove: 42})"));

      database.transaction(() -> database.command("opencypher",
          "MATCH (d:DS {name: 'dyn'}) SET d['toRemove'] = null"));

      final ResultSet verify = database.query("opencypher", "MATCH (d:DS {name: 'dyn'}) RETURN d.toRemove AS toRemove");
      assertThat(verify.next().<Object>getProperty("toRemove")).isNull();
    }
  }

  /**
   * Regression tests for issue #6832: {@code SET a = b} and {@code SET a += b}, where the right-hand side is a node or
   * a relationship rather than a literal map, were silent no-ops. Neo4j copies the source entity's properties onto the
   * target, and a right-hand side that is neither an entity nor a map is a type error rather than a discarded write.
   * <p>
   * Every refusal below is asserted on the thrown exception itself rather than on its {@code .rootCause()}: since
   * #7729 it is an {@link InvalidPropertyTypeException}, a {@code CommandExecutionException} the openCypher engine
   * rethrows unchanged instead of wrapping, so the diagnosis IS the outermost throwable - which is exactly what makes
   * it reach a Bolt or HTTP client rather than only the server log.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class SetFromEntity {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/testcypher-6832").create();
      database.getSchema().createVertexType("A");
      database.getSchema().createVertexType("B");
      database.getSchema().createEdgeType("REL");
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        // A test that fails inside a caller-managed transaction leaves it open, and drop() refuses a database still in
        // use: without this the failure would be reported as the next test's setUp() error instead of its own.
        if (database.isTransactionActive())
          database.rollback();
        database.drop();
        database = null;
      }
    }

    // Regression: #6832
    @Test
    void replaceFromNodeCopiesEveryProperty() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1, own: 'gone'}), (:B {id: 2, name: 'x', age: 7})"));

      database.transaction(() -> database.command("opencypher", "MATCH (a:A {id: 1}), (b:B {id: 2}) SET a = b"));

      final ResultSet rs = database.query("opencypher", "MATCH (a:A) RETURN a.name AS name, a.age AS age, a.id AS id, a.own AS own");
      final var row = rs.next();
      assertThat(row.<String>getProperty("name")).isEqualTo("x");
      assertThat(row.<Number>getProperty("age").intValue()).isEqualTo(7);
      // "=" replaces: the source's id wins and the target's own properties are dropped.
      assertThat(row.<Number>getProperty("id").intValue()).isEqualTo(2);
      assertThat(row.<Object>getProperty("own")).isNull();
    }

    // Regression: #6832
    @Test
    void replaceFromNodeCountsPropertiesSet() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1, own: 'gone'}), (:B {id: 2, name: 'x', age: 7})"));

      database.transaction(() -> {
        final ResultSet rs = database.command("opencypher", "MATCH (a:A {id: 1}), (b:B {id: 2}) SET a = b");
        while (rs.hasNext())
          rs.next();
        final QueryStatistics stats = rs.getStatistics().orElseThrow();
        // 3 written (id, name, age) + 1 removed (own)
        assertThat(stats.getPropertiesSet()).isEqualTo(4);
      });
    }

    // Regression: #6832
    @Test
    void mergeFromNodeKeepsTargetOwnProperties() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1, own: 'kept'}), (:B {id: 2, name: 'x'})"));

      database.transaction(() -> database.command("opencypher", "MATCH (a:A {id: 1}), (b:B {id: 2}) SET a += b"));

      final ResultSet rs = database.query("opencypher", "MATCH (a:A) RETURN a.name AS name, a.id AS id, a.own AS own");
      final var row = rs.next();
      assertThat(row.<String>getProperty("name")).isEqualTo("x");
      assertThat(row.<Number>getProperty("id").intValue()).isEqualTo(2);
      assertThat(row.<String>getProperty("own")).isEqualTo("kept");
    }

    // Regression: #6832
    @Test
    void mergeFromRelationshipCopiesRelationshipProperties() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (a:A {id: 1})-[:REL {since: 1999, kind: 'friend'}]->(b:B {id: 2})"));

      database.transaction(() -> database.command("opencypher", "MATCH (a:A)-[r:REL]->(b:B) SET a += r"));

      final ResultSet rs = database.query("opencypher", "MATCH (a:A) RETURN a.since AS since, a.kind AS kind");
      final var row = rs.next();
      assertThat(row.<Number>getProperty("since").intValue()).isEqualTo(1999);
      assertThat(row.<String>getProperty("kind")).isEqualTo("friend");
    }

    // Regression: #6832
    @Test
    void replaceFromScalarIsATypeError() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1})"));

      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "MATCH (a:A) SET a = 5")))
          .rootCause()
          .hasMessageContaining("TypeError");
    }

    // Regression: #6832
    @Test
    void mergeFromScalarIsATypeError() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1})"));

      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "MATCH (a:A) SET a += 'nope'")))
          .rootCause()
          .hasMessageContaining("TypeError");
    }

    // Regression: #6832
    /**
     * The map forms used to be the way around the property-value type check that the dot form applies: only
     * applyPropertySet validated, so SET n = {x: {y: 1}} stored a map where SET n.x = {y: 1} raised. Neo4j refuses both
     * with "Property values can only be of primitive types or arrays thereof".
     */
    @Test
    void replaceMapRejectsANestedMapValue() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1})"));

      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "MATCH (a:A) SET a = {x: {y: 1}}")))
          .isInstanceOf(InvalidPropertyTypeException.class) // outermost, not a cause: see the class javadoc
          .hasMessageContaining("TypeError: InvalidPropertyType");
    }

    // Regression: #6832
    @Test
    void mergeMapRejectsANestedMapValue() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1})"));

      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "MATCH (a:A) SET a += {x: {y: 1}}")))
          .isInstanceOf(InvalidPropertyTypeException.class) // outermost, not a cause: see the class javadoc
          .hasMessageContaining("TypeError: InvalidPropertyType");
    }

    // Regression: #6832
    @Test
    void mergeMapRejectsAListOfMapsValue() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1})"));

      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "MATCH (a:A) SET a += {x: [{y: 1}]}")))
          .isInstanceOf(InvalidPropertyTypeException.class) // outermost, not a cause: see the class javadoc
          .hasMessageContaining("TypeError: InvalidPropertyType");
    }

    // Regression: #6832
    @Test
    void mergeMapStillAcceptsAListOfScalars() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1})"));

      database.transaction(() -> database.command("opencypher", "MATCH (a:A) SET a += {tags: ['x', 'y']}"));

      final ResultSet rs = database.query("opencypher", "MATCH (a:A) RETURN a.tags AS tags");
      assertThat(rs.next().<List<Object>>getProperty("tags")).containsExactly("x", "y");
    }

    // Regression: #6832
    /** Copying from an entity onto itself must be a no-op, not a self-inflicted wipe: the replace form clears the
     *  target before reading the source, and a MutableDocument hands out a live view of its own property map. */
    @Test
    void replaceFromItselfKeepsEveryProperty() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1, name: 'keep'})"));

      database.transaction(() -> database.command("opencypher", "MATCH (a:A) SET a = a"));

      final ResultSet rs = database.query("opencypher", "MATCH (a:A) RETURN a.id AS id, a.name AS name");
      final var row = rs.next();
      assertThat(row.<Number>getProperty("id").intValue()).isEqualTo(1);
      assertThat(row.<String>getProperty("name")).isEqualTo("keep");
    }

    // Regression: #6832
    /**
     * An entity right-hand side is a read like any other: it sees what the earlier items of the clause wrote (issue #12832),
     * and the properties are copied when the item is evaluated, so a later item of the clause does not reach the copy.
     */
    @Test
    void replaceFromNodeReadsTheSourceAsTheEarlierItemsLeftIt() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1}), (:B {id: 2, name: 'old'})"));

      database.transaction(() -> database.command("opencypher",
          "MATCH (a:A), (b:B) SET b.name = 'new', a = b"));

      final ResultSet rs = database.query("opencypher", "MATCH (a:A) RETURN a.name AS name");
      assertThat(rs.next().<String>getProperty("name")).isEqualTo("new");

      final ResultSet source = database.query("opencypher", "MATCH (b:B) RETURN b.name AS name");
      assertThat(source.next().<String>getProperty("name")).isEqualTo("new");
    }

    // Regression: #6832
    @Test
    void mergeFromNodeIsNotReachedByALaterItem() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1}), (:B {id: 2, name: 'old'})"));

      database.transaction(() -> database.command("opencypher",
          "MATCH (a:A), (b:B) SET a += b, b.name = 'new'"));

      final ResultSet rs = database.query("opencypher", "MATCH (a:A) RETURN a.name AS name");
      assertThat(rs.next().<String>getProperty("name")).isEqualTo("old");

      final ResultSet source = database.query("opencypher", "MATCH (b:B) RETURN b.name AS name");
      assertThat(source.next().<String>getProperty("name")).isEqualTo("new");
    }

    // Regression: #6832
    /** The same protection on the merge form: "+=" reads a copy of the source, so self-merge cannot lose anything. */
    @Test
    void mergeFromItselfKeepsEveryProperty() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1, name: 'keep'})"));

      database.transaction(() -> database.command("opencypher", "MATCH (a:A) SET a += a"));

      final ResultSet rs = database.query("opencypher", "MATCH (a:A) RETURN a.id AS id, a.name AS name");
      final var row = rs.next();
      assertThat(row.<Number>getProperty("id").intValue()).isEqualTo(1);
      assertThat(row.<String>getProperty("name")).isEqualTo("keep");
    }

    // Regression: #6832
    /** And on the MERGE side, which reaches the same copy through the shared applier. */
    @Test
    void mergeActionFromItselfKeepsEveryProperty() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1, name: 'keep'})"));

      database.transaction(() -> database.command("opencypher", "MERGE (a:A {id: 1}) ON MATCH SET a += a"));

      final ResultSet rs = database.query("opencypher", "MATCH (a:A) RETURN a.id AS id, a.name AS name");
      final var row = rs.next();
      assertThat(row.<Number>getProperty("id").intValue()).isEqualTo(1);
      assertThat(row.<String>getProperty("name")).isEqualTo("keep");
    }

    // Regression: #6832
    /**
     * A SET clause is rejected as a whole or not at all: an invalid value in a later item must not leave an earlier
     * item's write behind. The caller's transaction is the one that makes this observable, since the step rolls back
     * only a transaction it opened itself.
     */
    @Test
    void anInvalidMapEntryRejectsTheClauseBeforeAnyOfItIsWritten() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1})"));

      database.begin();
      assertThatThrownBy(() -> database.command("opencypher", "MATCH (a:A) SET a.ok = 1, a += {bad: {nested: 1}}"))
          .isInstanceOf(InvalidPropertyTypeException.class) // outermost, not a cause: see the class javadoc
          .hasMessageContaining("TypeError: InvalidPropertyType");

      final ResultSet inTx = database.query("opencypher", "MATCH (a:A) RETURN a.ok AS ok");
      assertThat(inTx.next().<Object>getProperty("ok")).isNull();
      database.commit();

      final ResultSet afterCommit = database.query("opencypher", "MATCH (a:A) RETURN a.ok AS ok");
      assertThat(afterCommit.next().<Object>getProperty("ok")).isNull();
    }

    // Regression: #6832
    /** The same guarantee when the invalid value is on a plain property item rather than inside a map. */
    @Test
    void anInvalidPropertyValueRejectsTheClauseBeforeAnyOfItIsWritten() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1})"));

      database.begin();
      assertThatThrownBy(() -> database.command("opencypher", "MATCH (a:A) SET a.ok = 1, a.bad = {nested: 1}"))
          .isInstanceOf(InvalidPropertyTypeException.class) // outermost, not a cause: see the class javadoc
          .hasMessageContaining("TypeError: InvalidPropertyType");

      final ResultSet inTx = database.query("opencypher", "MATCH (a:A) RETURN a.ok AS ok");
      assertThat(inTx.next().<Object>getProperty("ok")).isNull();
      database.commit();

      final ResultSet afterCommit = database.query("opencypher", "MATCH (a:A) RETURN a.ok AS ok");
      assertThat(afterCommit.next().<Object>getProperty("ok")).isNull();
    }
  }

  /**
   * Issue #14551: a {@code SET} of a {@code READONLY} property on the node or relationship that the same statement creates was accepted
   * or refused depending on how the clause was executed: a SET whose value reads nothing the clause creates is written with the
   * creation and accepted, any other (the value reads the new node, a second SET clause, a relationship, a type that fills defaults)
   * updates a record the statement has already saved and was refused as an alteration. SQL {@code INSERT ... SET} and the map form
   * of the pattern accept the same write. The record the statement created is still being created by it, whatever the clause is
   * made of; the same write from another statement is an alteration and stays refused.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class ReadonlyPropertyOfACreatedRecord extends TestHelper {
    @Override
    protected void beginTest() {
      database.command("sql", "CREATE VERTEX TYPE V");
      database.command("sql", "CREATE PROPERTY V.r STRING (READONLY)");
      database.command("sql", "CREATE EDGE TYPE E");
      database.command("sql", "CREATE PROPERTY E.r STRING (READONLY)");
      database.command("sql", "CREATE VERTEX TYPE P");
    }

    // Regression: #14551
    @Test
    void theResultDoesNotDependOnHowTheSetIsExecuted() {
      assertThat(readonlyOf("CREATE (v:V {k:'a'}) SET v.r = 'x' RETURN v.r AS r")).isEqualTo("x");
      assertThat(readonlyOf("CREATE (v:V {k:'b'}) SET v.r = v.k RETURN v.r AS r")).isEqualTo("b");
      assertThat(readonlyOf("MERGE (v:V {k:'c'}) ON CREATE SET v.r = 'x' RETURN v.r AS r")).isEqualTo("x");
      assertThat(readonlyOf("MERGE (v:V {k:'d'}) ON CREATE SET v.r = v.k RETURN v.r AS r")).isEqualTo("d");
      assertThat(readonlyOf("CREATE (v:V {k:'e'}) SET v.k = 'e2' SET v.r = 'x' RETURN v.r AS r")).isEqualTo("x");
      assertThat(readonlyOf("CREATE (v:V {k:'f'}) SET v += {r: v.k} RETURN v.r AS r")).isEqualTo("f");
      assertThat(readonlyOf("CREATE (v:V {k:'g'}) WITH v SET v.r = 'x' RETURN v.r AS r")).isEqualTo("x");
      assertThat(readonlyOf("UNWIND [1, 2] AS i CREATE (v:V {k:'h' + i}) SET v.r = v.k + '!' RETURN v.r AS r ORDER BY r")).isEqualTo("h1!");
      assertThat(stored("h2")).isEqualTo("h2!");
      assertThat(stored("e2")).isEqualTo("x");
      assertThat(stored("b")).isEqualTo("b");
    }

    // Regression: #14551
    @Test
    void aTypeThatFillsDefaultsAcceptsTheSameWrites() {
      database.command("sql", "CREATE PROPERTY V.d STRING (DEFAULT 'dflt')");

      assertThat(readonlyOf("CREATE (v:V {k:'a'}) SET v.r = 'x' RETURN v.r AS r")).isEqualTo("x");
      assertThat(readonlyOf("CREATE (v:V {k:'b'}) SET v.r = v.k RETURN v.r AS r")).isEqualTo("b");
      assertThat(readonlyOf("MERGE (v:V {k:'c'}) ON CREATE SET v.r = 'x' RETURN v.r AS r")).isEqualTo("x");
      assertThat(readonlyOf("MERGE (v:V {k:'d'}) ON CREATE SET v.r = v.k RETURN v.r AS r")).isEqualTo("d");
      assertThat(stored("a")).isEqualTo("x");
      try (final ResultSet rs = database.query("opencypher", "MATCH (v:V {k:'a'}) RETURN v.d AS d")) {
        assertThat(rs.next().<String>getProperty("d")).isEqualTo("dflt");
      }
    }

    // Regression: #14551
    @Test
    void aRelationshipCreatedByTheStatementAcceptsTheSet() {
      assertThat(readonlyOf("CREATE (a:P {k:1})-[e:E]->(b:P {k:2}) SET e.r = 'x' RETURN e.r AS r")).isEqualTo("x");
      assertThat(readonlyOf("CREATE (a:P {k:3})-[e:E]->(b:P {k:4}) SET e.r = a.k + '-' + b.k RETURN e.r AS r")).isEqualTo("3-4");
      assertThat(readonlyOf("CREATE (a:P {k:5})-[e:E {r:'y'}]->(b:P {k:6}) RETURN e.r AS r")).isEqualTo("y");
      assertThat(readonlyOf("MATCH (a:P {k:1}), (b:P {k:2}) MERGE (a)-[e:E {k:'m'}]->(b) ON CREATE SET e.r = e.k RETURN e.r AS r"))
          .isEqualTo("m");
    }

    // Regression: #14551
    @Test
    void sqlAndTheMapFormAcceptTheSameWrite() {
      database.transaction(() -> database.command("sql", "INSERT INTO V SET k = 'sql', r = 'x'"));
      assertThat(readonlyOf("CREATE (v:V {k:'map', r:'x'}) RETURN v.r AS r")).isEqualTo("x");
    }

    // Regression: #14551
    @Test
    void anotherStatementStillCannotAlterTheProperty() {
      readonlyOf("CREATE (v:V {k:'a'}) SET v.r = v.k RETURN v.r AS r");
      readonlyOf("CREATE (a:P {k:1})-[e:E]->(b:P {k:2}) SET e.r = a.k + '' RETURN e.r AS r");

      for (final String statement : List.of("MATCH (v:V {k:'a'}) SET v.r = 'y'", "MATCH (v:V {k:'a'}) SET v.r = v.k + 'y'",
          "MERGE (v:V {k:'a'}) ON MATCH SET v.r = 'y'", "MATCH (v:V {k:'a'}) SET v += {r: 'y'}", "MATCH ()-[e:E]->() SET e.r = 'y'",
          "MATCH ()-[e:E]->() SET e.r = e.r + 'y'")) {
        final Throwable thrown = catchThrowable(() -> database.transaction(() -> database.command("opencypher", statement).close()));

        assertThat(rootValidation(thrown)).as("%s: %s", statement, thrown).isNotNull();
        assertThat(rootValidation(thrown).getMessage()).as(statement).contains("immutable");
      }
      assertThat(stored("a")).isEqualTo("a");
      try (final ResultSet rs = database.query("opencypher", "MATCH ()-[e:E]->() RETURN e.r AS r")) {
        assertThat(rs.next().<String>getProperty("r")).isEqualTo("1");
      }
    }

    // Regression: #14551
    @Test
    void aNodeTheStatementMovesToAnotherLabelIsStillBeingCreated() {
      assertThat(readonlyOf("CREATE (v:V {k:'m'}) SET v:W, v.r = v.k RETURN v.r AS r")).isEqualTo("m");
      assertThat(stored("m")).isEqualTo("m");
    }

    // Regression: #14551
    @Test
    void aRelationshipTheLabelMoveCreatedAgainIsStillBeingCreated() {
      // The label write gives the node a new record and re-creates each of its relationships with a new RID: the relationship the
      // statement created is still the one it is creating, whichever end moves and whether or not the SET is folded into the CREATE
      assertThat(readonlyOf("CREATE (a:P {k:1})-[e:E]->(b:P {k:2}) WITH a, e SET a:Q, e.r = 'x' RETURN e.r AS r")).isEqualTo("x");
      assertThat(readonlyOf("CREATE (a:P {k:3})-[e:E]->(b:P {k:4}) SET a:Q, e.r = 'y' RETURN e.r AS r")).isEqualTo("y");
      assertThat(readonlyOf("CREATE (a:P {k:5})<-[e:E]-(b:P {k:6}) WITH b, e SET b:Q, e.r = b.k + '' RETURN e.r AS r")).isEqualTo("6");
      assertThat(readonlyOf("CREATE (a:P {k:7})-[e:E]->(a) WITH a, e SET a:Q, e.r = 'loop' RETURN e.r AS r")).isEqualTo("loop");
      final List<String> stored = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", "MATCH ()-[e:E]->() RETURN e.r AS r ORDER BY r")) {
        while (rs.hasNext())
          stored.add(rs.next().getProperty("r"));
      }
      assertThat(stored).containsExactly("6", "loop", "x", "y");
    }

    // Regression: #14551
    @Test
    void aNodeTheStatementMovesByRemovingALabelIsStillBeingCreated() {
      // REMOVE n:Label moves the node to a new record the same way SET n:Label does
      assertThat(readonlyOf("CREATE (v:V:W {k:'rm'}) REMOVE v:W WITH v SET v.r = v.k + '!' RETURN v.r AS r")).isEqualTo("rm!");
      assertThat(readonlyOf("CREATE (a:P {k:1})-[e:E]->(b:V:W {k:'end'}) REMOVE b:W WITH e SET e.r = 'z' RETURN e.r AS r")).isEqualTo("z");
      assertThat(stored("rm")).isEqualTo("rm!");
    }

    // Regression: #14551
    @Test
    void aRelationshipOfAnOldNodeTheLabelMoveCreatedAgainIsStillRefused() {
      database.transaction(() -> database.command("opencypher", "CREATE (a:P {k:'old'})-[e:E {r:'x'}]->(b:P {k:'other'})").close());

      final Throwable thrown = catchThrowable(() -> database.transaction(
          () -> database.command("opencypher", "MATCH (a:P {k:'old'})-[e:E]->() SET a:Q, e.r = 'y'").close()));

      assertThat(rootValidation(thrown)).as("%s", thrown).isNotNull();
      assertThat(rootValidation(thrown).getMessage()).contains("immutable");
      try (final ResultSet rs = database.query("opencypher", "MATCH (:P {k:'old'})-[e:E]->() RETURN e.r AS r")) {
        assertThat(rs.next().<String>getProperty("r")).isEqualTo("x");
      }
    }

    // Regression: #14551
    @Test
    void aNodeTheStatementCreatedIsCompletedByTheBodyOfACallToo() {
      assertThat(readonlyOf("CREATE (v:V {k:'c'}) WITH v CALL { WITH v SET v.r = v.k + '!' RETURN 1 AS done } RETURN v.r AS r"))
          .isEqualTo("c!");
      assertThat(readonlyOf("CALL { CREATE (v:V {k:'d'}) RETURN v } SET v.r = v.k + '?' RETURN v.r AS r")).isEqualTo("d?");
    }

    // Regression: #14551
    @Test
    void aLaterStatementOfTheSameTransactionStillCannotAlterTheProperty() {
      final Throwable thrown = catchThrowable(() -> database.transaction(() -> {
        database.command("opencypher", "CREATE (v:V {k:'t'}) SET v.r = v.k").close();
        database.command("opencypher", "MATCH (v:V {k:'t'}) SET v.r = 'y'").close();
      }));

      assertThat(rootValidation(thrown)).as("%s", thrown).isNotNull();
      assertThat(count("MATCH (v:V {k:'t'}) RETURN count(v) AS c")).isZero();
    }

    // Regression: #14551
    @Test
    void aReadonlyPropertyOfARecordTheStatementDidNotCreateIsStillRefusedInTheSameStatement() {
      database.transaction(() -> database.command("opencypher", "CREATE (v:V {k:'old', r:'x'})").close());

      final Throwable thrown = catchThrowable(() -> database.transaction(
          () -> database.command("opencypher", "MATCH (o:V {k:'old'}) CREATE (v:V {k:'new'}) SET v.r = 'y', o.r = v.k").close()));

      assertThat(rootValidation(thrown)).as("%s", thrown).isNotNull();
      assertThat(stored("old")).isEqualTo("x");
      assertThat(count("MATCH (v:V {k:'new'}) RETURN count(v) AS c")).isZero();
    }

    private String readonlyOf(final String statement) {
      final String[] value = new String[1];
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", statement)) {
          value[0] = rs.next().getProperty("r");
          while (rs.hasNext())
            rs.next();
        }
      });
      return value[0];
    }

    private String stored(final String key) {
      try (final ResultSet rs = database.query("opencypher", "MATCH (v:V {k:'" + key + "'}) RETURN v.r AS r")) {
        return rs.next().getProperty("r");
      }
    }

    private long count(final String statement) {
      try (final ResultSet rs = database.query("opencypher", statement)) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }

    private static ValidationException rootValidation(Throwable t) {
      while (t != null) {
        if (t instanceof ValidationException v)
          return v;
        t = t.getCause();
      }
      return null;
    }
  }
}
