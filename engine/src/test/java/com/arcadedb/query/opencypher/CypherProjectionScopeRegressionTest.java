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
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for the scope of projections: backticked names holding punctuation, a clause after RETURN, map projections
 * over unbound variables or as a SET receiver, WITH * as an identity projection, and the WHERE of a WITH that runs after its
 * LIMIT and reads the projected columns, a projection aliased to the backticked variable {@code `*`}, and a query that
 * concludes with a reading clause.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class CypherProjectionScopeRegressionTest {
  /**
   * Issue #13751: a backtick-quoted name is ONE identifier whatever it holds, as in Neo4j. The expression builder's text
   * fallback split it at a dot ({@code `a.b`.p} read as variable {@code `a} and property {@code b`.p}) and looked inside
   * it for comparison operators, a function-call shape and argument commas, so a bound variable whose quoted name holds
   * one of those characters could be written but not read.
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class BacktickedNameWithPunctuation extends TestHelper {

    @BeforeEach
    void create() {
      database.transaction(() -> database.command("opencypher", "CREATE (:BacktickPunct {id: 1, p: 10, `p.q`: 7, `r=s`: 8})").close());
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).as(query).isTrue();
        final Result row = rs.next();
        assertThat(rs.hasNext()).as(query).isFalse();
        final Object value = row.getProperty("v");
        return value instanceof Number number ? number.longValue() : value;
      }
    }

    // Regression: #13751
    @ParameterizedTest
    @ValueSource(strings = { "`a.b`", "`a.b.c`", "`a=b`", "`a<b`", "`a<>b`", "`a(b)`", "`f(x)`", "`a,b`", "`a``.b`", "`.a`", "`a.`" })
    void propertyOfTheVariableIsRead(final String variable) {
      assertThat(single("MATCH (" + variable + ":BacktickPunct) RETURN " + variable + ".p AS v")).isEqualTo(10L);
    }

    // Regression: #13751
    @ParameterizedTest
    @ValueSource(strings = { "`a.b`", "`a=b`", "`a(b)`", "`f(x)`", "`a,b`", "`a``.b`" })
    void theBareVariableIsRead(final String variable) {
      assertThat(single("MATCH (" + variable + ":BacktickPunct) WITH " + variable + " AS m RETURN m.id AS v")).isEqualTo(1L);
      assertThat(single("MATCH (" + variable + ":BacktickPunct) RETURN id(" + variable + ") IS NOT NULL AS v")).isEqualTo(true);
    }

    // Regression: #13751
    @ParameterizedTest
    @ValueSource(strings = { "`a.b`", "`a=b`", "`a<b`", "`a(b)`", "`a,b`" })
    void theVariableIsReadInAFilterAndAFunction(final String variable) {
      assertThat(single("MATCH (" + variable + ":BacktickPunct) WHERE " + variable + ".p = 10 RETURN " + variable + ".id AS v")).isEqualTo(1L);
      assertThat(single("MATCH (" + variable + ":BacktickPunct) RETURN coalesce(" + variable + ".p, 0) AS v")).isEqualTo(10L);
      assertThat(single("MATCH (" + variable + ":BacktickPunct) RETURN toString(" + variable + ".p) AS v")).isEqualTo("10");
    }

    // Regression: #13751
    @ParameterizedTest
    @ValueSource(strings = { "`a.b`", "`a=b`", "`a(b)`", "`a,b`" })
    void parenthesizedTargetIsSet(final String variable) {
      database.transaction(() -> database.command("opencypher", "MATCH (" + variable + ":BacktickPunct) SET (" + variable + ").p = 2").close());

      assertThat(single("MATCH (n:BacktickPunct) RETURN n.p AS v")).isEqualTo(2L);
    }

    // Regression: #13751
    @Test
    void aQuotedPropertyNameWithPunctuationIsRead() {
      assertThat(single("MATCH (n:BacktickPunct) RETURN n.`p.q` AS v")).isEqualTo(7L);
      assertThat(single("MATCH (n:BacktickPunct) RETURN n.`r=s` AS v")).isEqualTo(8L);
      assertThat(single("MATCH (`a.b`:BacktickPunct) RETURN `a.b`.`p.q` AS v")).isEqualTo(7L);
    }
  }

  /**
   * Issue #11687: a RETURN followed by another clause in the same query part was accepted, and the clauses before the last
   * RETURN were silently discarded ({@code RETURN 1 AS id RETURN 0 AS id} answered {@code id=0}). RETURN ends a query part,
   * so anything after it but its own ORDER BY / SKIP / LIMIT is a syntax error.
   */
  @Nested
  class ClauseAfterReturn extends TestHelper {

    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("Node");
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Node {id: 1}), (:Node {id: 2}), (:Node {id: 3})");
      });
    }

    // Regression: #11687
    @Test
    void twoConsecutiveReturnsAreRejected() {
      assertThatThrownBy(() -> query("RETURN 1 AS id RETURN 0 AS id"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("RETURN can only be used at the end of the query");
    }

    // Regression: #11687
    @Test
    void boundReturnFollowedByAnotherReturnIsRejected() {
      assertThatThrownBy(() -> query("MATCH (a:Node {id:1}) RETURN a.id AS id RETURN 0 AS id"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("RETURN can only be used at the end of the query");
    }

    // Regression: #11687
    @Test
    void readingClauseAfterReturnIsRejected() {
      assertThatThrownBy(() -> query("MATCH (a:Node) RETURN a.id AS id MATCH (b:Node) RETURN b.id AS id"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("RETURN can only be used at the end of the query");
      assertThatThrownBy(() -> query("RETURN 1 AS id WITH 2 AS x RETURN x"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("RETURN can only be used at the end of the query");
    }

    // Regression: #11687
    @Test
    void updatingClauseAfterReturnIsRejectedAndWritesNothing() {
      final String[] statements = {
          "RETURN 1 AS id CREATE (:Node {id: 99})",
          "MATCH (a:Node {id:1}) RETURN a.id AS id CREATE (:Node {id: 98})",
          "MATCH (a:Node {id:1}) RETURN a.id AS id SET a.id = 100",
          "MATCH (a:Node {id:1}) RETURN a.id AS id DELETE a"
      };
      for (final String statement : statements) {
        assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", statement).close()))
            .isInstanceOf(CommandParsingException.class)
            .hasMessageContaining("RETURN can only be used at the end of the query");
      }
      assertThat(ids("MATCH (a:Node) RETURN a.id AS id ORDER BY id")).containsExactly(1L, 2L, 3L);
    }

    // Regression: #11687
    @Test
    void singleReturnWithOrderBySkipLimitIsUnchanged() {
      assertThat(ids("MATCH (a:Node) RETURN a.id AS id ORDER BY id DESC SKIP 1 LIMIT 1")).containsExactly(2L);
      // A standalone OFFSET after RETURN is folded into the RETURN's paging (issue #9940), not a clause after it
      assertThat(ids("MATCH (a:Node) RETURN a.id AS id ORDER BY id LIMIT 2 OFFSET 1")).containsExactly(2L, 3L);
    }

    // Regression: #11687
    @Test
    void unionBranchesKeepTheirOwnReturn() {
      assertThat(ids("RETURN 1 AS id UNION ALL RETURN 0 AS id")).containsExactlyInAnyOrder(1L, 0L);
    }

    // Regression: #11687
    @Test
    void subqueriesKeepTheirOwnReturn() {
      assertThat(ids("CALL { RETURN 1 AS x } RETURN x AS id")).containsExactly(1L);
      assertThat(ids("MATCH (a:Node) WHERE EXISTS { MATCH (b:Node) WHERE b.id = a.id + 1 RETURN b } "
          + "RETURN a.id AS id ORDER BY id")).containsExactly(1L, 2L);
      assertThat(ids("RETURN COUNT { MATCH (b:Node) RETURN b } AS id")).containsExactly(3L);
    }

    private ResultSet query(final String cypher) {
      return database.query("opencypher", cypher);
    }

    private List<Long> ids(final String cypher) {
      final List<Long> ids = new ArrayList<>();
      try (final ResultSet rs = query(cypher)) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          ids.add(((Number) r.getProperty("id")).longValue());
        }
      }
      return ids;
    }
  }

  /**
   * Regression tests for issue #11693: a map projection over an unbound variable evaluated to null instead of being
   * refused, and a map projection was accepted as the receiver of a SET property assignment, which then did nothing.
   */
  @Nested
  class MapProjectionReceiver extends TestHelper {

    @BeforeEach
    void createGraph() {
      database.transaction(() -> database.command("opencypher", """
          CREATE (a:Node {id:1,v:1,s:'a',b:true,l:[1,2]})
          CREATE (b:Node {id:2,v:2,s:'b',b:false,l:[]})
          CREATE (c:Node {id:3,v:3,s:'c',b:true,l:[3]})
          CREATE (a)-[:R {k:1}]->(b)
          CREATE (b)-[:R {k:2}]->(c)""").close());
    }

    // Regression: #11693
    @Test
    void propertyAccessOnAnUnboundMapProjectionIsRefused() {
      assertThatThrownBy(() -> query("RETURN (n {id:1}).id AS id"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("Variable 'n' not defined");
    }

    // Regression: #11693
    @Test
    void anUnboundMapProjectionIsRefused() {
      assertThatThrownBy(() -> query("RETURN n {.id} AS m"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("Variable 'n' not defined");
    }

    // Regression: #11693
    @Test
    void theIssueQueryWithAnUnboundMapProjectionIsRefused() {
      assertThatThrownBy(() -> command("""
          FOREACH (x IN [1,2] | SET (n {id:1}).s = 'upd')
          RETURN (n {id:1}).id AS id, (n {id:1}).s AS s"""))
          .isInstanceOf(CommandSemanticException.class);
    }

    // Regression: #11693
    @Test
    void aMapProjectionIsNotAnAssignableSetReceiver() {
      assertThatThrownBy(() -> command("""
          MATCH (n:Node {id:1})
          FOREACH (x IN [1,2] | SET (n {id:1}).s = 'upd')
          RETURN n.id AS id, n.s AS s"""))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("expected Node or Relationship but was Map");
      assertThat(query("MATCH (n:Node {id:1}) RETURN n.s AS s").getFirst().<String>getProperty("s")).isEqualTo("a");
    }

    // Regression: #11693
    @Test
    void aMapProjectionIsNotAnAssignableSetReceiverOutsideForeach() {
      assertThatThrownBy(() -> command("MATCH (n:Node {id:1}) SET (n {id:1}).s = 'upd' RETURN n.s AS s"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("expected Node or Relationship but was Map");
    }

    // Regression: #11693
    @Test
    void aReceiverThatEvaluatesToAMapAtRunTimeIsATypeError() {
      // The CASE hides the kind of the receiver from the validator: the SET must still refuse the map once it is known,
      // rather than skip the write
      assertThatThrownBy(() -> command("MATCH (n:Node {id:1}) SET (CASE WHEN true THEN n {.id} END).s = 'upd'"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("expected Node or Relationship but was MAP");
      assertThat(query("MATCH (n:Node {id:1}) RETURN n.s AS s").getFirst().<String>getProperty("s")).isEqualTo("a");
    }

    // Regression: #11693
    @Test
    void aReceiverThatEvaluatesToANodeAtRunTimeStillWrites() {
      command("MATCH (n:Node {id:1}) SET (CASE WHEN true THEN n END).s = 'upd'");
      assertThat(query("MATCH (n:Node {id:1}) RETURN n.s AS s").getFirst().<String>getProperty("s")).isEqualTo("upd");
    }

    // Regression: #11693
    @Test
    void aReceiverThatEvaluatesToNullAtRunTimeIsStillANoOp() {
      command("MATCH (n:Node {id:1}) SET (CASE WHEN false THEN n END).s = 'upd'");
      assertThat(query("MATCH (n:Node {id:1}) RETURN n.s AS s").getFirst().<String>getProperty("s")).isEqualTo("a");
    }

    // Regression: #11693
    @Test
    void aBoundMapProjectionStillResolves() {
      final List<Result> rows = query("MATCH (n:Node {id:1}) RETURN (n {id:1}).id AS id");
      assertThat(rows).hasSize(1);
      assertThat(rows.getFirst().<Object>getProperty("id")).isEqualTo(1L);
    }

    // Regression: #11693
    @Test
    void aBoundMapProjectionWithAPropertySelectorStillResolves() {
      final List<Result> rows = query("MATCH (n:Node {id:1}) RETURN n {.id, .s} AS m");
      assertThat(rows).hasSize(1);
      assertThat(rows.getFirst().<Object>getProperty("m")).isEqualTo(java.util.Map.of("id", 1, "s", "a"));
    }

    // Regression: #11693
    @Test
    void aSetOnTheBoundVariableItselfStillWrites() {
      command("MATCH (n:Node {id:1}) FOREACH (x IN [1,2] | SET n.s = 'upd')");
      assertThat(query("MATCH (n:Node {id:1}) RETURN n.s AS s").getFirst().<String>getProperty("s")).isEqualTo("upd");
    }

    // Regression: #11693
    @Test
    void theColonLabelFormIsASyntaxError() {
      assertThatThrownBy(() -> query("RETURN (n:Node {id:1}).id AS id"))
          .isInstanceOf(CommandParsingException.class);
    }

    // Regression: #11693
    @Test
    void aRuntimeMapReceiverRefusesTheWholeSetClauseIncludingAnEarlierValidItem() {
      assertThatThrownBy(() -> command(
          "MATCH (n:Node {id:1}) SET n.s = 'x', (CASE WHEN true THEN n {.id} END).v = 9"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("expected Node or Relationship but was");
      assertThat(query("MATCH (n:Node {id:1}) RETURN n.s AS s").getFirst().<String>getProperty("s")).isEqualTo("a");
    }

    // Regression: #11693
    @Test
    void aMapProjectionReceiverInMergeOnMatchSetIsRefused() {
      assertThatThrownBy(() -> command("MERGE (n:Node {id:1}) ON MATCH SET (n {id:1}).s = 'x'"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("expected Node or Relationship but was Map");
      assertThat(query("MATCH (n:Node {id:1}) RETURN n.s AS s").getFirst().<String>getProperty("s")).isEqualTo("a");
    }

    // Regression: #11693
    @Test
    void aMapProjectionReceiverInMergeOnCreateSetIsRefused() {
      assertThatThrownBy(() -> command("MERGE (n:Node {id:99}) ON CREATE SET (n {id:1}).s = 'x'"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("expected Node or Relationship but was Map");
      assertThat(query("MATCH (n:Node {id:99}) RETURN n").size()).isZero();
    }

    // Regression: #11693
    @Test
    void anUnboundVariableInsideANonMapSetTargetIsRefused() {
      assertThatThrownBy(() -> command("MATCH (n:Node {id:1}) SET (CASE WHEN true THEN m END).s = 1"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("Variable 'm' not defined");
    }

    // Regression: #11693
    @Test
    void aReceiverThatEvaluatesToAScalarAtRunTimeIsATypeError() {
      assertThatThrownBy(() -> command("MATCH (n:Node {id:1}) SET (CASE WHEN true THEN 1 END).s = 'upd'"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("expected Node or Relationship but was");
      assertThat(query("MATCH (n:Node {id:1}) RETURN n.s AS s").getFirst().<String>getProperty("s")).isEqualTo("a");
    }

    private List<Result> query(final String cypher) {
      try (final ResultSet rs = database.query("opencypher", cypher)) {
        return rs.stream().toList();
      }
    }

    private void command(final String cypher) {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", cypher)) {
          rs.stream().toList();
        }
      });
    }
  }

  /**
   * Issue #6311: {@code WITH *} is an identity projection, so putting one between a MATCH and what reads it must
   * leave both the rows and the bindings alone. It did not: two comma-separated patterns of the same MATCH that
   * share a variable were joined on it without the projection and multiplied out into a Cartesian product with it.
   * <p>
   * The join is performed by the identity check each hop runs against the names already bound when it executes.
   * Those names used to be handed to the step as the planner's own live, mutable set, which a following WITH
   * clears - so the check silently stopped seeing the shared variable.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class WithStarScope {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/testopencypher-withstar-6311").create();
      cypher("CREATE (a:l1 {tag:'a'})<-[:R0 {k7:false,k8:true}]-(n0 {tag:'n0a',k2:true})<-[:rt0]-(x)<-[:R2]-(n1 {tag:'A'})");
      cypher("CREATE (a:l1 {tag:'b'})<-[:R0 {k7:false,k8:true}]-(n0 {tag:'n0b',k2:true})<-[:rt0]-(x)<-[:R2]-(n1 {tag:'B'})");
      cypher("MATCH (n1 {tag:'A'}) CREATE (n2 {tag:'n2a'})<-[:rt8 {k3:'d',k10:-1957561185}]-(y)-[:R3]->(n1)");
      cypher("MATCH (n1 {tag:'B'}) CREATE (n2 {tag:'n2b'})<-[:rt8 {k3:'d',k10:-1957561185}]-(y)-[:R3]->(n1)");
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #6311
    @Test
    void withStarKeepsOptionalMatchCardinality() {
      final String pattern = """
          OPTIONAL MATCH (:l1)<-[r0 {k7:false,k8:true}]-(n0 {k2:true})<-[r1:rt0]-()<-[r2]-(n1),
            (n2)<-[:rt8 {k3:'d',k10:-1957561185}]-()-[]->(n1)
          """;

      assertThat(count(pattern + "RETURN count(*) AS row_count")).isEqualTo(2);
      assertThat(count(pattern + "WITH *\nRETURN count(*) AS row_count")).isEqualTo(2);
    }

    // Regression: #6311
    @Test
    void withStarKeepsMatchCardinality() {
      // Same defect without OPTIONAL: the shared variable is what joins the two comma-separated patterns.
      final String pattern = "MATCH (n0 {k2:true})<-[:rt0]-()<-[]-(n1), (n2)<-[:rt8]-()-[]->(n1)\n";
      final String projection = "RETURN n0.tag AS n0, n1.tag AS n1, n2.tag AS n2";

      assertThat(rows(pattern + projection)).containsExactlyInAnyOrder("n0a|A|n2a", "n0b|B|n2b");
      assertThat(rows(pattern + "WITH *\n" + projection)).containsExactlyInAnyOrder("n0a|A|n2a", "n0b|B|n2b");
    }

    // Regression: #6311
    @Test
    void withStarKeepsTheJoinOnAVariableLengthPattern() {
      // A variable-length hop resolves its already-bound target from the incoming row rather than from a
      // plan-time variable set, so it never had the live-set exposure the fixed-length hop did. Pinned here
      // because it is the branch a reader would expect to share the defect.
      final String pattern = "MATCH (n0 {k2:true})<-[:rt0]-()<-[]-(n1), (n2)<-[:rt8*1..2]-()-[]->(n1)\n";
      final String projection = "RETURN n0.tag AS n0, n1.tag AS n1, n2.tag AS n2";

      assertThat(rows(pattern + projection)).containsExactlyInAnyOrder("n0a|A|n2a", "n0b|B|n2b");
      assertThat(rows(pattern + "WITH *\n" + projection)).containsExactlyInAnyOrder("n0a|A|n2a", "n0b|B|n2b");
    }

    // Regression: #6311
    @Test
    void explicitProjectionOfTheSharedVariableBehavesTheSame() {
      final String pattern = "MATCH (n0 {k2:true})<-[:rt0]-()<-[]-(n1), (n2)<-[:rt8]-()-[]->(n1)\n";
      assertThat(rows(pattern + "WITH n0, n1, n2\nRETURN n0.tag AS n0, n1.tag AS n1, n2.tag AS n2"))
          .containsExactlyInAnyOrder("n0a|A|n2a", "n0b|B|n2b");
    }

    // Regression: #6311
    @Test
    void withStarKeepsVariablesBoundForTheNextMatch() {
      // WITH * forwards the incoming scope, so the following MATCH must recognise x as already bound and
      // expand from it rather than re-scanning every vertex.
      assertThat(rows("""
          MATCH (n0 {k2:true})<-[:rt0]-(x)
          WITH *
          MATCH (x)<-[]-(n1)
          RETURN n0.tag AS n0, n1.tag AS n1, '' AS n2"""))
          .containsExactlyInAnyOrder("n0a|A|", "n0b|B|");
    }

    // Regression: #6311
    @Test
    void withStarPlusAliasKeepsBothTheScopeAndTheAlias() {
      assertThat(rows("""
          MATCH (n0 {k2:true})<-[:rt0]-(x)
          WITH *, n0.tag AS renamed
          MATCH (x)<-[]-(n1)
          RETURN n0.tag AS n0, n1.tag AS n1, renamed AS n2"""))
          .containsExactlyInAnyOrder("n0a|A|n0a", "n0b|B|n0b");
    }

    private long count(final String query) {
      final long[] value = new long[1];
      database.transaction(() -> {
        try (final ResultSet rs = database.query("opencypher", query)) {
          assertThat(rs.hasNext()).isTrue();
          value[0] = ((Number) rs.next().getProperty("row_count")).longValue();
        }
      });
      return value[0];
    }

    private List<String> rows(final String query) {
      final List<String> out = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.query("opencypher", query)) {
          while (rs.hasNext()) {
            final Result r = rs.next();
            out.add(r.getProperty("n0") + "|" + r.getProperty("n1") + "|" + r.<Object>getProperty("n2"));
          }
        }
      });
      return out;
    }

    private void cypher(final String query) {
      database.transaction(() -> database.command("opencypher", query));
    }
  }

  /**
   * Issue #12245: the WHERE of a WITH that aggregates (or is DISTINCT) read a variable the projection collapsed as null, so
   * {@code WITH n.b AS v, count(*) AS c WHERE n.b IS NOT NULL} filtered every row out. A WHERE expression that repeats a
   * grouping key (or reads a property of a projected variable) resolves against the projected column, as Neo4j does; a
   * reference to a collapsed variable that is no grouping key is refused instead of being read as null.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class WithCollapsingWhereScope extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (:Node {id: 1, b: true}), (:Node {id: 2, b: false}), (:Node {id: 3, b: true})"));
    }

    // Regression: #12245
    @Test
    void whereOnTheGroupingKeyExpressionAfterCountKeepsTheGroups() {
      assertThat(rows("MATCH (n:Node) WITH n.b AS v, count(*) AS c WHERE n.b IS NOT NULL RETURN v, c ORDER BY v"))//
          .containsExactly("false:1", "true:2");
    }

    // Regression: #12245
    @Test
    void whereOnTheProjectedAliasIsUnchanged() {
      assertThat(rows("MATCH (n:Node) WITH n.b AS v, count(*) AS c WHERE v IS NOT NULL RETURN v, c ORDER BY v"))//
          .containsExactly("false:1", "true:2");
    }

    // Regression: #12245
    @Test
    void whereBuiltOnTheGroupingKeyFiltersTheGroups() {
      assertThat(rows("MATCH (n:Node) WITH n.b AS v, count(*) AS c WHERE n.b = true RETURN v, c"))//
          .containsExactly("true:2");
      assertThat(rows("MATCH (n:Node) WITH n.b AS v, count(*) AS c WHERE NOT n.b RETURN v, c"))//
          .containsExactly("false:1");
      assertThat(rows("MATCH (n:Node) WITH n.b AS v, count(*) AS c WHERE n.b IN [false] AND c > 0 RETURN v, c"))//
          .containsExactly("false:1");
    }

    // Regression: #12245
    @Test
    void whereRepeatingAProjectedPredicateReadsItsColumn() {
      final List<Object> counts = new ArrayList<>();
      database.query("opencypher", "MATCH (n:Node) WITH n.id > 1 AS big, count(*) AS c WHERE n.id > 1 RETURN big, c").stream()
          .forEach(r -> counts.add(r.getProperty("big") + ":" + r.getProperty("c")));
      assertThat(counts).containsExactly("true:2");
    }

    // Regression: #12245
    @Test
    void aLiteralFirstPredicateStillMatchesItsProjection() {
      // The WHERE is canonicalized to n.id > 1: the rewrite has to run on the predicate as written
      final List<Object> counts = new ArrayList<>();
      database.query("opencypher", "MATCH (n:Node) WITH 1 < n.id AS big, count(*) AS c WHERE 1 < n.id RETURN big, c").stream()
          .forEach(r -> counts.add(r.getProperty("big") + ":" + r.getProperty("c")));
      assertThat(counts).containsExactly("true:2");
    }

    // Regression: #12245
    @Test
    void aGroupingKeyInsideAListLiteralReadsItsColumn() {
      assertThat(rows("MATCH (n:Node) WITH n.b AS v, count(*) AS c WHERE true IN [n.b] RETURN v, c")).containsExactly("true:2");
    }

    // Regression: #12245
    @Test
    void aProjectedAliasThatReusesAnIncomingNameKeepsItsMeaning() {
      // b in the WHERE is the column b (from a), not the incoming b that is projected as c
      final List<String> values = new ArrayList<>();
      database.query("opencypher", "WITH 1 AS a, 2 AS b WITH DISTINCT a AS b, b AS c WHERE b = 1 RETURN b, c").stream()
          .forEach(r -> values.add(r.getProperty("b") + ":" + r.getProperty("c")));
      assertThat(values).containsExactly("1:2");
    }

    // Regression: #12245
    @Test
    void aMapProjectionOfANameAnotherItemProjectsIsNotMappedToItsColumn() {
      // After the WITH, n is the integer column: n {.b} projects that integer, not the node the map p was projected from, so
      // no group equals {b: true} (Neo4j refuses the projection of an integer outright). Mapped to p, two groups would pass
      assertThat(database.query("opencypher",
          "MATCH (n:Node) WITH DISTINCT n.id AS n, n {.b} AS p WHERE n {.b} = {b: true} RETURN n, p").stream().toList()).isEmpty();
    }

    // Regression: #12245
    @Test
    void whereReadingAPropertyOfAProjectedVariableFollowsItsColumn() {
      final List<Object> ids = new ArrayList<>();
      database.query("opencypher", "MATCH (n:Node) WITH n AS m, count(*) AS c WHERE n.id > 1 RETURN m.id AS id ORDER BY id")
          .stream().forEach(r -> ids.add(r.getProperty("id")));
      assertThat(ids).containsExactly(2, 3);
    }

    // Regression: #12245
    @Test
    void whereAfterDistinctOnTheProjectedExpressionKeepsTheRows() {
      final List<Object> values = new ArrayList<>();
      database.query("opencypher", "MATCH (n:Node) WITH DISTINCT n.b AS v WHERE n.b IS NOT NULL RETURN v ORDER BY v").stream()
          .forEach(r -> values.add(r.getProperty("v")));
      assertThat(values).containsExactly(false, true);
    }

    // Regression: #12245
    @Test
    void whereOnACollapsedVariableThatIsNoGroupingKeyIsRefused() {
      assertThatThrownBy(() -> rows("MATCH (n:Node) WITH n.b AS v, count(*) AS c WHERE n.id > 1 RETURN v, c"))//
          .isInstanceOf(CommandSemanticException.class).hasMessageContaining("'n'");
      assertThatThrownBy(() -> rows("MATCH (n:Node) WITH DISTINCT n.b AS v WHERE n.id > 1 RETURN v, 0 AS c"))//
          .isInstanceOf(CommandSemanticException.class).hasMessageContaining("'n'");
    }

    // Regression: #12245
    @Test
    void whereOfAPlainWithStillSeesTheIncomingVariables() {
      final List<Object> values = new ArrayList<>();
      database.query("opencypher", "MATCH (n:Node) WITH n.b AS v WHERE n.b IS NOT NULL RETURN v ORDER BY v").stream()
          .forEach(r -> values.add(r.getProperty("v")));
      assertThat(values).containsExactly(false, true, true);
    }

    // Regression: #12245
    @Test
    void whereOfAnyWithNamingAnUnboundVariableIsRefused() {
      assertThatThrownBy(() -> rows("MATCH (n:Node) WITH n.b AS v WHERE zz.b IS NOT NULL RETURN v, 0 AS c"))//
          .isInstanceOf(CommandSemanticException.class).hasMessageContaining("'zz'");
      assertThatThrownBy(() -> rows("MATCH (n:Node) WITH *, n.b AS v WHERE zz.b IS NOT NULL RETURN v, 0 AS c"))//
          .isInstanceOf(CommandSemanticException.class).hasMessageContaining("'zz'");
    }

    private List<String> rows(final String query) {
      final List<String> rows = new ArrayList<>();
      for (final Result r : database.query("opencypher", query).stream().toList())
        rows.add(r.getProperty("v") + ":" + r.getProperty("c"));
      return rows;
    }
  }

  /**
   * Issue #11762: the WHERE of a WITH filters the rows the WITH produces, so it runs after its ORDER BY, SKIP and LIMIT. It was
   * pushed below them and filtered the rows entering the limit, so {@code WITH x ORDER BY x LIMIT 1 WHERE x = 2} answered the row
   * the limit removed. Neo4j and Memgraph answer no row.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class WithWhereAfterLimit extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.getSchema().createVertexType("Node");
        database.command("opencypher", "CREATE (:Node {id: 1, v: 1, b: true})");
        database.command("opencypher", "CREATE (:Node {id: 2, v: 2, b: false})");
        database.command("opencypher", "CREATE (:Node {id: 3, v: 3, b: true})");
      });
    }

    // Regression: #11762
    @Test
    void whereAfterLimitFiltersTheLimitedRows() {
      assertThat(column("UNWIND [1,2,3] AS x WITH x ORDER BY x LIMIT 1 WHERE x = 2 RETURN x AS x", "x")).isEmpty();
      assertThat(column("UNWIND [1,2,3] AS x WITH x ORDER BY x LIMIT 1 WHERE x = 1 RETURN x AS x", "x")).containsExactly(1L);
      assertThat(column("UNWIND [1,2,3] AS x WITH x LIMIT 1 WHERE x = 2 RETURN x AS x", "x")).isEmpty();
    }

    // Regression: #11762
    @Test
    void whereAfterSkipFiltersTheSkippedRows() {
      assertThat(column("UNWIND [1,2,3] AS x WITH x ORDER BY x SKIP 2 WHERE x = 1 RETURN x AS x", "x")).isEmpty();
      assertThat(column("UNWIND [1,2,3] AS x WITH x ORDER BY x SKIP 2 WHERE x = 3 RETURN x AS x", "x")).containsExactly(3L);
      assertThat(column("UNWIND [1,2,3] AS x WITH x ORDER BY x SKIP 1 LIMIT 1 WHERE x = 3 RETURN x AS x", "x")).isEmpty();
      assertThat(column("UNWIND [1,2,3] AS x WITH x ORDER BY x DESC SKIP 1 LIMIT 1 WHERE x = 2 RETURN x AS x", "x")).containsExactly(2L);
    }

    // Regression: #11762
    @Test
    void graphWhereAfterLimit() {
      assertThat(column("MATCH (n:Node) WITH n ORDER BY n.v LIMIT 2 WHERE n.b = true RETURN n.id AS id ORDER BY id", "id"))
          .containsExactly(1);
      // a WHERE that keeps both limited rows still answers both
      assertThat(column("MATCH (n:Node) WITH n ORDER BY n.v LIMIT 2 WHERE n.id < 10 RETURN n.id AS id ORDER BY id", "id"))
          .containsExactly(1, 2);
      assertThat(column("MATCH (n:Node) WITH n ORDER BY n.v SKIP 1 WHERE n.b = true RETURN n.id AS id ORDER BY id", "id"))
          .containsExactly(3);
      assertThat(column("MATCH (n:Node) WITH n.id AS id, n.b AS b ORDER BY id LIMIT 2 WHERE b RETURN id ORDER BY id", "id"))
          .containsExactly(1);
    }

    // Regression: #11762
    @Test
    void whereBeforeTheWithPipelineIsUnchanged() {
      assertThat(column("MATCH (n:Node) WHERE n.b = true WITH n ORDER BY n.v LIMIT 2 RETURN n.id AS id ORDER BY id", "id"))
          .containsExactly(1, 3);
    }

    // Regression: #11762
    @Test
    void whereAfterLimitOnAnAggregatingAndDistinctWith() {
      assertThat(column("UNWIND [1,1,2,2,3] AS x WITH DISTINCT x ORDER BY x LIMIT 2 WHERE x = 3 RETURN x AS x", "x")).isEmpty();
      assertThat(column("UNWIND [1,1,2,2,3] AS x WITH DISTINCT x ORDER BY x LIMIT 2 WHERE x = 2 RETURN x AS x", "x"))
          .containsExactly(2L);
      assertThat(column("UNWIND [1,1,2,2,3] AS x WITH x, count(*) AS c ORDER BY x LIMIT 1 WHERE x = 2 RETURN x AS x", "x")).isEmpty();
      assertThat(column("UNWIND [1,1,2,2,3] AS x WITH x, count(*) AS c ORDER BY c DESC, x LIMIT 2 WHERE c = 2 RETURN x AS x ORDER BY x",
          "x")).containsExactly(1L, 2L);
    }

    private List<Object> column(final String query, final String name) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet resultSet = database.query("opencypher", query)) {
        while (resultSet.hasNext())
          values.add(resultSet.next().getProperty(name));
      }
      return values;
    }
  }

  /**
   * Regression test for issue #6334: a projection aliased to the backticked variable {@code `*`} was mistaken for
   * {@code WITH *} and forwarded the incoming scope instead of resetting it to the one name it projects, while its own
   * alias was never projected at all.
   * <p>
   * The star is now a property of the projection item - the parser builds it, and only the parser - rather than of the
   * name it carries, so a user variable that happens to be spelled {@code *} is an ordinary projection. That also
   * settles the one case the name-based test could never settle: the bare {@code WITH `*`}, which reads a variable
   * called {@code *} out of scope rather than forwarding everything.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class BacktickedStarAlias {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher-backticked-star-alias-6334");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.transaction(() -> database.command("opencypher", "CREATE (a:P {name:'a'})-[:R]->(b:P {name:'b'})"));
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #6334
    @Test
    void anAliasNamedStarResetsTheScopeLikeAnyOtherAlias() {
      // After WITH n AS `*` the name n is out of scope, so the second MATCH binds a fresh n over both :P nodes.
      assertThat(count("MATCH (n:P {name:'a'}) WITH n AS `*` MATCH (n:P) RETURN count(*) AS c")).isEqualTo(2);
    }

    // Regression: #6334
    @Test
    void anOrdinaryAliasBehavesTheSameWay() {
      assertThat(count("MATCH (n:P {name:'a'}) WITH n AS other MATCH (n:P) RETURN count(*) AS c")).isEqualTo(2);
    }

    // Regression: #6334
    @Test
    void anAliasNamedStarIsProjected() {
      assertThat(single("MATCH (n:P {name:'a'}) WITH n AS `*` RETURN `*`.name AS v")).isEqualTo("a");
    }

    // Regression: #6334
    @Test
    void aVariableNamedStarCanBeProjectedOnwards() {
      assertThat(single("MATCH (n:P {name:'a'}) WITH n AS `*` WITH `*` AS x RETURN x.name AS v")).isEqualTo("a");
    }

    // Regression: #6334
    @Test
    void theRealStarStillForwardsTheScope() {
      // WITH * keeps n bound, so the second MATCH is answered from the single node the row already holds.
      assertThat(count("MATCH (n:P {name:'a'}) WITH * MATCH (n:P) RETURN count(*) AS c")).isEqualTo(1);
    }

    // Regression: #6334
    @Test
    void theRealStarStillForwardsWhenCombinedWithAProjection() {
      assertThat(count("MATCH (n:P {name:'a'}) WITH *, n.name AS nm MATCH (n:P) RETURN count(*) AS c")).isEqualTo(1);
    }

    // Regression: #6334
    @Test
    void twoColumnsNamedStarStillCollide() {
      // The duplicate-column check used to exempt any item whose name was "*", real star or not, so two projections
      // aliased to the backticked star slipped past it - the same name-vs-item confusion this issue is about.
      assertThatThrownBy(() -> database.query("opencypher",
          "MATCH (n:P) RETURN n.name AS `*`, n.name AS `*`"))
          .hasMessageContaining("ColumnNameConflict");
    }

    // Regression: #6334
    @Test
    void theRealStarIsNotAColumnAndCollidesWithNothing() {
      assertThat(count("MATCH (n:P {name:'a'}) WITH *, n.name AS nm RETURN count(*) AS c")).isEqualTo(1);
    }

    // Regression: #6334
    @Test
    void returnStarStillProjectsEverythingInScope() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:P {name:'a'}) RETURN *")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().getPropertyNames()).contains("n");
      }
    }

    private long count(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return ((Number) rs.next().getProperty("c")).longValue();
      }
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return rs.next().getProperty("v");
      }
    }
  }

  /**
   * Issue #12354: a query that concludes with a reading clause ({@code UNWIND}, and equally {@code MATCH}, {@code OPTIONAL MATCH},
   * {@code WITH}, {@code LOAD CSV} or a returning {@code CALL { }}) was accepted and answered the variables in scope. Neo4j and
   * Memgraph refuse it at compile time ("Query cannot conclude with UNWIND (must be a RETURN clause, a FINISH clause, an update
   * clause, a unit subquery call, or a procedure call with no YIELD)"), and so does ArcadeDB now.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class QueryConclusion extends TestHelper {

    @BeforeEach
    void createGraph() {
      database.transaction(() -> database.command("opencypher", "CREATE (a:A)-[:LOOP]->(a), ()-[:T]->()"));
    }

    // Regression: #12354
    @Test
    void theReportedQueryEndsWithReturnAndCountsTheLoop() {
      // The reproducer as written concludes with RETURN: it is valid, and the one self-loop is counted
      try (final ResultSet rs = database.query("opencypher", "MATCH (n)-[r]->(n) "
          + "WITH * WHERE CASE WHEN true THEN coalesce(true, false) ELSE false END "
          + "UNWIND [[794078]] AS x UNWIND x AS y WITH * RETURN count(r)")) {
        assertThat(rs.next().<Long>getProperty("count(r)")).isEqualTo(1L);
        assertThat(rs.hasNext()).isFalse();
      }
    }

    // Regression: #12354
    @Test
    void aQueryConcludingWithAReadingClauseIsRefused() {
      for (final Object[] query : new Object[][] {//
          { "MATCH (n)-[r]->(n) WITH * WHERE true UNWIND [[794078]] AS x UNWIND x AS y", "UNWIND" },//
          { "UNWIND [1, 2] AS x", "UNWIND" },//
          { "MATCH (n) WITH * WHERE true UNWIND [1] AS x", "UNWIND" },//
          { "MATCH (n)", "MATCH" },//
          { "MATCH (n) WHERE n.x = 1", "MATCH" },//
          { "OPTIONAL MATCH (n)", "OPTIONAL MATCH" },//
          { "WITH 1 AS x", "WITH" },//
          { "MATCH (n) WITH n", "WITH" },//
          { "MATCH (n) CALL { WITH n RETURN n.x AS x }", "CALL" },//
          { "CALL { RETURN 1 AS x }", "CALL" } }) {
        assertThatThrownBy(() -> database.query("opencypher", (String) query[0]).close()).as((String) query[0])//
            .isInstanceOf(CommandParsingException.class)//
            .hasMessageContaining("Query cannot conclude with " + query[1] + " (must be a RETURN clause");
      }
    }

    // Regression: #12354
    @Test
    void theBodyOfACallSubqueryConcludesLikeAQuery() {
      assertThatThrownBy(() -> database.query("opencypher", "CALL { MATCH (n) } RETURN 1 AS x").close())//
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("Query cannot conclude with MATCH");
      assertThatThrownBy(() -> database.query("opencypher", "CALL { MATCH (n) RETURN n UNION MATCH (n) } RETURN 1 AS x").close())//
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("Query cannot conclude with MATCH");
      assertThatThrownBy(() -> database.query("opencypher", "MATCH (m) RETURN EXISTS { CALL { WITH m UNWIND [1] AS x } } AS r").close())//
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("Query cannot conclude with UNWIND");
    }

    // Regression: #12354
    @Test
    void aUnionBranchConcludesLikeAQuery() {
      assertThatThrownBy(() -> database.query("opencypher", "RETURN 1 AS x UNION MATCH (n)").close())//
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("Query cannot conclude with MATCH");
      // a CALL body two levels down in a UNION branch without RETURN, which the walk of the nested statements does not reach
      assertThatThrownBy(() -> database.command("opencypher",
          "CALL { CALL { MATCH (n) } CREATE (:B) } UNION CALL { CREATE (:B) }").close())//
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("Query cannot conclude with MATCH");
      assertThatThrownBy(() -> database.command("opencypher", "CALL { CALL { MATCH (n) } CREATE (:B) }").close())//
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("Query cannot conclude with MATCH");
    }

    // Regression: #12354
    @Test
    void everyValidConclusionIsStillAccepted() {
      for (final String query : List.of(//
          "MATCH (n) RETURN count(n) AS c",//
          "UNWIND [1, 2] AS x RETURN x",//
          "MATCH (n) FINISH",//
          "RETURN 1 AS x UNION RETURN 2 AS x",//
          "MATCH (n) CALL { WITH n RETURN n.x AS x } RETURN x",//
          // a procedure call with no YIELD, a standalone procedure call with YIELD
          "CALL db.labels()",//
          "CALL db.labels() YIELD label",//
          // EXISTS and COUNT bodies may end with a pattern
          "MATCH (n) WHERE EXISTS { MATCH (n)-->() } RETURN count(n) AS c",//
          // the RETURN of a nested CALL is not the body's: the body is still run as a query that concludes with a RETURN
          "MATCH (n) WHERE EXISTS { MATCH (n)-->(m) CALL { WITH m RETURN m.x AS x } } RETURN count(n) AS c",//
          "MATCH (n) RETURN COUNT { MATCH (n)-->(m) CALL { WITH m RETURN m.x AS x } } AS c",//
          "MATCH (n) RETURN COUNT { MATCH (n)-->() } AS c"))
        assertThatCode(() -> database.query("opencypher", query).close()).as(query).doesNotThrowAnyException();

      for (final String query : List.of(//
          "CREATE (:B)",//
          // a unit subquery
          "MATCH (n:A) CALL { WITH n SET n.seen = true }",//
          "MATCH (n:B) SET n.x = 1",//
          "MATCH (n:B) REMOVE n.x",//
          "MERGE (:C)",//
          "UNWIND [1] AS i FOREACH (j IN [i] | CREATE (:D {j: j}))",//
          "MATCH (n:B) DETACH DELETE n"))
        assertThatCode(() -> database.transaction(() -> database.command("opencypher", query).close())).as(query)
            .doesNotThrowAnyException();
    }
  }
}
