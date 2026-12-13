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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for label disjunction patterns in Cypher MATCH clauses.
 * Tests that (n:A|B) returns nodes with label A OR label B.
 *
 * Reproduces GitHub issue #4211 where MATCH (n:A|B) returned 0 rows even when
 * nodes with both labels existed.
 */
class CypherLabelDisjunctionTest {
  private Database database;

  @BeforeEach
  void setUp() {
    final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher-label-disjunction");
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
    database.transaction(() ->
      database.command("opencypher",
          "CREATE (:A {id: 1}), (:B {id: 2}), (:C {id: 3})"));
  }

  @AfterEach
  void tearDown() {
    if (database != null) {
      database.drop();
      database = null;
    }
  }

  @Test
  void twoLabelDisjunctionReturnsBothNodes() {
    final ResultSet rs = database.query("opencypher",
        "MATCH (n:A|B) RETURN n.id AS id ORDER BY id");
    final List<Integer> ids = collectIds(rs);
    assertThat(ids).containsExactly(1, 2);
  }

  @Test
  void twoLabelDisjunctionCountIsTwo() {
    final ResultSet rs = database.query("opencypher",
        "MATCH (n:A|B) RETURN count(*) AS cnt");
    assertThat(rs.hasNext()).isTrue();
    assertThat(((Number) rs.next().getProperty("cnt")).intValue()).isEqualTo(2);
  }

  @Test
  void twoLabelDisjunctionAcReturnsACNodes() {
    final ResultSet rs = database.query("opencypher",
        "MATCH (n:A|C) RETURN n.id AS id ORDER BY id");
    final List<Integer> ids = collectIds(rs);
    assertThat(ids).containsExactly(1, 3);
  }

  @Test
  void twoLabelDisjunctionBCReturnsBCNodes() {
    final ResultSet rs = database.query("opencypher",
        "MATCH (n:B|C) RETURN n.id AS id ORDER BY id");
    final List<Integer> ids = collectIds(rs);
    assertThat(ids).containsExactly(2, 3);
  }

  @Test
  void threeLabelDisjunctionReturnsAllThreeNodes() {
    final ResultSet rs = database.query("opencypher",
        "MATCH (n:A|B|C) RETURN n.id AS id ORDER BY id");
    final List<Integer> ids = collectIds(rs);
    assertThat(ids).containsExactly(1, 2, 3);
  }

  @Test
  void threeLabelDisjunctionCountIsThree() {
    final ResultSet rs = database.query("opencypher",
        "MATCH (n:A|B|C) RETURN count(*) AS cnt");
    assertThat(rs.hasNext()).isTrue();
    assertThat(((Number) rs.next().getProperty("cnt")).intValue()).isEqualTo(3);
  }

  @Test
  void singleLabelMatchStillWorks() {
    final ResultSet rs = database.query("opencypher",
        "MATCH (n:A) RETURN count(*) AS cnt");
    assertThat(rs.hasNext()).isTrue();
    assertThat(((Number) rs.next().getProperty("cnt")).intValue()).isEqualTo(1);
  }

  @Test
  void labelDisjunctionWithPropertyFilter() {
    final ResultSet rs = database.query("opencypher",
        "MATCH (n:A|B) WHERE n.id > 1 RETURN n.id AS id");
    final List<Integer> ids = collectIds(rs);
    assertThat(ids).containsExactly(2);
  }

  @Test
  void labelDisjunctionAnchorWithRelationshipFallsBackToLegacy() {
    // Anchor-side disjunction with a relationship — planner falls back to MatchNodeStep
    // (ExpandAll cannot represent OR semantics on the target side). Must still return rows.
    database.transaction(() ->
      database.command("opencypher",
          """
          MATCH (a:A {id: 1}), (b:B {id: 2}), (c:C {id: 3}) \
          CREATE (a)-[:REL]->(c), (b)-[:REL]->(c)"""));

    final ResultSet rs = database.query("opencypher",
        "MATCH (n:A|B)-[:REL]->(m) RETURN n.id AS id ORDER BY id");
    final List<Integer> ids = collectIds(rs);
    assertThat(ids).containsExactly(1, 2);
  }

  @Test
  void labelDisjunctionMatchesSubtypeInstances() {
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:Animal:Dog {id: 10})");
      database.command("opencypher", "CREATE (:Pet {id: 20})");
    });

    final ResultSet rs = database.query("opencypher",
        "MATCH (n:Animal|Pet) RETURN n.id AS id ORDER BY id");
    final List<Integer> ids = collectIds(rs);
    assertThat(ids).containsExactly(10, 20);
  }

  @Test
  void labelDisjunctionMatchesSchemaSubtype() {
    // Real schema inheritance: Dog extends Animal as a parent type, not via multi-label.
    // The scan must include Dog records when querying MATCH (n:Animal|X) — verifies the
    // type.instanceOf(label) path that walks the schema parent chain.
    database.transaction(() -> {
      database.getSchema().createVertexType("Animal");
      database.getSchema().getOrCreateVertexType("Dog").addSuperType("Animal");
      database.command("opencypher", "CREATE (:Dog {id: 100})");
      database.command("opencypher", "CREATE (:Pet {id: 200})");
    });

    final ResultSet rs = database.query("opencypher",
        "MATCH (n:Animal|Pet) RETURN n.id AS id ORDER BY id");
    final List<Integer> ids = collectIds(rs);
    assertThat(ids).containsExactly(100, 200);
  }

  private List<Integer> collectIds(final ResultSet rs) {
    final List<Integer> ids = new ArrayList<>();
    while (rs.hasNext()) {
      final Result r = rs.next();
      final Object val = r.getProperty("id");
      ids.add(((Number) val).intValue());
    }
    return ids;
  }

  /** See issue #3923 */
  @Nested
  class DynamicLabelRegression {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/testopencypher-dynamic-label-3923");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Issue #3923: dynamic label expression resolved from a WITH-bound variable matches nodes by that label
    @Test
    void dynamicLabelMatchingFromWithBinding() {
      database.command("opencypher", "CREATE (n:DynamicLabelTest {name: 'test'})");

      final ResultSet rs = database.query("opencypher",
          "WITH 'DynamicLabelTest' AS label MATCH (n:$(label)) RETURN labels(n) AS result");
      assertThat(rs.hasNext()).isTrue();
      final Result r = rs.next();
      final List<String> labels = r.getProperty("result");
      assertThat(labels).containsExactly("DynamicLabelTest");
      assertThat(rs.hasNext()).isFalse();
    }

    // Issue #3923: dynamic label expression resolved from a query parameter matches nodes by that label
    @Test
    void dynamicLabelMatchingFromParameter() {
      database.command("opencypher", "CREATE (n:DynamicLabelTest {name: 'test'})");

      final ResultSet rs = database.query("opencypher",
          "MATCH (n:$($label)) RETURN labels(n) AS result",
          Map.of("label", "DynamicLabelTest"));
      assertThat(rs.hasNext()).isTrue();
      final Result r = rs.next();
      final List<String> labels = r.getProperty("result");
      assertThat(labels).containsExactly("DynamicLabelTest");
      assertThat(rs.hasNext()).isFalse();
    }

    // Issue #3923: dynamic label that does not exist in the schema yields no rows
    @Test
    void dynamicLabelMatchingNonExistingLabelReturnsNothing() {
      database.command("opencypher", "CREATE (n:DynamicLabelTest {name: 'test'})");

      final ResultSet rs = database.query("opencypher",
          "WITH 'DoesNotExist' AS label MATCH (n:$(label)) RETURN n");
      assertThat(rs.hasNext()).isFalse();
    }

    // Issue #3923: static label combined with dynamic label requires both labels to match
    @Test
    void dynamicLabelMatchingCombinedWithStaticLabel() {
      database.getSchema().createVertexType("A");
      database.getSchema().createVertexType("B").addSuperType("A");
      database.command("opencypher", "CREATE (n:B {name: 'ab'})");
      database.command("opencypher", "CREATE (n:A {name: 'aOnly'})");

      // Requires ALL labels (static + dynamic) to match: only the B node should match
      final ResultSet rs = database.query("opencypher",
          "WITH 'B' AS label MATCH (n:A:$(label)) RETURN n.name AS name");
      assertThat(rs.hasNext()).isTrue();
      assertThat(rs.next().<String>getProperty("name")).isEqualTo("ab");
      assertThat(rs.hasNext()).isFalse();
    }
  }

  /** See issue #4105 */
  @Nested
  class LabelUnionRegression {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/issue-4105-label-union");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.transaction(() -> database.command("opencypher",
          "CREATE (:Person {name:'Alice'}), (:Company {name:'TechCorp'})"));
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Issue #4105: MATCH (n:A|B) matches nodes with either label
    @Test
    void labelUnionMatchesEither() {
      final ResultSet rs = database.query("opencypher",
          "MATCH (n:Person|Company) RETURN n.name AS name ORDER BY name");
      final List<String> names = new ArrayList<>();
      while (rs.hasNext()) {
        final Result r = rs.next();
        names.add(r.<String>getProperty("name"));
      }
      assertThat(names).containsExactly("Alice", "TechCorp");
    }

    // Issue #4105: equivalent WHERE n:A OR n:B form also matches both labels
    @Test
    void labelUnionWhereControlAlsoWorks() {
      final ResultSet rs = database.query("opencypher",
          "MATCH (n) WHERE n:Person OR n:Company RETURN n.name AS name ORDER BY name");
      final List<String> names = new ArrayList<>();
      while (rs.hasNext()) {
        final Result r = rs.next();
        names.add(r.<String>getProperty("name"));
      }
      assertThat(names).containsExactly("Alice", "TechCorp");
    }
  }

  /**
   * Regression test for issue #6338: a label disjunction {@code (y:A|B)} written on a node a relationship expands
   * <b>into</b> matched nothing, while the same disjunction on the pattern anchor matched. The anchor is served by
   * {@code MatchNodeStep}, which has always had a disjunction branch; the expanded endpoint was filtered by
   * {@code MatchRelationshipStep}, which ANDed the alternatives.
   * <p>
   * Covers the disjunction in each position of a chain - anchor, intermediate and final - because only the anchor was
   * exercised before, plus the two neighbouring shapes that must not change: a conjunction still requires every label,
   * and an alternative naming a type the schema does not have is simply an alternative that matches nothing rather
   * than a filter that rejects every row.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class LabelDisjunctionOnExpandedNode {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher-label-disjunction-expanded-6338");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Post {k:'p1'})");
        database.command("opencypher", "CREATE (:Topic {k:'t1'})");
        database.command("opencypher", "CREATE (:Author {k:'a1'})");
        database.command("opencypher", "MATCH (p:Post {k:'p1'}), (t:Topic {k:'t1'}) CREATE (p)-[:TAGGED]->(t)");
        database.command("opencypher", "MATCH (t:Topic {k:'t1'}) CREATE (t)-[:OTHER]->(t)");
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #6338
    @Test
    void disjunctionOnTheAnchorMatchesEitherLabel() {
      assertThat(keys("MATCH (y:Author|Topic) RETURN y.k AS k ORDER BY k")).containsExactly("a1", "t1");
    }

    // Regression: #6338
    @Test
    void disjunctionOnTheFinalNodeOfAHopMatchesEitherLabel() {
      assertThat(keys("MATCH (p:Post)-[:TAGGED]->(y:Author|Topic) RETURN y.k AS k")).containsExactly("t1");
    }

    // Regression: #6338
    @Test
    void disjunctionOnAnIntermediateNodeOfAChainMatchesEitherLabel() {
      assertThat(keys("MATCH (p:Post)-[:TAGGED]->(y:Author|Topic)-[:OTHER]->(z:Topic) RETURN y.k AS k"))
          .containsExactly("t1");
    }

    // Regression: #6338
    @Test
    void singleLabelAndBareNodeStillBehaveTheSameOnThatPosition() {
      assertThat(keys("MATCH (p:Post)-[:TAGGED]->(y)-[:OTHER]->(z:Topic) RETURN y.k AS k")).containsExactly("t1");
      assertThat(keys("MATCH (p:Post)-[:TAGGED]->(y:Topic)-[:OTHER]->(z:Topic) RETURN y.k AS k")).containsExactly("t1");
    }

    // Regression: #6338
    @Test
    void anAlternativeTheSchemaDoesNotHaveDoesNotRejectTheOthers() {
      assertThat(keys("MATCH (p:Post)-[:TAGGED]->(y:NoSuchLabel|Topic) RETURN y.k AS k")).containsExactly("t1");
    }

    // Regression: #6338
    @Test
    void aConjunctionOnTheExpandedNodeStillRequiresEveryLabel() {
      assertThat(keys("MATCH (p:Post)-[:TAGGED]->(y:Author:Topic) RETURN y.k AS k")).isEmpty();
    }

    // Regression: #6338
    @Test
    void disjunctionOnAVariableLengthTargetMatchesEitherLabel() {
      assertThat(keys("MATCH (p:Post)-[:TAGGED*1..2]->(y:Author|Topic) RETURN y.k AS k")).containsExactly("t1");
    }

    // Regression: #6338
    @Test
    void disjunctionInAPatternComprehensionMatchesEitherLabel() {
      // A node pattern in expression position was built with the disjunction flag hardcoded to false, so (y:A|B)
      // reached the executor indistinguishable from (y:A:B) and the comprehension came back empty.
      assertThat(listKeys("MATCH (p:Post) RETURN [(p)-->(y:Author|Topic) | y.k] AS l")).containsExactly("t1");
      assertThat(listKeys("MATCH (p:Post) RETURN [(p)-->(y:Topic) | y.k] AS l")).containsExactly("t1");
      assertThat(listKeys("MATCH (p:Post) RETURN [(p)-->(y:Author:Topic) | y.k] AS l")).isEmpty();
    }

    // Regression: #6338
    @Test
    void disjunctionInAFunctionStyleExistsMatchesEitherLabel() {
      // The block form EXISTS { } takes the subquery path and always answered this correctly; the function form is
      // evaluated by PatternPredicateExpression, which ANDed the alternatives. Two spellings, one meaning.
      assertThat(keys("MATCH (a:Post) WHERE exists((a)-->(:Author|Topic)) RETURN a.k AS k")).containsExactly("p1");
      assertThat(keys("MATCH (a:Post) WHERE EXISTS { (a)-->(:Author|Topic) } RETURN a.k AS k")).containsExactly("p1");
      assertThat(keys("MATCH (a:Post) WHERE exists((a)-->(:Author:Topic)) RETURN a.k AS k")).isEmpty();
    }

    // Regression: #6338
    @Test
    void aLabelExpressionIsRefusedByTheClausesThatWrite() {
      // A disjunction says which labels a node MAY have, which only a read can answer. Neo4j refuses it in CREATE and
      // MERGE; ArcadeDB used to accept it and give it conjunction meaning, so MERGE missed the existing :Topic node
      // and created a second one under an invented Author~Topic type.
      assertThatThrownBy(() -> database.command("opencypher", "CREATE (n:Author|Topic {k:'new'})"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("Label expressions are not allowed in CREATE");
      assertThatThrownBy(() -> database.command("opencypher", "MERGE (n:Author|Topic {k:'t1'})"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("Label expressions are not allowed in MERGE");

      // Nothing was written by either attempt, and a conjunction is still accepted where it means something.
      assertThat(keys("MATCH (y {k:'t1'}) RETURN labels(y)[0] AS k")).containsExactly("Topic");
      database.command("opencypher", "CREATE (:Author:Topic {k:'both'})");
      assertThat(keys("MATCH (y:Author:Topic) RETURN y.k AS k")).containsExactly("both");
    }

    // Regression: #6338
    @Test
    void anAlternativeWhoseLabelIsOnlyKnownAtRuntimeIsRefusedToo() {
      // The refusal keys on the disjunction itself, not on how many labels came back with it: a dynamic $(expression)
      // alternative is collected separately from the static ones, so this shape carries a single static label and
      // would have slipped past a count-based guard - while being the one where a write acting on "A or B" is least
      // defensible, the second label not even being known until the query runs.
      assertThatThrownBy(() -> database.command("opencypher", "CREATE (n:Author|$('Topic') {k:'dyn'})"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("Label expressions are not allowed in CREATE");
      assertThat(keys("MATCH (y {k:'dyn'}) RETURN y.k AS k")).isEmpty();
    }

    @SuppressWarnings("unchecked")
    private List<String> listKeys(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return (List<String>) rs.next().getProperty("l");
      }
    }

    private List<String> keys(final String query) {
      final List<String> keys = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          keys.add(row.getProperty("k"));
        }
      }
      return keys;
    }
  }
}
