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
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Variable scope of subqueries: what a {@code CALL}, {@code EXISTS}, {@code COUNT} or {@code COLLECT} body, a pattern predicate or
 * a comprehension sees of the enclosing query, and what a scope clause or an importing {@code WITH} carries into it.
 */
class CypherSubqueryVariableScopeTest {
  // Regression: #14315
  /**
   * Issue #14315: a variable imported into a {@code CALL} subquery by a scope clause is global to the scope of the body, so a
   * {@code WITH} of the body that does not list it leaves it readable (the Neo4j manual, {@code clauses/with.adoc}); the outer
   * variables of an {@code EXISTS { }}, {@code COUNT { }} or {@code COLLECT { }} body are the same. ArcadeDB dropped the name with
   * {@code UndefinedVariable}, and where the dropped name anchored a later {@code MATCH} it answered wrong rows without an error: the
   * pattern matched the name over the whole graph. Every expected answer is the one Neo4j 5.26.34 and 2025.10.1 gave.
   */
  @Nested
  class ImportedVariables extends TestHelper {
    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (a:P {id: 1})-[:R]->(b:P {id: 2}), (a)-[:R]->(c:P {id: 3}), (d:P {id: 4})"));
    }

    @Test
    void theManualsExampleReadsTheImportAfterTheWith() {
      assertThat(rows("WITH 11 AS x CALL (x) { UNWIND [2, 3] AS y WITH y RETURN x*y AS a } RETURN x, a ORDER BY a", "x", "a"))
          .containsExactly("11|22", "11|33");
    }

    @Test
    void everyImportedNameSurvivesTheWith() {
      assertThat(rows("WITH 1 AS g, 10 AS h CALL (g, h) { UNWIND [1, 2] AS y WITH y RETURN y + g + h AS r } RETURN r ORDER BY r", "r"))
          .containsExactly("12", "13");
      assertThat(rows("WITH 1 AS g CALL (g) { UNWIND [1, 2] AS y WITH y AS z WITH z RETURN z + g AS r } RETURN r ORDER BY r", "r"))
          .containsExactly("2", "3");
      assertThat(rows("WITH 1 AS g, 2 AS h CALL (*) { UNWIND [1] AS y WITH y RETURN y + g + h AS r } RETURN r", "r")).containsExactly("4");
    }

    @Test
    void anAggregatingWithOverNoRowsStillSeesTheImport() {
      assertThat(rows("WITH 1 AS g CALL (g) { UNWIND [1, 2] AS y WITH count(*) AS c RETURN c + g AS r } RETURN r", "r")).containsExactly("3");
      assertThat(rows("WITH 1 AS g CALL (g) { MATCH (n:NoSuchLabel) WITH count(*) AS c RETURN c + g AS r } RETURN r", "r"))
          .containsExactly("1");
      assertThat(rows("WITH 1 AS g CALL (g) { UNWIND [1, 2] AS y WITH y, count(*) AS c RETURN y + c + g AS r } RETURN r ORDER BY r", "r"))
          .containsExactly("3", "4");
    }

    @Test
    void theWhereOrderByAndPagingOfTheWithReadTheImport() {
      assertThat(rows("WITH 1 AS g CALL (g) { UNWIND [1, 2, 3] AS y WITH count(*) AS c WHERE c > g RETURN c } RETURN c", "c"))
          .containsExactly("3");
      assertThat(rows("WITH 5 AS g CALL (g) { UNWIND [1, 2, 3] AS y WITH count(*) AS c WHERE c > g RETURN c } RETURN c", "c")).isEmpty();
      assertThat(rows("WITH 100 AS g CALL (g) { UNWIND [3, 1, 2] AS y WITH y ORDER BY y + g DESC RETURN y } RETURN y", "y"))
          .containsExactly("3", "2", "1");
      assertThat(rows("WITH 1 AS g CALL (g) { UNWIND [1, 2, 3] AS y WITH y ORDER BY y DESC LIMIT 2 RETURN y + g AS r } RETURN r ORDER BY r",
          "r")).containsExactly("3", "4");
      assertThat(rows("WITH 1 AS g CALL (g) { UNWIND [1, 2] AS y WITH DISTINCT y RETURN y + g AS r } RETURN r ORDER BY r", "r"))
          .containsExactly("2", "3");
    }

    @Test
    void everyBranchOfAUnionAndANestedSubqueryKeepsTheImport() {
      assertThat(rows("WITH 1 AS g CALL (g) { UNWIND [1] AS y WITH y RETURN y + g AS r UNION UNWIND [5] AS y WITH y RETURN y + g AS r } "
          + "RETURN r ORDER BY r", "r")).containsExactly("2", "6");
      assertThat(rows("WITH 1 AS g CALL (g) { UNWIND [1] AS y WITH y CALL { WITH y RETURN y * 10 AS t } RETURN t + g AS r } RETURN r", "r"))
          .containsExactly("11");
      assertThat(rows("WITH 1 AS g CALL (g) { UNWIND [1] AS y WITH y CALL (y) { WITH y * 10 AS t RETURN t } RETURN t + g AS r } RETURN r",
          "r")).containsExactly("11");
    }

    @Test
    void theOuterVariablesOfAnExpressionSubqueryAreGlobalToItsBody() {
      assertThat(rows("WITH 1 AS g RETURN COLLECT { WITH g AS h UNWIND [1, 2] AS x WITH x RETURN x + g } AS v", "v"))
          .containsExactly("[2, 3]");
      assertThat(rows("WITH 1 AS g RETURN COUNT { UNWIND [1, 2, 3] AS x WITH x WITH x RETURN x + g } AS c", "c")).containsExactly("3");
      assertThat(rows("WITH 1 AS g RETURN EXISTS { UNWIND [1] AS x WITH x WITH x AS z WHERE z + g > 1 RETURN z } AS e", "e"))
          .containsExactly("true");
      assertThat(rows("WITH 5 AS g RETURN EXISTS { UNWIND [1] AS x WITH x WITH x AS z WHERE z + g < 1 RETURN z } AS e", "e"))
          .containsExactly("false");
    }

    @Test
    void aDroppedNameThatAnchorsAMatchStaysBoundToTheOuterValue() {
      // before the fix `a` was matched over every P after the WITH: each of the 4 outer rows answered the 2 neighbours of the one P
      // that has edges
      assertThat(rows("MATCH (a:P {id: 1}) CALL (a) { WITH 1 AS k MATCH (a)-[:R]->(q) RETURN q.id AS qid } RETURN qid ORDER BY qid", "qid"))
          .containsExactly("2", "3");
      assertThat(rows("MATCH (a:P) CALL (a) { WITH 1 AS k MATCH (a)-[:R]->(q) RETURN a.id AS aid, count(q) AS c } RETURN aid, c ORDER BY aid",
          "aid", "c")).containsExactly("1|2");
      assertThat(rows("MATCH (a:P) WHERE EXISTS { WITH 1 AS k MATCH (a)-[:R]->(q) RETURN q } RETURN a.id AS i ORDER BY i", "i"))
          .containsExactly("1");
      assertThat(rows("MATCH (a:P) WHERE COUNT { WITH 1 AS k MATCH (a)-[:R]->(q) RETURN q } = 2 RETURN a.id AS i ORDER BY i", "i"))
          .containsExactly("1");
      assertThat(rows("MATCH (a:P) WHERE NOT EXISTS { WITH 1 AS k MATCH (a)-[:R]->(q) RETURN q } RETURN a.id AS i ORDER BY i", "i"))
          .containsExactly("2", "3", "4");
      assertThat(rows("MATCH (a:P {id: 1}) RETURN COLLECT { WITH 1 AS k MATCH (a)-[:R]->(q) RETURN q.id ORDER BY q.id } AS ids", "ids"))
          .containsExactly("[2, 3]");
    }

    @Test
    void aWriteAfterTheWithReachesTheImportedNode() {
      database.transaction(() -> database.command("opencypher",
          "MATCH (a:P {id: 4}) CALL (a) { WITH 5 AS v SET a.score = v RETURN a.id AS i } RETURN i").close());
      assertThat(rows("MATCH (a:P) WHERE a.score IS NOT NULL RETURN a.id AS i, a.score AS s", "i", "s")).containsExactly("4|5");
    }

    @Test
    void aWriteAfterTheWithDoesNotReachTheWholeGraph() {
      // before the fix the WITH dropped `a` and the MATCH (a) after it bound every node: the DETACH DELETE removed all 5 nodes, the SET
      // flagged all 5, the DELETE r removed both relationships
      database.transaction(() -> database.command("opencypher",
          "CREATE (:A {id: 1})-[:R]->(:B {id: 2}), (:A {id: 3})-[:R]->(:B {id: 4}), (:A {id: 5})").close());

      database.transaction(() -> database.command("opencypher",
          "MATCH (a:A {id: 1}) CALL (a) { WITH 1 AS z MATCH (a) SET a.flag = true }").close());
      assertThat(rows("MATCH (n) WHERE n.flag = true RETURN n.id AS i", "i")).containsExactly("1");

      database.transaction(() -> database.command("opencypher",
          "MATCH (a:A {id: 5}) CALL (a) { WITH 1 AS z MATCH (a)-[r]->() DELETE r }").close());
      assertThat(rows("MATCH (:A)-[r:R]->(:B) RETURN count(r) AS c", "c")).containsExactly("2");

      database.transaction(() -> database.command("opencypher",
          "MATCH (a:A {id: 5}) CALL (a) { WITH 1 AS z MATCH (a) DETACH DELETE a }").close());
      assertThat(rows("MATCH (n) WHERE n:A OR n:B RETURN n.id AS i ORDER BY i", "i")).containsExactly("1", "2", "3", "4");
      assertThat(rows("MATCH (n:P) RETURN count(n) AS c", "c")).containsExactly("4");
    }

    @Test
    void theOptionalMatchCountShortcutKeepsTheImport() {
      // the single-hop and the chained OPTIONAL MATCH + count() shortcuts project the WITH themselves: they must give the import back
      // as the WITH step does, or `g` silently reads null
      assertThat(rows("MATCH (a:P {id: 1}) WITH a, 10 AS g CALL (a, g) { OPTIONAL MATCH (a)-[:R]->(q) WITH a, count(q) AS c "
          + "RETURN c + g AS r } RETURN r", "r")).containsExactly("12");
      assertThat(rows("MATCH (a:P {id: 1}) WITH a, 10 AS g CALL (a, g) { OPTIONAL MATCH (a)-[:R]->(m) OPTIONAL MATCH (t)-[:R]->(m) "
          + "WITH a, count(t) AS c RETURN c + g AS r } RETURN r", "r")).containsExactly("12");
      // and the name stays bound after it: the MATCH anchors at the outer `a`, not over every P
      assertThat(rows("MATCH (a:P) WITH a, 10 AS g CALL (a, g) { OPTIONAL MATCH (a)-[:R]->(q) WITH a AS b, count(q) AS c "
          + "MATCH (a)-[:R]->(n) RETURN g + c AS r, n.id AS nid } RETURN r, nid ORDER BY nid", "r", "nid")).containsExactly("12|2", "12|3");
    }

    @Test
    void aNameTheScopeClauseDoesNotImportStaysUndefined() {
      assertThatThrownBy(() -> rows("WITH 1 AS g, 2 AS h CALL (g) { UNWIND [1] AS y WITH y RETURN y + h AS r } RETURN r", "r"))
          .isInstanceOf(CommandSemanticException.class).hasMessageContaining("UndefinedVariable");
      assertThatThrownBy(() -> rows("WITH 1 AS g RETURN COLLECT { UNWIND [1, 2] AS y WITH y RETURN y + nothere } AS v", "v"))
          .isInstanceOf(CommandSemanticException.class).hasMessageContaining("UndefinedVariable");
    }

    @Test
    void anImportingWithOfTheOldStyleStillProjectsAwayWhatItDoesNotList() {
      // the importing WITH is a projection of its own: Neo4j refuses reading `g` after the second WITH, as ArcadeDB did
      assertThatThrownBy(() -> rows("WITH 1 AS g CALL { WITH g UNWIND [1, 2] AS y WITH y RETURN y + g AS r } RETURN r", "r"))
          .isInstanceOfAny(CommandSemanticException.class, CommandParsingException.class).hasMessageContaining("g");
    }

    @Test
    void anOldStyleBodyInsideAScopeClauseBodyDoesNotInheritWhatThatBodyKeeps() {
      // the scope clause keeps `g` across the WITHs of its own body, the old-style body inside it restores nothing: Neo4j refuses both
      assertThatThrownBy(() -> rows("WITH 1 AS g CALL (g) { CALL { WITH * WITH 2 AS y RETURN g AS z } RETURN z } RETURN z", "z"))
          .isInstanceOf(CommandSemanticException.class).hasMessageContaining("UndefinedVariable");
      assertThatThrownBy(() -> rows("WITH 1 AS g CALL (g) { CALL { WITH g WITH 2 AS y RETURN g AS z } RETURN z } RETURN z", "z"))
          .isInstanceOf(CommandSemanticException.class).hasMessageContaining("UndefinedVariable");
    }

    @Test
    void aScopeClauseBodyInsideAScopeClauseBodyKeepsItsOwnImport() {
      assertThat(rows("WITH 1 AS g CALL (g) { CALL (g) { WITH 2 AS y RETURN g AS z } RETURN z } RETURN z", "z")).containsExactly("1");
      assertThat(rows("WITH 1 AS g CALL (g) { CALL { WITH g WITH 2 AS y RETURN y AS z } RETURN z } RETURN z", "z")).containsExactly("2");
    }

    /** The rows of {@code query} as the {@code columns} joined with a bar. */
    private List<String> rows(final String query, final String... columns) {
      final List<String> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final List<String> cells = new ArrayList<>();
          for (final String column : columns) {
            final Object value = row.getProperty(column);
            cells.add(String.valueOf(value));
          }
          rows.add(String.join("|", cells));
        }
      }
      return rows;
    }
  }

  /**
   * The names a subquery body, a pattern predicate or a pattern comprehension writes, against the names the enclosing query binds.
   * Neo4j's answers are the expected ones.
   * <ul>
   * <li>#14179: a name the outer query binds as a node, a relationship, a variable-length relationship or a path, written as another
   * kind by an EXISTS / COUNT / COLLECT body, a pattern predicate or a comprehension, was accepted and answered as if it were fresh
   * (0, false, no row). Such a body sees the outer row, so Neo4j refuses it with a type mismatch.</li>
   * <li>#14180: a name a body declares for itself, in the WHERE of a MATCH, was taken by the optimizer for the variable a LATER
   * MATCH binds under the same name: the predicate was pushed onto the scan of that later variable.</li>
   * <li>#14194: a comprehension or a pattern predicate inside a {@code CALL { }} body was checked against the kind of an outer
   * variable the body does not import, and refused with {@code VariableTypeConflict}. A CALL body sees only what it imports.</li>
   * </ul>
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class OuterNamesInBodies extends TestHelper {
    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1})-[:R {w: 1}]->(:P {id: 2}), (:P {id: 3})"));
    }

    // Regression: #14179
    @Test
    void aNodeUsedAsARelationshipInsideABodyIsRefused() {
      refused("MATCH (n:P) WHERE EXISTS { MATCH ()-[n]->() } RETURN count(*) AS c");
      refused("MATCH (n:P) RETURN COUNT { MATCH ()-[n]->() } AS c");
      refused("MATCH (n:P) RETURN COLLECT { MATCH ()-[n]->() RETURN 1 } AS c");
    }

    // Regression: #14179
    @Test
    void aRelationshipUsedAsANodeInsideABodyIsRefused() {
      refused("MATCH (a:P)-[r:R]->(b:P) WHERE EXISTS { MATCH (r)-[:R]->() } RETURN count(*) AS c");
      refused("MATCH (a:P)-[r:R]->(b:P) RETURN COUNT { MATCH (r)-->() } AS c");
    }

    // Regression: #14179
    @Test
    void aPathUsedAsANodeOrARelationshipIsRefused() {
      refused("MATCH x = (a:P)-[:R]->(b:P) WHERE EXISTS { MATCH (x)-[:R]->() } RETURN count(*) AS c");
      refused("MATCH x = (a:P)-[:R]->(b:P) WHERE EXISTS { MATCH ()-[x]->() } RETURN count(*) AS c");
      refused("MATCH x = (a:P)-[:R]->(b:P) RETURN COUNT { MATCH (x)-->() } AS c");
      refused("MATCH x = (a:P)-[:R]->(b:P) WHERE ()-[x:R]->() RETURN count(*) AS c");
      refused("MATCH x = (a:P)-[:R]->(b:P) WHERE (x)-[:R]->() RETURN count(*) AS c");
      refused("MATCH x = (a:P)-[:R]->(b:P) RETURN [()-[x:R]->() | 1] AS c");
      refused("MATCH x = (a:P)-[:R]->(b:P) RETURN [(x)-[:R]->() | 1] AS c");
    }

    // Regression: #14179
    @Test
    void aVariableLengthRelationshipUsedAsANodeInsideABodyIsRefused() {
      refused("MATCH (a:P)-[x:R*1..2]->(b:P) WHERE EXISTS { MATCH (x)-[:R]->() } RETURN count(*) AS c");
      refused("MATCH (a:P)-[x:R*1..2]->(b:P) RETURN COUNT { MATCH (x)-->() } AS c");
    }

    // Regression: #14179
    @Test
    void theSameKindStillCorrelates() {
      assertThat(count("MATCH (n:P) WHERE EXISTS { MATCH (n)-[:R]->() } RETURN count(*) AS c")).isEqualTo(1L);
      assertThat(count("MATCH (a:P)-[r:R]->(b:P) WHERE EXISTS { MATCH ()-[r]->() } RETURN count(*) AS c")).isEqualTo(1L);
      assertThat(count("MATCH (a:P)-[r:R]->(b:P) RETURN COUNT { MATCH ()-[r]->() } AS c")).isEqualTo(1L);
      // a name the body declares and the outer query does not bind is the body's own
      assertThat(count("MATCH (n:P) WHERE EXISTS { MATCH ()-[m]->() } RETURN count(*) AS c")).isEqualTo(3L);
      // a CALL { } body imports nothing it does not name: reusing an outer name there declares a new variable
      assertThat(count("MATCH (n:P) CALL { MATCH ()-[n]->() RETURN count(*) AS k } RETURN sum(k) AS c")).isEqualTo(3L);
    }

    // Regression: #14179
    @Test
    void aBodyInsideALocalBindingSeesTheKindOfThatBinding() {
      // the iterator shadows the outer value of the same name
      assertThat(count("MATCH (n:P) WITH n, 1 AS x WITH [x IN [n] | EXISTS { WITH x MATCH (x)-[:R]->() RETURN 1 AS one }] AS flags "
          + "UNWIND flags AS f WITH f WHERE f RETURN count(*) AS c")).isEqualTo(1L);
      assertThat(count("WITH 1 AS x MATCH (n:P) WHERE any(x IN [n] WHERE EXISTS { WITH x MATCH (x)-[:R]->() RETURN 1 AS one }) "
          + "RETURN count(*) AS c")).isEqualTo(1L);
      // inside its own inline predicate a variable-length relationship is one relationship
      assertThat(count("MATCH ()-[r:R* WHERE EXISTS { WITH r MATCH ()-[r]->() RETURN 1 AS one }]->() WITH 1 AS k RETURN count(*) AS c"))
          .isEqualTo(1L);
    }

    // Regression: #14180
    @Test
    void aBodyNameIsNotTheVariableOfALaterMatch() {
      assertThat(count("MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() } MATCH (x:P) RETURN count(*) AS c")).isEqualTo(9L);
      assertThat(count("MATCH (a:P) WHERE EXISTS { MATCH ()-[x]->() } MATCH (x:P) RETURN count(*) AS c")).isEqualTo(9L);
      assertThat(count("MATCH (a:P) WHERE NOT EXISTS { MATCH (x)-[:R]->() } MATCH (x:P) RETURN count(*) AS c")).isEqualTo(0L);
      assertThat(count("MATCH (a:P) WHERE COUNT { MATCH (x)-[:R]->() } > 0 MATCH (x:P) RETURN count(*) AS c")).isEqualTo(9L);
      assertThat(count("MATCH (a:P) WHERE size(COLLECT { MATCH (x)-[:R]->() RETURN 1 }) > 0 MATCH (x:P) RETURN count(*) AS c"))
          .isEqualTo(9L);
      assertThat(count("MATCH (a:P) WHERE size([(x)-[:R]->() | 1]) > 0 MATCH (x:P) RETURN count(*) AS c")).isEqualTo(9L);
      assertThat(count("MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() WHERE x.id = 1 } MATCH (x:P) RETURN count(*) AS c")).isEqualTo(9L);
      assertThat(count("MATCH (a:P) WHERE EXISTS { (x)-[:R]->() } MATCH (x:P) RETURN count(*) AS c")).isEqualTo(9L);
      assertThat(count("MATCH (a:P) WHERE EXISTS { MATCH (q) WHERE EXISTS { MATCH (x)-[:R]->() } } MATCH (x:P) RETURN count(*) AS c"))
          .isEqualTo(9L);
      assertThat(count("MATCH (a:P) WHERE a.id > 0 AND EXISTS { MATCH (x)-[:R]->() } MATCH (x:P) RETURN count(*) AS c")).isEqualTo(9L);
      assertThat(count("MATCH (a:P WHERE EXISTS { MATCH (x)-[:R]->() }) MATCH (x:P) RETURN count(*) AS c")).isEqualTo(9L);
    }

    // Regression: #14180
    @Test
    void aBodyWhoseReadsCannotBeListedIsNotMovedEither() {
      // RETURN *, WITH * and CALL { } leave the names a body reads unknown, so it must not be decided after the later MATCH
      assertThat(count("MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() RETURN * } MATCH (x:P) RETURN count(*) AS c")).isEqualTo(9L);
      assertThat(count("MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() WITH * RETURN 1 AS one } MATCH (x:P) RETURN count(*) AS c"))
          .isEqualTo(9L);
      assertThat(count("MATCH (a:P) WHERE COUNT { MATCH (x)-[:R]->() RETURN * } > 0 MATCH (x:P) RETURN count(*) AS c")).isEqualTo(9L);
      assertThat(count(
          "MATCH (a:P) WHERE a.id > 0 AND EXISTS { MATCH (x)-[:R]->() CALL { RETURN 1 AS one } RETURN one } MATCH (x:P) RETURN count(*) AS c"))
          .isEqualTo(9L);
      assertThat(count(
          "MATCH (a:P) WHERE size([(x)-[:R]->() WHERE EXISTS { MATCH (x) RETURN * } | 1]) > 0 MATCH (x:P) RETURN count(*) AS c"))
          .isEqualTo(9L);
      assertThat(count("MATCH (a:P)-[:R]->(b:P) WHERE EXISTS { MATCH (x)-[:R]->() RETURN * } MATCH (x:P) RETURN count(*) AS c"))
          .isEqualTo(3L);
      assertThat(count("MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() RETURN * } MATCH (a)-[:R]->(x:P) RETURN count(*) AS c"))
          .isEqualTo(1L);
    }

    // Regression: #14180
    @Test
    void aBodyNameInAnInlinePropertyMapIsNotTheVariableOfALaterMatch() {
      // the optimizer pools an inline property map with the WHERE predicates: only the P with id 1 matches a, for each of the 3 x
      assertThat(count("MATCH (a:P {id: COUNT { MATCH (x)-[:R]->() }}) MATCH (x:P) RETURN count(*) AS c")).isEqualTo(3L);
      assertThat(count("MATCH (a:P {id: size([(x)-[:R]->() | 1])}) MATCH (x:P) RETURN count(*) AS c")).isEqualTo(3L);
    }

    // Regression: #14180
    @Test
    void aNameBoundBeforeTheBodyIsStillTheOuterVariable() {
      // here the body correlates with x: only x = 1 has an outgoing R, for each of the 3 a
      assertThat(count("MATCH (x:P) MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() } RETURN count(*) AS c")).isEqualTo(3L);
      // and the conjunct of the later clause that reads x is still decided on x
      assertThat(count("MATCH (a:P) MATCH (x:P) WHERE EXISTS { MATCH (x)-[:R]->() } RETURN count(*) AS c")).isEqualTo(3L);
    }

    // Regression: #14194
    @Test
    void aPatternComprehensionOfACallBodyMayUseAnOuterNodeNameAsARelationship() {
      assertThat(countInTransaction("MATCH (x:P) CALL { MATCH (a:P) RETURN [()-[x:R]->() | 1] AS m } RETURN count(*) AS c")).isEqualTo(9);
      assertThat(countInTransaction("MATCH (x:P) CALL () { MATCH (a:P) RETURN [()-[x:R]->() | 1] AS m } RETURN count(*) AS c")).isEqualTo(9);
    }

    // Regression: #14194
    @Test
    void aPatternPredicateOfACallBodyMayUseAnOuterNodeNameAsARelationship() {
      assertThat(countInTransaction("MATCH (x:P) CALL { MATCH (a:P) WHERE size([()-[x:R]->() | 1]) > 0 RETURN count(*) AS m } RETURN count(*) AS c"))
          .isEqualTo(3);
    }

    // Regression: #14194
    @Test
    void aPatternComprehensionOfACallBodyMayUseAnOuterRelationshipNameAsANode() {
      assertThat(countInTransaction("MATCH ()-[x:R]->() CALL { MATCH (a:P) RETURN [(x)-[:R]->() | 1] AS m } RETURN count(*) AS c")).isEqualTo(3);
    }

    // Regression: #14194
    @Test
    void aUnionBodyDecidesPerBranchWhichNamesItImports() {
      // neither branch imports x
      assertThat(countInTransaction("MATCH (x:P) CALL { MATCH (a:P) RETURN [()-[x:R]->() | 1] AS m UNION ALL MATCH (a:P) RETURN [()-[x:R]->() | 1] AS m }"
          + " RETURN count(*) AS c")).isEqualTo(18);
      // the second branch imports x, so its comprehension is held to the kind x has outside
      assertThatThrownBy(() -> countInTransaction("MATCH (x:P) CALL { MATCH (a:P) RETURN [()-[x:R]->() | 1] AS m UNION ALL WITH x MATCH (a:P) "
          + "RETURN [()-[x:R]->() | 1] AS m } RETURN count(*) AS c")).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("VariableTypeConflict");
    }

    // Regression: #14194
    @Test
    void aNameTheCallBodyImportsKeepsItsKind() {
      for (final String query : new String[] {
          "MATCH (x:P) CALL (x) { MATCH (a:P) RETURN [()-[x:R]->() | 1] AS m } RETURN count(*) AS c",
          "MATCH (x:P) CALL (*) { MATCH (a:P) RETURN [()-[x:R]->() | 1] AS m } RETURN count(*) AS c",
          "MATCH (x:P) CALL { WITH x MATCH (a:P) RETURN [()-[x:R]->() | 1] AS m } RETURN count(*) AS c",
          "MATCH ()-[x:R]->() CALL (x) { MATCH (a:P) RETURN [(x)-[:R]->() | 1] AS m } RETURN count(*) AS c" })
        assertThatThrownBy(() -> countInTransaction(query)).as(query).isInstanceOf(CommandParsingException.class)
            .hasMessageContaining("VariableTypeConflict");
    }

    // Regression: #14194
    @Test
    void aCallBodyInsideACallBodyImportsOnlyWhatItNames() {
      // the inner body imports nothing, whatever the outer one imports or declares
      assertThat(countInTransaction("MATCH (x:P) CALL (x) { CALL { MATCH (a:P) RETURN [()-[x:R]->() | 1] AS m } RETURN m } RETURN count(*) AS c"))
          .isEqualTo(9);
      assertThat(countInTransaction("MATCH (x:P) CALL { CALL { MATCH (a:P) RETURN [()-[x:R]->() | 1] AS m } RETURN m } RETURN count(*) AS c"))
          .isEqualTo(9);
      assertThat(countInTransaction("MATCH (n:P) CALL { MATCH (x:P) CALL { MATCH (a:P) RETURN [()-[x:R]->() | 1] AS m } RETURN m } "
          + "RETURN count(*) AS c")).isEqualTo(27);
      // a name the inner body imports from the outer one keeps its kind
      assertThatThrownBy(() -> countInTransaction("MATCH (x:P) CALL (x) { CALL (x) { MATCH (a:P) RETURN [()-[x:R]->() | 1] AS m } RETURN m } "
          + "RETURN count(*) AS c")).isInstanceOf(CommandParsingException.class).hasMessageContaining("VariableTypeConflict");
    }

    // Regression: #14194
    @Test
    void theSubqueryExpressionsStillSeeTheWholeOuterRow() {
      for (final String query : new String[] {
          "MATCH (x:P) WHERE EXISTS { MATCH (a:P) WHERE size([()-[x:R]->() | 1]) > 0 } RETURN count(*) AS c",
          "MATCH (x:P) RETURN COUNT { MATCH (a:P) WHERE size([()-[x:R]->() | 1]) > 0 } AS c" })
        assertThatThrownBy(() -> countInTransaction(query)).as(query).isInstanceOf(CommandParsingException.class)
            .hasMessageContaining("VariableTypeConflict");
    }

    // Regression: #14194
    @Test
    void aSameKindReuseAndAPathNameStayValid() {
      assertThat(countInTransaction("MATCH (x:P) CALL { MATCH (a:P) WHERE EXISTS { MATCH ()-[x]->() } RETURN count(*) AS m } RETURN count(*) AS c"))
          .isEqualTo(3);
      assertThat(countInTransaction("MATCH x = (:P) CALL { MATCH (a:P) RETURN [(x)-[:R]->() | 1] AS m } RETURN count(*) AS c")).isEqualTo(9);
      assertThat(countInTransaction("MATCH (x:P) CALL (x) { MATCH (a:P) RETURN [(x)-[:R]->() | 1] AS m } RETURN count(*) AS c")).isEqualTo(9);
    }

    private void refused(final String query) {
      assertThatThrownBy(() -> count(query)).isInstanceOf(CommandParsingException.class).hasMessageContaining("VariableTypeConflict");
    }

    private long count(final String query) {
      try (final ResultSet rs = database.query("opencypher", query, Map.of())) {
        final Object value = rs.next().getProperty("c");
        return value instanceof Number number ? number.longValue() : -1L;
      }
    }

    private long countInTransaction(final String query) {
      final long[] count = new long[1];
      database.transaction(() -> {
        try (final ResultSet resultSet = database.command("opencypher", query)) {
          count[0] = ((Number) resultSet.next().getProperty("c")).longValue();
        }
      });
      return count[0];
    }
  }

  // Regression: #14991
  /**
   * Issue #14991: in a {@code CALL { ... UNION ... }} with implicit scope each branch imports outer variables through its own
   * importing {@code WITH}. The imports of all the branches were merged and every branch was seeded with them, so a branch
   * without an importing {@code WITH} still had the outer {@code n} bound and its {@code MATCH (n:U)} matched only that node.
   * Expected values are what Neo4j 5.26 answers.
   */
  @Nested
  class UnionBranchImports extends TestHelper {
    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher", "CREATE (:U {id: 1}), (:U {id: 2}), (:U {id: 3})").close());
    }

    @Test
    void branchWithoutImportingWithSeesAFreshVariable() {
      final Map<Long, List<Long>> rows = collectPerRow(
          "MATCH (n:U) CALL { WITH n RETURN 0 AS o UNION ALL MATCH (n:U) RETURN n.id AS o } RETURN n.id AS id, collect(o) AS os");
      assertThat(rows).hasSize(3);
      for (final List<Long> os : rows.values())
        assertThat(os).containsExactlyInAnyOrder(0L, 1L, 2L, 3L);
    }

    @Test
    void importingBranchSecond() {
      final Map<Long, List<Long>> rows = collectPerRow(
          "MATCH (n:U) CALL { MATCH (n:U) RETURN n.id AS o UNION ALL WITH n RETURN 0 AS o } RETURN n.id AS id, collect(o) AS os");
      assertThat(rows).hasSize(3);
      for (final List<Long> os : rows.values())
        assertThat(os).containsExactlyInAnyOrder(1L, 2L, 3L, 0L);
    }

    @Test
    void importingWithStarInOneBranchOnly() {
      final Map<Long, List<Long>> rows = collectPerRow(
          "MATCH (n:U) CALL { WITH * RETURN 0 AS o UNION ALL MATCH (n:U) RETURN n.id AS o } RETURN n.id AS id, collect(o) AS os");
      assertThat(rows).hasSize(3);
      for (final List<Long> os : rows.values())
        assertThat(os).containsExactlyInAnyOrder(0L, 1L, 2L, 3L);
    }

    @Test
    void distinctUnion() {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (n:U) CALL { WITH n RETURN 0 AS o UNION MATCH (n:U) RETURN n.id AS o } RETURN count(*) AS c")) {
        assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(12L);
      }
    }

    @Test
    void eachOfThreeBranchesSeesItsOwnImports() {
      final Map<Long, List<Long>> rows = collectPerRow("MATCH (n:U) CALL { WITH n RETURN n.id AS o "
          + "UNION ALL MATCH (n:U) RETURN n.id * 10 AS o UNION ALL WITH * RETURN n.id * 100 AS o } RETURN n.id AS id, collect(o) AS os");
      assertThat(rows.get(1L)).containsExactlyInAnyOrder(1L, 10L, 20L, 30L, 100L);
      assertThat(rows.get(2L)).containsExactlyInAnyOrder(2L, 10L, 20L, 30L, 200L);
      assertThat(rows.get(3L)).containsExactlyInAnyOrder(3L, 10L, 20L, 30L, 300L);
    }

    @Test
    void importedBranchStillCorrelated() {
      final Map<Long, List<Long>> rows = collectPerRow("MATCH (n:U) CALL { WITH n MATCH (m:U) WHERE m.id > n.id RETURN m.id AS o "
          + "UNION ALL MATCH (n:U) WHERE n.id < 3 RETURN n.id AS o } RETURN n.id AS id, collect(o) AS os");
      assertThat(rows.get(1L)).containsExactlyInAnyOrder(2L, 3L, 1L, 2L);
      assertThat(rows.get(2L)).containsExactlyInAnyOrder(3L, 1L, 2L);
      assertThat(rows.get(3L)).containsExactlyInAnyOrder(1L, 2L);
    }

    @Test
    void nestedCallUnionInsideABranch() {
      final Map<Long, List<Long>> rows = collectPerRow("MATCH (n:U) CALL { WITH n RETURN 0 AS o UNION ALL MATCH (n:U) "
          + "CALL { WITH n RETURN n.id * 10 AS p UNION ALL MATCH (n:U) WHERE n.id = 1 RETURN -1 AS p } RETURN p AS o } "
          + "RETURN n.id AS id, collect(o) AS os");
      assertThat(rows).hasSize(3);
      for (final List<Long> os : rows.values())
        assertThat(os).containsExactlyInAnyOrder(0L, 10L, 20L, 30L, -1L, -1L, -1L);
    }

    @Test
    void twoCallUnionsInARow() {
      final Map<Long, List<Long>> rows = collectPerRow("MATCH (n:U) CALL { WITH n RETURN n.id AS o UNION ALL MATCH (n:U) RETURN 0 AS o } "
          + "CALL { MATCH (n:U) WHERE n.id = 3 RETURN 100 AS q UNION ALL WITH n, o RETURN n.id * 10 + o AS q } "
          + "RETURN n.id AS id, collect(q) AS os");
      // per outer n the first CALL answers n.id and three 0s; for each of those rows the second answers 100 and n.id * 10 + o
      assertThat(rows.get(1L)).containsExactlyInAnyOrder(100L, 11L, 100L, 10L, 100L, 10L, 100L, 10L);
      assertThat(rows.get(2L)).containsExactlyInAnyOrder(100L, 22L, 100L, 20L, 100L, 20L, 100L, 20L);
      assertThat(rows.get(3L)).containsExactlyInAnyOrder(100L, 33L, 100L, 30L, 100L, 30L, 100L, 30L);
    }

    @Test
    void explicitScopeImportsIntoEveryBranch() {
      for (final String scope : new String[] { "(n)", "(*)" }) {
        final Map<Long, List<Long>> rows = collectPerRow("MATCH (n:U) CALL " + scope + " { RETURN n.id AS o "
            + "UNION ALL MATCH (m:U) WHERE m.id > n.id RETURN m.id AS o } RETURN n.id AS id, collect(o) AS os");
        assertThat(rows.get(1L)).as(scope).containsExactlyInAnyOrder(1L, 2L, 3L);
        assertThat(rows.get(2L)).as(scope).containsExactlyInAnyOrder(2L, 3L);
        assertThat(rows.get(3L)).as(scope).containsExactlyInAnyOrder(3L);
      }
    }

    @Test
    void countSubqueryUnionSeesOuterVariableInEveryBranch() {
      final Map<Long, Long> counts = new HashMap<>();
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:U) RETURN n.id AS id, "
          + "COUNT { MATCH (m:U) WHERE m.id = n.id RETURN m UNION MATCH (m:U) WHERE m.id > n.id RETURN m } AS c")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          counts.put(((Number) row.getProperty("id")).longValue(), ((Number) row.getProperty("c")).longValue());
        }
      }
      assertThat(counts).containsEntry(1L, 3L).containsEntry(2L, 2L).containsEntry(3L, 1L);
    }

    @Test
    void writingBody() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", "MATCH (n:U) CALL { WITH n CREATE (:W {id: n.id}) RETURN 0 AS o "
            + "UNION ALL MATCH (n:U) RETURN n.id AS o } RETURN count(*) AS c")) {
          assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(12L);
        }
      });
      try (final ResultSet rs = database.query("opencypher", "MATCH (w:W) RETURN count(w) AS c")) {
        assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(3L);
      }
    }

    private Map<Long, List<Long>> collectPerRow(final String cypher) {
      final Map<Long, List<Long>> rows = new HashMap<>();
      try (final ResultSet rs = database.query("opencypher", cypher)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final List<Long> os = new ArrayList<>();
          for (final Object o : row.<List<?>>getProperty("os"))
            os.add(((Number) o).longValue());
          rows.put(((Number) row.getProperty("id")).longValue(), os);
        }
      }
      return rows;
    }
  }

  /** {@code WITH *} at the start of a CALL body imports the outer variables. */
  @Nested
  class WithStarImports extends TestHelper {
    // Regression: #10891
    @Test
    void withStarInCallSubqueryImportsOuterVariables() {
      command("CREATE (:Item {value: 1})");

      final List<Result> star = command("UNWIND [1] AS a CALL { WITH * MATCH (n:Item) WHERE n.value = a RETURN 1 AS y } RETURN 1 AS x");
      assertThat(star).hasSize(1);
      assertThat(((Number) star.getFirst().getProperty("x")).intValue()).isEqualTo(1);

      final List<Result> explicit = command("UNWIND [1] AS a CALL { WITH a MATCH (n:Item) WHERE n.value = a RETURN 1 AS y } RETURN 1 AS x");
      assertThat(explicit).hasSize(1);

      final List<Result> scoped = command("UNWIND [1] AS a CALL (a) { MATCH (n:Item) WHERE n.value = a RETURN 1 AS y } RETURN 1 AS x");
      assertThat(scoped).hasSize(1);

      // A non-matching outer value must still filter.
      assertThat(command("UNWIND [2] AS a CALL { WITH * MATCH (n:Item) WHERE n.value = a RETURN 1 AS y } RETURN 1 AS x")).isEmpty();
    }

    // Regression: #10891
    @Test
    void withStarInCallSubqueryImportsOuterVariableIntoInlinePattern() {
      command("CREATE (:Item {value: 1})");
      final List<Result> rows = command("UNWIND [1, 2] AS a CALL { WITH * MATCH (n:Item {value: a}) RETURN n.value AS v } RETURN a, v");
      assertThat(rows).hasSize(1);
      assertThat(((Number) rows.getFirst().getProperty("a")).intValue()).isEqualTo(1);
    }

    private List<Result> command(final String query) {
      final List<Result> rows = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", query)) {
          while (rs.hasNext())
            rows.add(rs.next());
        }
      });
      return rows;
    }
  }
}
