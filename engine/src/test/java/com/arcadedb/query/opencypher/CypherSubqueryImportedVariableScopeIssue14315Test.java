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
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14315: a variable imported into a {@code CALL} subquery by a scope clause is global to the scope of the body, so a
 * {@code WITH} of the body that does not list it leaves it readable (the Neo4j manual, {@code clauses/with.adoc}); the outer
 * variables of an {@code EXISTS { }}, {@code COUNT { }} or {@code COLLECT { }} body are the same. ArcadeDB dropped the name with
 * {@code UndefinedVariable}, and where the dropped name anchored a later {@code MATCH} it answered wrong rows without an error: the
 * pattern matched the name over the whole graph. Every expected answer is the one Neo4j 5.26.34 and 2025.10.1 gave.
 */
class CypherSubqueryImportedVariableScopeIssue14315Test extends TestHelper {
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
