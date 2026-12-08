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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13889 (#13880, #13848): two holes of the openCypher variable scope validation, both answered by Neo4j with an error.
 * <ul>
 * <li>an {@code UNWIND ... AS x}, a {@code CALL ... YIELD x} and a {@code MATCH x = ...} path variable re-declared a name an earlier
 * clause had bound, and the new binding silently replaced the old one on every row ("Variable `x` already declared");</li>
 * <li>a name no clause bound, in the list of an {@code UNWIND}, an inline property map of a {@code MATCH}, {@code MERGE} or pattern
 * predicate, or a {@code CALL} argument, was read as null instead of refused ("Variable `foo` not defined"), so a typo answered an
 * empty result, and a write statement wrote with it.</li>
 * </ul>
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherVariableScopePositionsIssue13889Test extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1, i: 5})-[:R {w: 1}]->(:A {id: 2}), (:B {id: 3})"));
  }

  @Nested
  class Redeclaration {
    @Test
    void anUnwindVariableCannotRedeclareABoundName() {
      alreadyDeclared("UNWIND [1, 2] AS x UNWIND [10, 20] AS x RETURN x");
      alreadyDeclared("MATCH (x:A) UNWIND [2] AS x RETURN x");
      alreadyDeclared("MATCH (a:A)-[r:R]->(b:A) UNWIND [1] AS r RETURN r");
      alreadyDeclared("MATCH p = (a:A) UNWIND [1] AS p RETURN p");
      alreadyDeclared("UNWIND [1] AS x WITH x UNWIND [2] AS x RETURN x");
      alreadyDeclared("MATCH (a:A) CALL { WITH a UNWIND [1] AS a RETURN a AS z } RETURN z");
    }

    @Test
    void aYieldedColumnCannotRedeclareABoundName() {
      alreadyDeclared("UNWIND [1] AS label CALL db.labels() YIELD label RETURN label");
      alreadyDeclared("UNWIND [1] AS x CALL db.labels() YIELD label AS x RETURN x");
    }

    @Test
    void aPathVariableCannotRedeclareABoundName() {
      alreadyDeclared("MATCH p = (a:A) MATCH p = (b:B) RETURN p");
      alreadyDeclared("UNWIND [1, 2] AS x MATCH x = (:A) RETURN count(*) AS c");
    }

    @Test
    void aNameDeclaredOnceOrFreedByAWithIsStillAccepted() {
      assertThat(longs("UNWIND [1, 2] AS x UNWIND [10, 20] AS y RETURN x + y AS v ORDER BY v")).containsExactly(11L, 12L, 21L, 22L);
      assertThat(longs("UNWIND [1] AS x WITH x AS y UNWIND [2] AS x RETURN x + y AS v")).containsExactly(3L);
      // a CALL { } body that does not import a name may declare it afresh
      assertThat(longs("MATCH (a:A) CALL { UNWIND [1] AS a RETURN a AS z } RETURN z AS v")).containsExactly(1L, 1L);
      assertThat(longs("MATCH p = (a:A) WITH count(p) AS k MATCH p = (b:B) RETURN k + length(p) AS v")).containsExactly(2L);
      // a MATCH of a bound node is a join, not a re-declaration
      assertThat(longs("MATCH (n:A) MATCH (n)-[:R]->() RETURN n.id AS v")).containsExactly(1L);
    }
  }

  @Nested
  class UndefinedVariable {
    @Test
    void theListOfAnUnwind() {
      undefined("UNWIND foo AS v RETURN v");
      undefined("UNWIND [1, foo + 1] AS v RETURN v");
      undefined("UNWIND [foo] AS v CREATE (:Z {v: v}) RETURN count(*) AS c");
      // nothing was written
      assertThat(longs("MATCH (z:Z) RETURN count(z) AS v")).containsExactly(0L);
    }

    @Test
    void theInlinePropertyMapOfAMatch() {
      undefined("MATCH (n:A {i: foo}) RETURN n.id");
      undefined("MATCH (n:A {i: foo}) SET n.touched = true RETURN count(n)");
      undefined("MATCH (n:A) OPTIONAL MATCH (n)-[r:R {w: foo}]->(m) RETURN n.id");
      undefined("MATCH (n:A)-[r:R {w: foo}]->(m) RETURN n.id");
      // the variables of the clause itself and of the earlier ones are in scope there
      assertThat(longs("MATCH (a:A)-[:R]->(b:A {id: a.id + 1}) RETURN b.id AS v")).containsExactly(2L);
      assertThat(longs("MATCH (a:A {id: 1}) MATCH (b:A {id: a.id + 1}) RETURN b.id AS v")).containsExactly(2L);
    }

    @Test
    void theInlinePropertyMapInsideAQuantifiedPathPattern() {
      undefined("MATCH (s) ((a)-[:R {w: foo}]->(b)){1,2} (t) RETURN t");
      undefined("MATCH (s) ((a {i: foo})-[:R]->(b)){1,2} (t) RETURN t");
      undefined("MATCH (s) ((a)-[:R]->(b {id: foo})){1,2} (t) RETURN t");
      undefined("MATCH (n:A) WHERE EXISTS { (n) ((a)-[:R {w: foo}]->(b)){1,2} (t) } RETURN n.id");
      // the names of the rest of the pattern and of the earlier clauses are in scope there
      assertThat(longs("MATCH (s:A {id: 1}) ((a)-[:R {w: s.id}]->(b)){1,2} (t) RETURN t.id AS v")).containsExactly(2L);
      assertThat(longs("MATCH (n:A {id: 1}) MATCH (s) ((a {id: n.id})-[:R]->(b)){1,2} (t) RETURN t.id AS v")).containsExactly(2L);
      // and so are the variables of the group itself
      assertThatCode(() -> database.query("opencypher", "MATCH (s) ((a)-[:R {w: a.id}]->(b)){1,2} (t) RETURN t").close())
          .doesNotThrowAnyException();
    }

    @Test
    void theInlinePropertyMapOfAPatternPredicateOrASubqueryBody() {
      undefined("MATCH (n:A) WHERE NOT (n)-[:R {w: foo}]->() RETURN n.id");
      undefined("MATCH (n:A) WHERE EXISTS { (n)-->(m {i: foo}) } RETURN n.id");
      undefined("MATCH (n:A) RETURN COUNT { (n)-->(m {i: foo}) } AS c");
      assertThat(longs("MATCH (n:A) WHERE (n)-[:R {w: n.i - 4}]->() RETURN n.id AS v")).containsExactly(1L);
    }

    @Test
    void theInlinePropertyMapOfAMerge() {
      undefined("MATCH (n:A) MERGE (m:X {a: foo})");
      undefined("MERGE (a:X)-[:T {w: foo}]->(b:X)");
      undefined("MERGE (a:X {k: 1})-[:T]->(b:X {k: foo.k})");
      undefined("MATCH (n:A) CALL { MERGE (m:X {a: n.id}) RETURN m } RETURN m", "n");
      // nothing was written
      assertThat(database.getSchema().existsType("X")).isFalse();

      // the names the MERGE pattern binds itself are in scope there, as in Neo4j's Cypher 5 (issue #13996)
      database.transaction(() -> database.command("opencypher", "MERGE (a:X {k: 1})-[:T {w: a.k}]->(b:X {k: a.k + 1})"));
      assertThat(longs("MATCH (:X)-[t:T]->(b:X) RETURN b.k * 10 + t.w AS v")).containsExactly(21L);
    }

    @Test
    void theArgumentsAndTheYieldWhereOfACall() {
      undefined("CALL db.labels() YIELD label WHERE label = foo RETURN label");
      undefined("WITH 1 AS x CALL db.labels() YIELD label WHERE label = foo RETURN label");
      undefined("CALL algo.bfs(foo)");
      undefined("MATCH (a:A {id: 1}) CALL algo.bfs(foo) YIELD node RETURN node");
      assertThat(database.query("opencypher", "CALL db.labels() YIELD label WHERE label = 'A' RETURN label").stream().count()).isEqualTo(1L);
    }

    @Test
    void anOuterVariableACallBodyDidNotImport() {
      undefined("MATCH (n:A) CALL { MATCH (m {id: n.id}) RETURN m } RETURN n.id", "n");
      assertThat(longs("MATCH (n:A) CALL (n) { MATCH (m {id: n.id}) RETURN m } RETURN m.id AS v ORDER BY v")).containsExactly(1L, 2L);
    }
  }

  private void alreadyDeclared(final String query) {
    assertThatThrownBy(() -> longs(query)).isInstanceOf(CommandParsingException.class).hasMessageContaining("already declared");
  }

  private void undefined(final String query) {
    undefined(query, "foo");
  }

  private void undefined(final String query, final String name) {
    assertThatThrownBy(() -> database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", query, Map.of())) {
        rs.stream().count();
      }
    })).hasMessageContaining("UndefinedVariable").hasMessageContaining("'" + name + "'");
  }

  private List<Long> longs(final String query) {
    try (final ResultSet rs = database.query("opencypher", query, Map.of())) {
      return rs.stream().map(row -> row.<Number>getProperty("v").longValue()).toList();
    }
  }
}
