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
package com.arcadedb.query.opencypher.procedures.control;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.QueryNotIdempotentException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code apoc.do.when(condition, ifQuery, elseQuery, params)} binds every key of {@code params} as a variable of the branch it runs, next
 * to the parameter of the same name ({@code APOC's Cypher.withParamMapping}: the branch runs as {@code WITH $k AS k, ... <branch>}).
 * The branches of APOC's own examples read their inputs as variables ({@code {n: n}} and {@code SET n.old = true}); here such a branch was
 * refused with {@code Variable 'n' not defined}, and only {@code $n} resolved. Neo4j 5.26 with APOC 5.26.34 answers 3 for
 * {@code apoc.do.when(true, 'RETURN a + b AS s', '', {a: 1, b: 2})}.
 */
class DoWhenParamsAsVariablesTest extends TestHelper {

  private List<Result> rows(final String cypher) {
    final List<Result> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", cypher)) {
      while (rs.hasNext())
        rows.add(rs.next());
    }
    return rows;
  }

  private Object single(final String cypher, final String column) {
    final List<Result> rows = rows(cypher);
    assertThat(rows).hasSize(1);
    return rows.getFirst().getProperty(column);
  }

  /** A call site whose branches read the keys of params as variables cannot be told read-only before it runs, so it goes through command(). */
  private Object call(final String cypher, final String column) {
    final List<Result> rows = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", cypher)) {
        while (rs.hasNext())
          rows.add(rs.next());
      }
    });
    assertThat(rows).hasSize(1);
    return rows.getFirst().getProperty(column);
  }

  @Test
  void aKeyOfParamsIsAVariableOfTheBranch() {
    assertThat(call("CALL apoc.do.when(true, 'RETURN a + b AS s', 'RETURN 0 AS s', {a: 1, b: 2}) YIELD value RETURN value.s AS s", "s")).isEqualTo(3L);
    assertThat(call("CALL apoc.do.when(false, 'RETURN 0 AS s', 'RETURN a * b AS s', {a: 3, b: 4}) YIELD value RETURN value.s AS s", "s")).isEqualTo(12L);
  }

  @Test
  void theParameterOfTheSameNameStillResolves() {
    assertThat(call("CALL apoc.do.when(true, 'RETURN $a + a AS s', '', {a: 5}) YIELD value RETURN value.s AS s", "s")).isEqualTo(10L);
  }

  @Test
  void aNodePassedInParamsCanBeWrittenThroughItsVariable() {
    database.transaction(() -> database.command("opencypher", "CREATE (:Person {name: 'A', age: 30}), (:Person {name: 'B', age: 25})").close());

    database.transaction(() -> database.command("opencypher", """
        MATCH (n:Person)
        CALL apoc.do.when(n.age > 28, 'SET n.old = true RETURN n.name AS nm', 'SET n.old = false RETURN n.name AS nm', {n: n}) YIELD value
        RETURN value.nm""").close());

    assertThat(single("MATCH (n:Person {name: 'A'}) RETURN n.old AS old", "old")).isEqualTo(true);
    assertThat(single("MATCH (n:Person {name: 'B'}) RETURN n.old AS old", "old")).isEqualTo(false);
  }

  @Test
  void aKeyThatIsNotAPlainNameIsBoundToo() {
    assertThat(call("CALL apoc.do.when(true, 'RETURN `my key` AS v', '', {`my key`: 7}) YIELD value RETURN value.v AS v", "v")).isEqualTo(7L);
  }

  @Test
  void aBranchWithoutParamsIsRunAsWritten() {
    assertThat(single("CALL apoc.do.when(true, 'RETURN 1 AS x', '') YIELD value RETURN value.x AS x", "x")).isEqualTo(1L);
  }

  @Test
  void aReadOnlyBranchThatUsesTheKeysOfParamsRunsInAQuery() {
    // database.query() refuses a call that may write: the branches only read, so the call is read-only whatever variables they use
    assertThat(single("CALL apoc.do.when(true, 'RETURN a AS x', 'RETURN 0 AS x', {a: 1}) YIELD value RETURN value.x AS x", "x")).isEqualTo(1L);
    assertThat(single("CALL apoc.do.when(true, 'RETURN a + b AS s', '', {a: 1, b: 2}) YIELD value RETURN value.s AS s", "s")).isEqualTo(3L);
  }

  @Test
  void aBranchThatWritesIsStillNotReadOnlyWhateverParamsHolds() {
    assertThatThrownBy(() -> rows("CALL apoc.do.when(true, 'CREATE (n:W {v: a}) RETURN n.v AS x', '', {a: 1}) YIELD value RETURN value.x AS x"))
        .isInstanceOf(QueryNotIdempotentException.class);
  }

  @Test
  void aBranchWithParamsThatIsNotAMapWrittenOutIsStillClassifiedConservatively() {
    assertThatThrownBy(() -> rows("WITH {a: 1} AS p CALL apoc.do.when(true, 'RETURN a AS x', '', p) YIELD value RETURN value.x AS x"))
        .isInstanceOf(QueryNotIdempotentException.class);
  }

  @Test
  void aPlanningPrefixAfterALeadingCommentKeepsTheBindingBehindIt() {
    assertThat(DoWhen.withParamMapping("/* c */ EXPLAIN RETURN $a AS x", Map.of("a", 1)))
        .isEqualTo("/* c */ EXPLAIN WITH $`a` AS `a`  RETURN $a AS x");
    assertThat(DoWhen.withParamMapping("// c\nPROFILE RETURN a AS x", Map.of("a", 1))).startsWith("// c\nPROFILE WITH ");
    // an EXPLAIN is not a plain read, so the call runs as a command; what matters is that it parses and runs
    assertThat(call("CALL apoc.do.when(true, '/* c */ EXPLAIN RETURN $a AS x', '', {a: 1}) YIELD value RETURN count(value) AS c", "c")).isNotNull();
  }

  @Test
  void aStandaloneCommandBranchRunsWithParams() {
    assertThat(DoWhen.withParamMapping("SHOW TRANSACTIONS", Map.of("a", 1))).isEqualTo("SHOW TRANSACTIONS");
    assertThat(DoWhen.withParamMapping("RETURN 1 AS x", Map.of("a", 1))).startsWith("WITH $`a` AS `a`");
  }
}
