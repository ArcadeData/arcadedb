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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14662: APOC runs a branch of {@code apoc.do.when} with every key of {@code params} available both as the parameter
 * {@code $k} and as the variable {@code k}, which is the shape of its own examples ({@code {n: n}} with
 * {@code SET n.old = true}). The branch saw the parameters only, and such a call failed with
 * {@code Variable 'n' not defined}.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class DoWhenParamsAsVariablesTest {
  private Database database;

  @BeforeEach
  void setup() {
    final DatabaseFactory factory = new DatabaseFactory("./target/databases/test-issue14662-do-when-params-as-variables");
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
    database.transaction(
        () -> database.command("opencypher", "CREATE (:Person {name: 'A', age: 30}), (:Person {name: 'B', age: 25})").close());
  }

  @AfterEach
  void teardown() {
    if (database != null)
      database.drop();
  }

  @Test
  void aKeyOfParamsIsAVariableOfTheBranch() {
    assertThat(single("CALL apoc.do.when(true, 'RETURN a + b AS s', 'RETURN 0 AS s', {a: 1, b: 2}) YIELD value RETURN value.s AS v"))
        .isEqualTo(3L);
    assertThat(single("CALL apoc.do.when(false, 'RETURN 0 AS s', 'RETURN a - b AS s', {a: 1, b: 2}) YIELD value RETURN value.s AS v"))
        .isEqualTo(-1L);
    // Both spellings in one branch
    assertThat(single("CALL apoc.do.when(true, 'RETURN $a + b AS s', '', {a: 1, b: 2}) YIELD value RETURN value.s AS v")).isEqualTo(3L);
  }

  @Test
  void aNodePassedInParamsIsUpdatedByTheBranch() {
    final List<Object> names = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", """
          MATCH (n:Person)
          CALL apoc.do.when(n.age > 28, 'SET n.old = true RETURN n.name AS nm', 'SET n.old = false RETURN n.name AS nm', {n: n})
          YIELD value RETURN value.nm AS nm""")) {
        while (rs.hasNext())
          names.add(rs.next().getProperty("nm"));
      }
    });
    assertThat(names).containsExactlyInAnyOrder("A", "B");

    try (final ResultSet rs = database.query("opencypher", "MATCH (n:Person) RETURN n.name AS name, n.old AS old ORDER BY name")) {
      assertThat(rs.next().<Boolean>getProperty("old")).isTrue();
      assertThat(rs.next().<Boolean>getProperty("old")).isFalse();
    }
  }

  @Test
  void aKeyThatNeedsQuotingIsAVariableToo() {
    assertThat(single("CALL apoc.do.when(true, 'RETURN `my key` + 1 AS s', '', {`my key`: 41}) YIELD value RETURN value.s AS v"))
        .isEqualTo(42L);
  }

  /** The refusal quotes the name, and a name may hold a quote: the key is the whole name, not what precedes its apostrophe. */
  @Test
  void aKeyWithAnApostropheIsAVariableToo() {
    assertThat(single("CALL apoc.do.when(true, 'RETURN `it\\'s` + 1 AS s', '', {`it's`: 41}) YIELD value RETURN value.s AS v"))
        .isEqualTo(42L);
    // The key that is only the beginning of the name is not the variable
    assertThatThrownBy(() -> single("CALL apoc.do.when(true, 'RETURN `it\\'s` AS s', '', {it: 1}) YIELD value RETURN value.s AS v"))
        .isInstanceOf(CommandSemanticException.class).hasMessageContaining("Variable 'it's' not defined");
  }

  /** PROFILE and EXPLAIN are followed by whitespace of any kind or by a comment, as the engine reads them. */
  @Test
  void aBranchBehindAPlanKeywordOnItsOwnLineReadsTheKeysToo() {
    for (final String separator : new String[] { "\\n", "\\t", "/* c */", " // c\\n", "  " })
      for (final String keyword : new String[] { "PROFILE", "explain" })
        database.transaction(() -> {
          try (final ResultSet rs = database.command("opencypher",
              "CALL apoc.do.when(true, '" + keyword + separator + "RETURN a + b AS s', '', {a: 1, b: 2}) YIELD value RETURN value")) {
            assertThat(rs.hasNext()).as(keyword + separator).isTrue();
          }
        });
  }

  /** Every arm of a UNION has a scope of its own: the keys are variables in each of them. */
  @Test
  void theKeysAreVariablesInEveryArmOfAUnion() {
    assertThat(all("CALL apoc.do.when(true, 'RETURN a AS s UNION ALL RETURN a AS s', '', {a: 1}) YIELD value RETURN value.s AS v"))
        .containsExactly(1L, 1L);
    assertThat(all("CALL apoc.do.when(true, 'RETURN a AS s UNION RETURN a AS s', '', {a: 1}) YIELD value RETURN value.s AS v"))
        .containsExactly(1L);
    assertThat(all(
        "CALL apoc.do.when(true, 'RETURN a AS s union distinct RETURN b AS s UNION RETURN $a + b AS s', '', {a: 1, b: 2}) YIELD value RETURN value.s AS v"))
        .containsExactlyInAnyOrder(1L, 2L, 3L);
    // Only the last arm reads a key as a variable
    assertThat(all("CALL apoc.do.when(true, 'RETURN 0 AS s UNION ALL RETURN a AS s', '', {a: 1}) YIELD value RETURN value.s AS v"))
        .containsExactlyInAnyOrder(0L, 1L);
    // Behind a plan keyword
    assertThat(all("CALL apoc.do.when(true, 'PROFILE RETURN a AS s UNION ALL RETURN a AS s', '', {a: 1}) YIELD value RETURN value.s AS v"))
        .isNotEmpty();
  }

  /** A UNION that is not the one of the branch is left alone: the one of a subquery, a text, a property and a label. */
  @Test
  void aUnionThatDoesNotSeparateTheArmsOfTheBranchIsNotBoundInto() {
    assertThat(all(
        "CALL apoc.do.when(true, 'CALL { RETURN 1 AS x UNION ALL RETURN 2 AS x } RETURN x + a AS s', '', {a: 1}) YIELD value RETURN value.s AS v"))
        .containsExactlyInAnyOrder(2L, 3L);
    assertThat(all("CALL apoc.do.when(true, 'RETURN \\' UNION \\' + a AS s', '', {a: 'x'}) YIELD value RETURN value.s AS v"))
        .containsExactly(" UNION x");
    assertThat(all("CALL apoc.do.when(true, 'RETURN a.union AS s', '', {a: {union: 7}}) YIELD value RETURN value.s AS v"))
        .containsExactly(7L);
    assertThat(all("CALL apoc.do.when(true, 'MATCH (p:Union) RETURN a AS s', '', {a: 1}) YIELD value RETURN value.s AS v")).isEmpty();
  }

  /** A conditional query is a statement as a whole: the keys are bound inside each of its bodies, not in front of it. */
  @Test
  void theKeysAreVariablesInEveryBodyOfAConditionalQuery() {
    assertThat(all("CALL apoc.do.when(true, 'WHEN true THEN RETURN a AS s ELSE RETURN 0 AS s', '', {a: 1}) YIELD value RETURN value.s AS v"))
        .containsExactly(1L);
    assertThat(all("CALL apoc.do.when(true, 'WHEN false THEN RETURN 0 AS s ELSE RETURN a AS s', '', {a: 1}) YIELD value RETURN value.s AS v"))
        .containsExactly(1L);
    assertThat(all("CALL apoc.do.when(true, 'WHEN $a > 1 THEN RETURN 0 AS s WHEN $a = 1 THEN RETURN a AS s', '', {a: 1}) YIELD value "
        + "RETURN value.s AS v")).containsExactly(1L);
    // A CASE is no conditional query
    assertThat(all("CALL apoc.do.when(true, 'RETURN CASE WHEN a = 1 THEN a ELSE 0 END AS s', '', {a: 1}) YIELD value RETURN value.s AS v"))
        .containsExactly(1L);
  }

  @Test
  void aBranchBehindProfileReadsTheKeysToo() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          "CALL apoc.do.when(true, 'PROFILE RETURN a + b AS s', '', {a: 1, b: 2}) YIELD value RETURN value")) {
        assertThat(rs.hasNext()).isTrue();
      }
    });
  }

  /** A branch that parses as written runs as written: a key it uses as a name of its own is not bound over it. */
  @Test
  void aBranchThatNamesItsOwnVariableLikeAKeyRunsAsWritten() {
    assertThat(single(
        "CALL apoc.do.when(true, 'MATCH (n:Person) WHERE n.age > $n RETURN count(n) AS c', '', {n: 28}) YIELD value RETURN value.c AS v"))
        .isEqualTo(1L);
  }

  @Test
  void aVariableThatIsNotAKeyIsStillUndefined() {
    assertThatThrownBy(() -> single("CALL apoc.do.when(true, 'RETURN a + zzz AS s', '', {a: 1}) YIELD value RETURN value.s AS v"))
        .isInstanceOf(CommandSemanticException.class).hasMessageContaining("Variable 'zzz' not defined");
    assertThatThrownBy(() -> single("CALL apoc.do.when(true, 'RETURN zzz AS s', '') YIELD value RETURN value.s AS v"))
        .isInstanceOf(CommandSemanticException.class).hasMessageContaining("Variable 'zzz' not defined");
  }

  private List<Object> all(final String query) {
    final List<Object> values = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext())
          values.add(rs.next().getProperty("v"));
      }
    });
    return values;
  }

  private Object single(final String query) {
    final Object[] value = new Object[1];
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", query)) {
        value[0] = rs.next().getProperty("v");
      }
    });
    return value[0];
  }
}
