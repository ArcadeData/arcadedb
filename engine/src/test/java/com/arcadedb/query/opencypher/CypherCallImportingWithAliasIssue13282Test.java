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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13282: the importing {@code WITH} of an implicit-scope {@code CALL { ... }} imports an outer variable only as a plain
 * reference. {@code WITH i AS q} and {@code WITH i + 1 AS q} imported nothing and the body read {@code q} as NULL, which a
 * writing body then wrote. Neo4j 5.26 refuses every refused statement below ("Importing WITH should consist only of simple
 * references to outer variables") and returns the rows listed for every control.
 */
class CypherCallImportingWithAliasIssue13282Test extends TestHelper {
  @Test
  void anAliasedOrComputedImportIsRefused() {
    for (final String query : List.of(
        "UNWIND [1, 2] AS i CALL { WITH i AS q RETURN q AS j } RETURN i, j ORDER BY i",
        "UNWIND [1, 2] AS i CALL { WITH i + 1 AS q RETURN q AS j } RETURN i, j ORDER BY i",
        "UNWIND [1, 2] AS i CALL { WITH i AS q WITH q RETURN q AS j } RETURN i, j ORDER BY i",
        "UNWIND [1, 2] AS i CALL { WITH i AS q RETURN q AS j UNION WITH i RETURN i AS j } RETURN i, j ORDER BY i, j",
        // an outer name read inside a nested body is refused by the scope walk of that body
        "UNWIND [1, 2] AS i CALL { WITH COLLECT { WITH * RETURN i } AS xs RETURN xs } RETURN i, xs ORDER BY i"))
      assertThatThrownBy(() -> drain(query), query).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("imports an outer variable only as a plain reference");
  }

  @Test
  void aWritingBodyWithAnAliasedImportIsRefusedAndWritesNothing() {
    database.getSchema().createVertexType("C");
    assertThatThrownBy(() -> drain("UNWIND [1, 2] AS i CALL { WITH i AS q CREATE (:C {q: q}) } IN TRANSACTIONS OF 1 ROW"))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("plain reference");
    assertThat(drain("MATCH (c:C) RETURN c.q AS q")).isEmpty();
  }

  @Test
  void aPlainReferenceAStarAndAScopeListStillImport() {
    for (final String query : List.of(
        "UNWIND [1, 2] AS i CALL { WITH i RETURN i AS j } RETURN i, j ORDER BY i",
        "UNWIND [1, 2] AS i CALL { WITH i AS i RETURN i AS j } RETURN i, j ORDER BY i",
        "UNWIND [1, 2] AS i CALL { WITH * RETURN i AS j } RETURN i, j ORDER BY i",
        "UNWIND [1, 2] AS i CALL (i) { WITH i AS q RETURN q AS j } RETURN i, j ORDER BY i",
        "UNWIND [1, 2] AS i CALL { WITH i WITH i AS q RETURN q AS j } RETURN i, j ORDER BY i"))
      assertThat(drain(query)).as(query).containsExactly("1,1", "2,2");
  }

  @Test
  void aLeadingWithThatReadsNoOuterVariableIsAnOrdinaryProjection() {
    assertThat(drain("UNWIND [1, 2] AS i CALL { WITH 1 AS x RETURN x } RETURN i, x ORDER BY i")).containsExactly("1,1", "2,1");
  }

  /** The WHERE and the ORDER BY of the importing WITH see only what it imports: an outer j read there is NULL at run time. */
  @Test
  void anOuterVariableReadInTheWhereOrOrderByOfTheImportingWithIsRefused() {
    for (final String query : List.of(
        "UNWIND [1, 2] AS i WITH i, 5 AS j CALL { WITH i WHERE j > 0 RETURN i AS k } RETURN i, k ORDER BY i",
        "UNWIND [1, 2] AS i WITH i, 5 AS j CALL { WITH i ORDER BY j RETURN i AS k } RETURN i, k ORDER BY i",
        "UNWIND [1, 2] AS i WITH i, 5 AS j CALL { WITH i, j + 1 AS q RETURN q } RETURN i, q ORDER BY i"))
      assertThatThrownBy(() -> drain(query), query).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("imports an outer variable only as a plain reference");
  }

  @Test
  void aWhereOnAPlainlyImportedVariableStillFilters() {
    assertThat(drain("UNWIND [1, 2] AS i CALL { WITH i WHERE i > 1 RETURN i AS k } RETURN i, k ORDER BY i")).containsExactly("2,2");
    assertThat(drain("UNWIND [1, 2] AS i CALL { WITH i, i * 10 AS d RETURN d } RETURN i, d ORDER BY i"))
        .containsExactly("1,10", "2,20");
  }

  /**
   * A name a nested body of the importing WITH binds itself, and a name that only appears inside a string literal, are no read
   * of the outer variable of that name.
   */
  @Test
  void aNameBoundInsideANestedBodyOrQuotedInAStringIsNotAnOuterRead() {
    assertThat(drain("WITH 99 AS i CALL { WITH COLLECT { WITH 1 AS i RETURN i } AS xs RETURN xs } RETURN i, xs"))
        .containsExactly("99,[1]");
    assertThat(drain("UNWIND [1, 2] AS i CALL { WITH 'i' AS s RETURN s } RETURN i, s ORDER BY i")).containsExactly("1,i", "2,i");
  }

  /** An undefined name in a later clause keeps its plain refusal: it is not the importing WITH rule. */
  @Test
  void aNameNoClauseBindsKeepsThePlainRefusal() {
    assertThatThrownBy(() -> drain("UNWIND [1, 2] AS i CALL { WITH i RETURN zz AS k } RETURN k"))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("zz").hasMessageNotContaining("plain reference");
  }

  /** A name the leading WITH binds locally (comprehension, quantifier, reduce) is not a reference to the outer variable of that name. */
  @Test
  void aNameBoundLocallyInTheLeadingWithIsNotAReferenceToTheOuterOne() {
    assertThat(drain("UNWIND [1, 2] AS x CALL { WITH [x IN [10, 20] | x + 1] AS l RETURN l } RETURN x, l ORDER BY x"))
        .containsExactly("1,[11, 21]", "2,[11, 21]");
    assertThat(drain("UNWIND [1, 2] AS x CALL { WITH any(x IN [10, 20] WHERE x > 15) AS b RETURN b } RETURN x, b ORDER BY x"))
        .containsExactly("1,true", "2,true");
    assertThat(drain("UNWIND [1, 2] AS x CALL { WITH reduce(x = 0, y IN [1, 2, 3] | x + y) AS s RETURN s } RETURN x, s ORDER BY x"))
        .containsExactly("1,6", "2,6");
  }

  /**
   * An undefined name deep inside nested implicit-scope bodies is refused after one walk: the refusal is never re-validated at
   * every enclosing level, which took time exponential in the nesting depth.
   */
  @Test
  @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD) // a hang detector, not a latency bound
  void anUndefinedNameUnderDeeplyNestedBodiesIsRefusedOnce() {
    final int depth = 40;
    final StringBuilder query = new StringBuilder("WITH 1 AS o ");
    for (int level = 0; level < depth; level++)
      query.append("CALL { WITH 1 AS k").append(level).append(' ');
    query.append("RETURN missing AS r");
    for (int level = depth - 1; level >= 0; level--)
      query.append(" } RETURN 1 AS r").append(level);
    assertThatThrownBy(() -> drain(query.toString())).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("Variable 'missing' not defined").hasMessageNotContaining("plain reference");
  }

  /** A refusal of another rule that names a variable keeps its own message. */
  @Test
  void anAlreadyDeclaredRefusalKeepsItsOwnMessage() {
    database.getSchema().createVertexType("A13282");
    database.getSchema().createVertexType("B13282");
    assertThatThrownBy(() -> drain("MATCH (z:A13282), (b:B13282) CALL { WITH b WITH b AS z RETURN * } RETURN z"))
        .isInstanceOf(CommandParsingException.class).hasMessageNotContaining("plain reference");
  }

  private List<String> drain(final String query) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final List<String> cells = new ArrayList<>();
        for (final String name : row.getPropertyNames())
          cells.add(String.valueOf(row.<Object>getProperty(name)));
        rows.add(String.join(",", cells));
      }
    }
    return rows;
  }
}
