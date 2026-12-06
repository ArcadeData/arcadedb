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
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14304: a {@code CALL} took an aggregating function in its arguments, or in the {@code WHERE} after its {@code YIELD}, where
 * Neo4j 5.26 refuses both at compile time (the openCypher TCK scenario Call1 [16]). The aggregate of an argument is wrapped in a
 * {@code WITH} instead. ({@code YIELD *} in a statement that goes on is an ArcadeDB extension, issues #6148 and #12124, and stays.)
 */
class CypherCallClauseValidationIssue14304Test extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1}), (:B {id: 2})"));
  }

  @Test
  void anAggregateInTheArgumentsOfACallIsRefused() {
    assertRefused("CALL apoc.text.join(['a'], toString(count(*))) YIELD value RETURN value", "InvalidAggregation");
    assertRefused("MATCH (n) CALL apoc.text.join(['a'], toString(count(n))) YIELD value RETURN value", "InvalidAggregation");
    assertRefused("UNWIND [1, 2] AS i CALL apoc.text.join(['a'], toString(sum(i))) YIELD value RETURN value", "InvalidAggregation");
    assertRefused("CALL apoc.text.join(['a'], collect('x')[0]) YIELD value RETURN value", "InvalidAggregation");
    assertRefused("CALL apoc.text.join(['a'], toString(count(*)))", "InvalidAggregation");
  }

  @Test
  void anAggregateComputedByAWithBeforeTheCallIsAccepted() {
    assertThat(column("WITH count(*) AS c CALL apoc.text.join(['a', 'b'], toString(c)) YIELD value RETURN value", "value"))
        .containsExactly("a1b");
    assertThat(column("MATCH (n) WITH collect(n.id) AS ids CALL apoc.text.join(['a'], toString(size(ids))) YIELD value RETURN value",
        "value")).containsExactly("a");
  }

  @Test
  void anAggregateInTheWhereAfterYieldIsRefused() {
    assertRefused("UNWIND [1, 2] AS i CALL db.labels() YIELD label WHERE count(label) > 0 RETURN label", "InvalidAggregation");
    assertRefused("CALL db.labels() YIELD label WHERE count(label) IS NOT NULL RETURN label", "InvalidAggregation");
  }

  @Test
  void aPlainWhereAfterYieldIsStillAccepted() {
    assertThat(column("CALL db.labels() YIELD label WHERE label = 'A' RETURN label", "label")).containsExactly("A");
    assertThat(column("CALL db.labels() YIELD label WHERE size(label) = 1 RETURN label ORDER BY label", "label")).containsExactly("A", "B");
  }

  @Test
  void namedYieldColumnsAreAcceptedWhereverTheCallStands() {
    assertThat(column("MATCH (n:A) CALL db.labels() YIELD label RETURN label ORDER BY label", "label")).containsExactly("A", "B");
    assertThat(column("CALL { CALL db.labels() YIELD label RETURN label } RETURN label ORDER BY label", "label")).containsExactly("A", "B");
  }

  private void assertRefused(final String query, final String kind) {
    assertThatThrownBy(() -> database.query("opencypher", query).close()).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining(kind);
  }

  private List<Object> column(final String query, final String name) {
    final List<Object> values = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext())
        values.add(rs.next().getProperty(name));
    }
    return values;
  }
}
