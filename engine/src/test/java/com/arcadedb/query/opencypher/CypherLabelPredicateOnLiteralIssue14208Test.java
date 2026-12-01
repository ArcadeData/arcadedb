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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Issue #14208: a label predicate on a literal is refused, as Neo4j does; it answered false and hid a typo such as {@code [1 : null, 3]}. */
class CypherLabelPredicateOnLiteralIssue14208Test extends TestHelper {

  @Test
  void aLabelPredicateOnALiteralIsASyntaxError() {
    for (final String query : new String[] { "RETURN 1:L AS v", "RETURN 'a':L AS v", "RETURN [1]:L AS v", "RETURN {a:1}:L AS v", "RETURN true:L AS v",
        "RETURN 1 IS L AS v", "RETURN [1 : null, 3, 0] AS v" })
      assertThatThrownBy(() -> database.command("opencypher", query).close()).as(query).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("expected Node or Relationship");
  }

  @Test
  void aLabelPredicateOnANodeOrNullStillWorks() {
    database.command("opencypher", "CREATE (:Person {name: 'a'})").close();
    try (final ResultSet rs = database.query("opencypher", "MATCH (n) RETURN n:Person AS a, n:Other AS b, null:Person AS c")) {
      final var row = rs.next();
      assertThat(row.<Boolean>getProperty("a")).isTrue();
      assertThat(row.<Boolean>getProperty("b")).isFalse();
      assertThat(row.<Object>getProperty("c")).isNull();
    }
  }

  @Test
  void aRowValueThatIsNotAnEntityIsATypeError() {
    // the operand's type is known only at run time (an UNWIND row): Neo4j raises a type error; null still answers null
    assertThatThrownBy(() -> drain("UNWIND [1, 'a'] AS x RETURN x:L AS v")).hasMessageContaining(
        "expected a Node or Relationship");
    assertThatThrownBy(() -> drain("UNWIND [[1], {a: 1}] AS x WITH x WHERE x:L RETURN x")).hasMessageContaining(
        "expected a Node or Relationship");
    try (final ResultSet rs = database.command("opencypher", "UNWIND [null] AS x RETURN x:L AS v")) {
      assertThat(rs.next().<Object>getProperty("v")).isNull();
    }
  }

  private void drain(final String query) {
    try (final ResultSet rs = database.command("opencypher", query)) {
      while (rs.hasNext())
        rs.next();
    }
  }
}
