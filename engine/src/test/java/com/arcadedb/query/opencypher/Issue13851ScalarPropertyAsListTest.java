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
 * SPDX-FileCopyrightText: © 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13851: Neo4j cannot type {@code n.p} before it runs, so a list comprehension, a list predicate or {@code reduce()} over
 * a stored scalar reads it as a one-element list (as {@code x IN n.p} already does, #13563). A parameter or a literal, whose type
 * Neo4j knows, stays refused.
 */
class Issue13851ScalarPropertyAsListTest extends TestHelper {

  @BeforeEach
  void load() {
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:Item {i: 5, s: 'ab', l: [1, 2, 3], e: []})").close();
    });
  }

  @Test
  void listComprehensionOverAStoredScalar() {
    assertThat(one("MATCH (n:Item) RETURN [x IN n.i | x] AS v")).isEqualTo(List.of(5L));
    assertThat(one("MATCH (n:Item) RETURN [x IN n.s | x] AS v")).isEqualTo(List.of("ab"));
    assertThat(one("MATCH (n:Item) RETURN [x IN n.i WHERE x > 1 | x * 2] AS v")).isEqualTo(List.of(10L));
    assertThat(one("MATCH (n:Item) RETURN [x IN n.i WHERE x > 9 | x] AS v")).isEqualTo(List.of());
  }

  @Test
  void listPredicatesOverAStoredScalar() {
    assertThat(one("MATCH (n:Item) RETURN any(x IN n.i WHERE x > 1) AS v")).isEqualTo(true);
    assertThat(one("MATCH (n:Item) RETURN any(x IN n.i WHERE x > 9) AS v")).isEqualTo(false);
    assertThat(one("MATCH (n:Item) RETURN all(x IN n.s WHERE x = 'ab') AS v")).isEqualTo(true);
    assertThat(one("MATCH (n:Item) RETURN none(x IN n.i WHERE x > 9) AS v")).isEqualTo(true);
    assertThat(one("MATCH (n:Item) RETURN single(x IN n.i WHERE x = 5) AS v")).isEqualTo(true);
  }

  @Test
  void reduceOverAStoredScalar() {
    assertThat(one("MATCH (n:Item) RETURN reduce(a = 10, x IN n.i | a + x) AS v")).isEqualTo(15L);
  }

  @Test
  void aStoredListAndAnAbsentPropertyAreUnchanged() {
    assertThat(one("MATCH (n:Item) RETURN [x IN n.l | x * 2] AS v")).isEqualTo(List.of(2L, 4L, 6L));
    assertThat(one("MATCH (n:Item) RETURN [x IN n.e | x] AS v")).isEqualTo(List.of());
    assertThat(one("MATCH (n:Item) RETURN [x IN n.missing | x] AS v")).isNull();
    assertThat(one("MATCH (n:Item) RETURN reduce(a = 0, x IN n.l | a + x) AS v")).isEqualTo(6L);
  }

  @Test
  void aParameterALiteralOrAScalarExpressionStaysRefused() {
    // Neo4j types a parameter and a literal before the run and refuses them at compile time
    assertRefused("RETURN [x IN $p | x] AS v", Map.of("p", 5L), "requires an iterable");
    assertRefused("RETURN any(x IN $p WHERE x > 1) AS v", Map.of("p", 5L), "requires an iterable");
    assertRefused("RETURN reduce(a = 0, x IN $p | a + x) AS v", Map.of("p", 5L), "requires a list");
    assertRefused("RETURN [x IN 5 | x] AS v", Map.of(), "requires an iterable");
    assertRefused("RETURN any(x IN 'ab' WHERE true) AS v", Map.of(), "requires an iterable");
    assertRefused("MATCH (n:Item) RETURN [x IN toInteger(n.i) | x] AS v", Map.of(), "requires an iterable");
  }

  @Test
  void aValueBoundByWithIsNotCoercedYet() {
    // Neo4j also reads WITH n.i AS l as a one-element list; that needs the type tracked across WITH and is not covered here, as for x IN l
    assertRefused("MATCH (n:Item) WITH n.i AS l RETURN [x IN l | x] AS v", Map.of(), "requires an iterable");
  }

  @Test
  void aStoredBinaryValueStaysOneOpaqueValueNotAList() {
    database.transaction(() -> database.command("opencypher", "CREATE (:Bin {b: $b})", Map.of("b", new byte[] { 1, 2, 3 })).close());

    assertBinaryRefused("MATCH (n:Bin) RETURN [x IN n.b | x] AS v", "requires an iterable");
    assertBinaryRefused("MATCH (n:Bin) RETURN any(x IN n.b WHERE x > 0) AS v", "requires an iterable");
    assertBinaryRefused("MATCH (n:Bin) RETURN reduce(a = 0, x IN n.b | a + x) AS v", "requires a list");
  }

  private void assertRefused(final String query, final Map<String, Object> params, final String message) {
    assertThatThrownBy(() -> one(query, params)).as(query).isInstanceOf(RuntimeException.class).hasMessageContaining(message);
  }

  private void assertBinaryRefused(final String query, final String message) {
    assertThatThrownBy(() -> one(query)).as(query).isInstanceOf(RuntimeException.class).hasMessageContaining(message);
  }

  private Object one(final String query) {
    return one(query, Map.of());
  }

  private Object one(final String query, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("opencypher", query, params)) {
      return normalized(rs.next().getProperty("v"));
    }
  }

  /** A stored integer is read back as an Integer or a Long: the comparison is on the number. */
  private static Object normalized(final Object value) {
    if (value instanceof Number number && !(value instanceof Double) && !(value instanceof Float))
      return number.longValue();
    if (value instanceof List<?> list)
      return list.stream().map(Issue13851ScalarPropertyAsListTest::normalized).toList();
    return value;
  }
}
