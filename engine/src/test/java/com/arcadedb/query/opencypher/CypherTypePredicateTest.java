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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The type predicate {@code IS :: <type>} and the property type constraints that spell the same types.
 */
class CypherTypePredicateTest extends TestHelper {
  /*
   * Regression test for issue #14314: {@code x IS :: INT} was false for every Cypher integer, because {@code INT} was read as
   * {@code INT32} and every integer an expression produces is a Long. In Neo4j 5.26 and 2025.10 {@code INT} is a synonym of
   * {@code INTEGER}, the 64-bit integer; the width-specific {@code INT32} stays an ArcadeDB extension, and so does the 32-bit
   * coordinate of a {@code VECTOR<INT>}.
   */

  // Regression: #14314
  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '"', value = {
      "1 IS :: INT|true",
      "1 IS :: INT NOT NULL|true",
      "1 IS NOT :: INT|false",
      "1 IS TYPED INT|true",
      "[1, 2] IS :: LIST<INT>|true",
      "[1, 2] IS :: INT LIST|true",
      "[1, 2.5] IS :: LIST<INT>|false",
      "1.5 IS :: INT|false",
      "'1' IS :: INT|false",
      "null IS :: INT|true",
      "null IS :: INT NOT NULL|false",
      "1 IS :: INTEGER|true",
      "1 IS :: SIGNED INTEGER|true",
      "1 IS :: INT64|true",
      "1 IS :: INT32|false",
      "1 IS :: INTEGER32|false",
      "5000000000 IS :: INT|true"
  })
  void theUnsuffixedIntIsTheIntegerType(final String expression, final boolean expected) {
    try (final ResultSet rs = database.query("opencypher", "RETURN " + expression + " AS ok")) {
      assertThat(rs.next().<Boolean>getProperty("ok")).isEqualTo(expected);
    }
  }

  // Regression: #14314
  @Test
  void aStoredIntegerOfAnyWidthIsAnInt() {
    database.getSchema().createVertexType("Sample").createProperty("i", Type.INTEGER);
    database.getSchema().getType("Sample").createProperty("l", Type.LONG);
    database.transaction(() -> database.command("opencypher", "CREATE (:Sample {i: 3, l: 4})"));
    try (final ResultSet rs = database.query("opencypher",
        "MATCH (n:Sample) RETURN n.i IS :: INT AS i, n.l IS :: INT AS l, n.i IS :: INT32 AS i32, n.l IS :: INT32 AS l32")) {
      final var row = rs.next();
      assertThat(row.<Boolean>getProperty("i")).isTrue();
      assertThat(row.<Boolean>getProperty("l")).isTrue();
      assertThat(row.<Boolean>getProperty("i32")).isTrue();
      assertThat(row.<Boolean>getProperty("l32")).isFalse();
    }
  }

  // Regression: #14314
  @Test
  void aWhereOnIntKeepsTheIntegers() {
    database.transaction(
        () -> database.command("opencypher", "CREATE (:Person {age: 5000000000}), (:Person {age: 'old'}), (:Person {age: 1.5})"));
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:Person) WHERE n.age IS :: INT RETURN n.age AS age")) {
      assertThat(rs.next().<Number>getProperty("age").longValue()).isEqualTo(5000000000L);
      assertThat(rs.hasNext()).isFalse();
    }
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:Person) WHERE n.age IS NOT :: INT RETURN count(*) AS c")) {
      assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(2L);
    }
  }

  // Regression: #14314
  @Test
  void aConstraintOnIntDeclaresTheSixtyFourBitInteger() {
    database.command("opencypher", "CREATE CONSTRAINT FOR (n:Account) REQUIRE n.balance IS :: INT");
    assertThat(database.getSchema().getType("Account").getProperty("balance").getType()).isEqualTo(Type.LONG);
    // a value beyond 32 bits is what a 32-bit declaration refused
    database.transaction(() -> database.command("opencypher", "CREATE (:Account {balance: 5000000000})"));
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:Account) RETURN n.balance IS :: INT AS ok, n.balance AS b")) {
      final var row = rs.next();
      assertThat(row.<Boolean>getProperty("ok")).isTrue();
      assertThat(row.<Number>getProperty("b").longValue()).isEqualTo(5000000000L);
    }
  }

  // Regression: #14314
  @Test
  void theInt32SpellingKeepsItsWidth() {
    database.command("opencypher", "CREATE CONSTRAINT FOR (n:Small) REQUIRE n.v IS :: INT32");
    assertThat(database.getSchema().getType("Small").getProperty("v").getType()).isEqualTo(Type.INTEGER);
  }

  // Regression: #14314
  @Test
  void aVectorOfIntKeepsItsThirtyTwoBitCoordinate() {
    database.command("opencypher", "CREATE CONSTRAINT FOR (n:Embedding) REQUIRE n.e IS :: VECTOR<INT>(3)");
    assertThat(database.getSchema().getType("Embedding").getProperty("e").getType()).isEqualTo(Type.ARRAY_OF_INTEGERS);
  }

  // Regression: #14314
  @Test
  void aVectorValueOfIntIsTheThirtyTwoBitArray() {
    try (final ResultSet rs = database.query("opencypher",
        "WITH vector([1, 2, 3], 3, INT) AS v RETURN v AS v, v IS :: VECTOR<INT>(3) AS asInt, v IS :: VECTOR<INT32>(3) AS asInt32, "
            + "v IS :: VECTOR<INT8>(3) AS asByte")) {
      final var row = rs.next();
      assertThat(row.<Object>getProperty("v").getClass().getSimpleName()).isEqualTo("int[]");
      assertThat(row.<Boolean>getProperty("asInt")).isTrue();
      assertThat(row.<Boolean>getProperty("asInt32")).isTrue();
      assertThat(row.<Boolean>getProperty("asByte")).isFalse();
    }
    // a coordinate beyond 32 bits is what the unsuffixed spelling of a vector still refuses
    assertThatThrownBy(() -> database.query("opencypher", "RETURN vector([2147483648], 1, INT) AS v").next())
        .hasMessageContaining("INT32");
  }

  // Regression: #14314
  @Test
  void aListConstraintOfIntDeclaresTheSixtyFourBitElement() {
    database.command("opencypher", "CREATE CONSTRAINT FOR (n:Series) REQUIRE n.values IS :: LIST<INT>");
    final var property = database.getSchema().getType("Series").getProperty("values");
    assertThat(property.getType()).isEqualTo(Type.LIST);
    assertThat(property.getOfType()).isEqualTo(Type.LONG.name());
  }

  /*
   * Issue #15009: a numeric list nested in an HTTP parameter reaches the engine as a primitive {@code long[]} / {@code double[]}
   * (the parameters are read with {@code JSONObject.toMap(true)}), and an {@code ARRAY_OF_*} property reads back as one. Both
   * are lists to {@code valueType()}, {@code =} and every list function, but {@code IS :: LIST<T>} answered false for them.
   */

  // Regression: #15009
  @Test
  void aNestedNumericParameterIsAListOfItsElementType() {
    // the shape the bug needs: the nested lists really are primitive arrays
    assertThat(((List<?>) PARAMS.get("p")).getFirst()).isInstanceOf(long[].class);
    assertThat(((List<?>) PARAMS.get("p")).get(1)).isInstanceOf(double[].class);

    final Result r = row("RETURN valueType($p[0]) AS vt, $p[0] IS :: LIST<INTEGER> AS ints, $p[0] IS :: LIST<ANY> AS any, "
        + "$p[1] IS :: LIST<FLOAT> AS floats, $m.k IS :: LIST<INTEGER> AS inMap, $p[0] IS NOT :: LIST<ANY> AS notList, "
        + "$p[0] IS :: LIST<STRING> AS strings, $p[1] IS :: LIST<INTEGER> AS floatsAsInts", PARAMS);
    assertThat(r.<String>getProperty("vt")).isEqualTo("LIST<INTEGER NOT NULL> NOT NULL");
    assertThat(r.<Boolean>getProperty("ints")).isTrue();
    assertThat(r.<Boolean>getProperty("any")).isTrue();
    assertThat(r.<Boolean>getProperty("floats")).isTrue();
    assertThat(r.<Boolean>getProperty("inMap")).isTrue();
    assertThat(r.<Boolean>getProperty("notList")).isFalse();
    // the element type is still checked
    assertThat(r.<Boolean>getProperty("strings")).isFalse();
    assertThat(r.<Boolean>getProperty("floatsAsInts")).isFalse();
  }

  // Regression: #15009
  @Test
  void unwoundNestedNumericParametersAreLists() {
    assertThat(row("UNWIND $p AS x RETURN collect(x IS :: LIST<ANY>) AS v", PARAMS).<List<Boolean>>getProperty("v"))
        .containsExactly(true, true);
  }

  // Regression: #15009
  /** An empty primitive array is an empty list, and an object array still checks every element, nulls included. */
  @Test
  void emptyPrimitiveAndObjectArraysAreLists() {
    final Map<String, Object> params = Map.of("e", new long[0], "o", new Long[] { 1L, null }, "s", new String[] { "a", "b" });
    final Result r = row("RETURN $e IS :: LIST<INTEGER NOT NULL> AS empty, $o IS :: LIST<INTEGER> AS nullable, "
        + "$o IS :: LIST<INTEGER NOT NULL> AS nonNull, $s IS :: LIST<STRING> AS strings, $s IS :: LIST<INTEGER> AS stringsAsInts",
        params);
    assertThat(r.<Boolean>getProperty("empty")).isTrue();
    assertThat(r.<Boolean>getProperty("nullable")).isTrue();
    assertThat(r.<Boolean>getProperty("nonNull")).isFalse();
    assertThat(r.<Boolean>getProperty("strings")).isTrue();
    assertThat(r.<Boolean>getProperty("stringsAsInts")).isFalse();
  }

  // Regression: #15009
  /** An ARRAY_OF_* property answers IS :: LIST the way valueType() names it, and stays a VECTOR (#10862). */
  @Test
  void anArrayPropertyIsAListAndAVector() {
    database.command("sql", "CREATE VERTEX TYPE T");
    database.command("sql", "CREATE PROPERTY T.vi ARRAY_OF_LONGS");
    database.command("sql", "CREATE PROPERTY T.vf ARRAY_OF_FLOATS");
    database.transaction(() -> database.command("sql", "INSERT INTO T SET vi = [1, 2, 3], vf = [1.5, 2.5]"));

    final Result r = row("MATCH (n:T) RETURN valueType(n.vi) AS vt, n.vi IS :: LIST<INTEGER> AS ints, n.vi IS :: LIST<ANY> AS any, "
        + "n.vf IS :: LIST<FLOAT> AS floats, n.vf IS :: VECTOR<FLOAT32>(2) AS vector", Map.of());
    assertThat(r.<String>getProperty("vt")).isEqualTo("LIST<INTEGER NOT NULL> NOT NULL");
    assertThat(r.<Boolean>getProperty("ints")).isTrue();
    assertThat(r.<Boolean>getProperty("any")).isTrue();
    assertThat(r.<Boolean>getProperty("floats")).isTrue();
    assertThat(r.<Boolean>getProperty("vector")).isTrue();
  }

  /** The parameters as the HTTP command handler reads them. */
  private static final Map<String, Object> PARAMS = new JSONObject("{\"p\": [[1, 2], [1.5, 2.5]], \"m\": {\"k\": [1, 2]}}").toMap(true);

  private Result row(final String query, final Map<String, Object> parameters) {
    try (final ResultSet rs = database.query("opencypher", query, parameters)) {
      return rs.next();
    }
  }
}
