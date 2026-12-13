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
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15009: a numeric list nested in an HTTP parameter reaches the engine as a primitive {@code long[]} / {@code double[]}
 * (the parameters are read with {@code JSONObject.toMap(true)}), and an {@code ARRAY_OF_*} property reads back as one. Both
 * are lists to {@code valueType()}, {@code =} and every list function, but {@code IS :: LIST<T>} answered false for them.
 */
class CypherIsListPrimitiveArrayIssue15009Test extends TestHelper {

  /** The parameters as the HTTP command handler reads them. */
  private static final Map<String, Object> PARAMS = new JSONObject("{\"p\": [[1, 2], [1.5, 2.5]], \"m\": {\"k\": [1, 2]}}").toMap(true);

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

  @Test
  void unwoundNestedNumericParametersAreLists() {
    assertThat(row("UNWIND $p AS x RETURN collect(x IS :: LIST<ANY>) AS v", PARAMS).<List<Boolean>>getProperty("v"))
        .containsExactly(true, true);
  }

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

  private Result row(final String query, final Map<String, Object> parameters) {
    try (final ResultSet rs = database.query("opencypher", query, parameters)) {
      return rs.next();
    }
  }
}
