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
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14792: {@code db.index.vector.queryNodes}, {@code db.index.vector.queryRelationships} and the {@code SEARCH} clause
 * read a query vector only as a {@code float[]}, {@code long[]}, {@code double[]} or a list whose first element is a number.
 * An INT8 / INT16 / INT32 {@code VECTOR} was taken for a record key ("Could not find vertex with key '[B@...'"), a list with a
 * non-number after its first element failed with a ClassCastException or a NullPointerException (HTTP 500), and a list of
 * strings was looked up as a key named by its identity string. Every numeric shape the vector functions read is a query
 * vector; a malformed one is a client error that names the problem; a string is still the key of the record whose vector
 * to search with.
 */
class Issue14792VectorQueryVectorShapesTest extends TestHelper {
  private static final String QUERY_NODES = "CALL db.index.vector.queryNodes('D[v]', 1, $q) YIELD node RETURN node.name AS name";

  @Override
  public void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE D");
    database.command("sql", "CREATE PROPERTY D.v ARRAY_OF_FLOATS");
    database.command("sql", "CREATE PROPERTY D.name STRING");
    database.command("sql", "CREATE EDGE TYPE R");
    database.command("sql", "CREATE PROPERTY R.v ARRAY_OF_FLOATS");
    database.command("sql", "CREATE PROPERTY R.name STRING");
    database.command("sql",
        "CREATE INDEX ON D (v) LSM_VECTOR METADATA {dimensions: 2, similarity: 'EUCLIDEAN', idPropertyName: 'name'}");
    database.command("sql", "CREATE INDEX ON R (v) LSM_VECTOR METADATA {dimensions: 2, similarity: 'EUCLIDEAN'}");
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("D").set("name", "a", "v", new float[] { 1f, 0f }).save();
      final MutableVertex b = database.newVertex("D").set("name", "b", "v", new float[] { 0f, 1f }).save();
      a.newEdge("R", b).set("name", "ab", "v", new float[] { 1f, 0f }).save();
      b.newEdge("R", a).set("name", "ba", "v", new float[] { 0f, 1f }).save();
    });
  }

  @Test
  void everyIntegerVectorTypeIsAQueryVector() {
    for (final String type : List.of("INT8", "INT16", "INT32", "INTEGER", "FLOAT32", "FLOAT64")) {
      assertThat(names("CALL db.index.vector.queryNodes('D[v]', 1, vector([0, 1], 2, " + type
          + ")) YIELD node RETURN node.name AS name", Map.of())).as(type).containsExactly("b");
      assertThat(names("MATCH (n:D) SEARCH n IN (VECTOR INDEX `D[v]` FOR vector([0, 1], 2, " + type
          + ") LIMIT 1) RETURN n.name AS name", Map.of())).as(type).containsExactly("b");
      assertThat(names("CALL db.index.vector.queryRelationships('R[v]', 1, vector([0, 1], 2, " + type
          + ")) YIELD relationship RETURN relationship.name AS name", Map.of())).as(type).containsExactly("ba");
    }
  }

  @Test
  void everyPrimitiveArrayParameterIsAQueryVector() {
    for (final Object q : List.of(new byte[] { 0, 1 }, new short[] { 0, 1 }, new int[] { 0, 1 }, new long[] { 0, 1 },
        new float[] { 0f, 1f }, new double[] { 0.0, 1.0 }, List.of(0, 1.0), List.of(0L, 1L)))
      assertThat(names(QUERY_NODES, Map.of("q", q))).as(q.getClass().getSimpleName()).containsExactly("b");
  }

  @Test
  void aStringIsStillTheKeyOfTheRecordWhoseVectorToSearchWith() {
    assertThat(names(QUERY_NODES, Map.of("q", "b"))).containsExactly("b");
  }

  @Test
  void aNonNumberElementIsAClientErrorThatNamesIt() {
    for (final String query : List.of(QUERY_NODES,
        "CALL db.index.vector.queryRelationships('R[v]', 1, $q) YIELD relationship RETURN relationship.name AS name",
        "MATCH (n:D) SEARCH n IN (VECTOR INDEX `D[v]` FOR $q LIMIT 1) RETURN n.name AS name",
        // OPTIONAL suppresses "no rows", not a malformed argument
        "OPTIONAL CALL db.index.vector.queryNodes('D[v]', 1, $q) YIELD node RETURN node.name AS name")) {
      assertThatThrownBy(() -> names(query, Map.of("q", List.of(1, "a")))).as(query).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("query vector").hasMessageContaining("String").hasMessageNotContaining("@");
      assertThatThrownBy(() -> names(query, Map.of("q", Arrays.asList(1, null)))).as(query)
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("query vector").hasMessageContaining("null");
      assertThatThrownBy(() -> names(query, Map.of("q", List.of("1", "0")))).as(query).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("query vector").hasMessageNotContaining("@");
    }
  }

  private List<String> names(final String query, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("opencypher", query, params)) {
      return rs.stream().map(r -> r.<String>getProperty("name")).toList();
    }
  }
}
