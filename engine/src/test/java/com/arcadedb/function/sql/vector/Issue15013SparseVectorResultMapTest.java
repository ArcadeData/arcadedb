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
package com.arcadedb.function.sql.vector;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.index.vector.VectorUtils;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.json.JSONObject;
import org.assertj.core.data.Offset;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression for issue #15013: vector.sparseCreate, vector.denseToSparse and asSparse() returned a SparseVector object that a
 * client got as its toString and a record stored as null. They now return a map {indices, values, dimensions} that a record
 * stores and reads back, and that the sparse functions accept again.
 */
class Issue15013SparseVectorResultMapTest extends TestHelper {

  @Test
  void sparseResultsAreStoredAndReadBack() {
    database.command("sql", "CREATE DOCUMENT TYPE D");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO D SET t = 'sparseCreate', v = vector.sparseCreate([3, 1], [0.7, 0.5])");
      database.command("sql", "INSERT INTO D SET t = 'denseToSparse', v = vector.denseToSparse([0.0, 0.5, 0.0, 0.7])");
      database.command("sql", "INSERT INTO D SET t = 'asSparse', v = [0.0, 0.5, 0.0, 0.7].asSparse()");
      database.command("sql", "INSERT INTO D SET t = 'inList', v = [vector.sparseCreate([1, 3], [0.5, 0.7]), 1]");
      database.command("sql", "INSERT INTO D SET t = 'inMap', v = {'k': vector.sparseCreate([1, 3], [0.5, 0.7])}");
    });

    try (final ResultSet rs = database.query("sql", "SELECT t, v FROM D")) {
      int rows = 0;
      while (rs.hasNext()) {
        final Result row = rs.next();
        final Object v = row.getProperty("v");
        final Object sparse = switch (row.<String>getProperty("t")) {
          case "inList" -> ((List<?>) v).getFirst();
          case "inMap" -> ((Map<?, ?>) v).get("k");
          default -> v;
        };
        assertThat(sparse).isInstanceOf(Map.class);
        final Map<?, ?> map = (Map<?, ?>) sparse;
        assertThat(VectorUtils.toIntArray(map.get("indices"))).containsExactly(1, 3);
        assertThat(VectorUtils.toFloatArray(map.get("values"))).containsExactly(0.5f, 0.7f);
        assertThat(((Number) map.get("dimensions")).intValue()).isEqualTo(4);
        rows++;
      }
      assertThat(rows).isEqualTo(5);
    }

    // The stored value is accepted again by the sparse functions
    try (final ResultSet rs = database.query("sql",
        "SELECT vector.sparseDot(v, vector.sparseCreate([3], [2.0])) AS dot, vector.sparseToDense(v) AS dense FROM D WHERE t = 'sparseCreate'")) {
      final Result row = rs.next();
      assertThat(row.<Float>getProperty("dot")).isCloseTo(1.4f, Offset.offset(1e-6f));
      assertThat(row.<float[]>getProperty("dense")).containsExactly(0.0f, 0.5f, 0.0f, 0.7f);
    }
  }

  @Test
  void cypherReadsASparseResultAndRefusesItAsANodeProperty() {
    // openCypher allows no map as a property value: the write is refused instead of storing null
    database.command("sql", "CREATE VERTEX TYPE X");
    assertThatThrownBy(() -> database.transaction(
        () -> database.command("opencypher", "CREATE (n:X {v: vector.sparseCreate([1, 3], [0.5, 0.7])})")))
        .hasMessageContaining("map");

    try (final ResultSet rs = database.query("opencypher", "RETURN vector.sparseToDense(vector.sparseCreate([1, 3], [0.5, 0.7])) AS dense")) {
      assertThat(VectorUtils.toFloatArray(rs.next().getProperty("dense"))).containsExactly(0.0f, 0.5f, 0.0f, 0.7f);
    }
  }

  @Test
  void emptySparseResultKeepsItsDimensions() {
    try (final ResultSet rs = database.query("sql", "SELECT vector.sparseToDense(vector.denseToSparse([0.0, 0.0, 0.0])) AS dense")) {
      assertThat(rs.next().<float[]>getProperty("dense")).containsExactly(0.0f, 0.0f, 0.0f);
    }
  }

  @Test
  void aMapSentByAClientIsAccepted() {
    // The shape a JSON parameter brings: lists of numbers, a Long dimensions
    final Map<String, Object> client = Map.of("indices", List.of(1L, 3L), "values", List.of(0.5, 0.7), "dimensions", 4L);
    // A named parameter: a Map passed as the only argument is the parameter map itself, not the first positional one
    try (final ResultSet rs = database.query("sql", "SELECT vector.sparseDot(:v, vector.sparseCreate([1], [2.0])) AS dot",
        Map.of("v", client))) {
      assertThat(rs.next().<Float>getProperty("dot")).isCloseTo(1.0f, Offset.offset(1e-6f));
    }
  }

  @Test
  void anInvalidSparseMapIsRefused() {
    final Map<String, Object> outOfBounds = Map.of("indices", List.of(5), "values", List.of(0.5), "dimensions", 3);
    assertThatThrownBy(() -> SparseVector.of(outOfBounds)).isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("out of bounds");

    final Map<String, Object> mismatch = Map.of("indices", List.of(1, 2), "values", List.of(0.5));
    assertThatThrownBy(() -> SparseVector.of(mismatch)).isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("same length");

    final Map<String, Object> fractionalDims = Map.of("indices", List.of(1), "values", List.of(0.5), "dimensions", 2.5);
    assertThatThrownBy(() -> SparseVector.of(fractionalDims)).isInstanceOf(CommandSQLParsingException.class);

    assertThat(SparseVector.of(Map.of("other", 1))).isNull();
  }

  @Test
  void aSparseMapWithoutValuesIsRefusedAsInvalid() {
    // 'indices' alone reached VectorUtils.toFloatArray(null): a NullPointerException instead of the refusal
    final Map<String, Object> noValues = Map.of("indices", List.of(1));
    assertThatThrownBy(() -> SparseVector.of(noValues)).isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("Invalid sparse vector").hasMessageContaining("values");

    final Map<String, Object> nullValues = new HashMap<>();
    nullValues.put("indices", List.of(1));
    nullValues.put("values", null);
    assertThatThrownBy(() -> SparseVector.of(nullValues)).isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("Invalid sparse vector");

    final Map<String, Object> nullIndices = new HashMap<>();
    nullIndices.put("indices", null);
    nullIndices.put("values", List.of(0.5));
    assertThatThrownBy(() -> SparseVector.of(nullIndices)).isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("Invalid sparse vector");

    // The same refusal through the functions that read a sparse vector
    final Map<String, Object> params = Map.of("v", noValues);
    assertThatThrownBy(() -> database.query("sql", "SELECT vector.sparseToDense(:v) AS dense", params).next())
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("Invalid sparse vector");
    assertThatThrownBy(
        () -> database.query("sql", "SELECT vector.sparseDot(:v, vector.sparseCreate([1], [2.0])) AS dot", params).next())
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("Invalid sparse vector");
  }

  @Test
  void anEmptyDenseVectorRoundTripsThroughItsZeroDimensionMap() {
    // denseToSparse([]) answers dimensions 0: the map the producer builds must be one the consumers read
    try (final ResultSet rs = database.query("sql",
        "SELECT vector.sparseToDense(vector.denseToSparse([])) AS dense, vector.sparseToDense([].asSparse()) AS method")) {
      final Result row = rs.next();
      assertThat(row.<float[]>getProperty("dense")).isEmpty();
      assertThat(row.<float[]>getProperty("method")).isEmpty();
    }

    final Map<String, Object> negative = Map.of("indices", List.of(), "values", List.of(), "dimensions", -1);
    assertThatThrownBy(() -> SparseVector.of(negative)).isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("dimensions");
    final Map<String, Object> zeroWithAnIndex = Map.of("indices", List.of(0), "values", List.of(0.5), "dimensions", 0);
    assertThatThrownBy(() -> SparseVector.of(zeroWithAnIndex)).isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("out of bounds");
  }

  @Test
  void anIndexThatLeavesNoDimensionsToInferIsRefused() {
    // The largest int as an index: the inferred dimensions (index + 1) wrapped to a negative number
    final Map<String, Object> largest = Map.of("indices", List.of(Integer.MAX_VALUE), "values", List.of(1.0));
    assertThatThrownBy(() -> SparseVector.of(largest)).isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("Invalid sparse vector").hasMessageContaining("2147483647");

    assertThatThrownBy(() -> database.query("sql", "SELECT vector.sparseCreate([2147483647], [1.0]) AS v").next())
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("2147483647");
  }

  @Test
  void aStringPropertyRefusesASparseResult() {
    // The arrays have no text form: a declared STRING refuses the map instead of storing the identity of its arrays
    database.command("sql", "CREATE DOCUMENT TYPE S");
    database.command("sql", "CREATE PROPERTY S.v STRING");
    assertThatThrownBy(
        () -> database.transaction(() -> database.command("sql", "INSERT INTO S SET v = vector.sparseCreate([1], [0.5])")))
        .isInstanceOf(RuntimeException.class);
    try (final ResultSet rs = database.query("sql", "SELECT count() AS c FROM S")) {
      assertThat(rs.next().<Long>getProperty("c")).isZero();
    }
  }

  @Test
  void aSparseResultIsSerializedToJsonAsItsArrays() {
    // What an HTTP client receives: the arrays, where the object arrived as its toString()
    try (final ResultSet rs = database.query("sql", "SELECT vector.sparseCreate([3, 1], [0.75, 0.5]) AS v")) {
      final JSONObject v = rs.next().toJSON().getJSONObject("v");
      assertThat(v.getJSONArray("indices").toListOfIntegers()).containsExactly(1, 3);
      assertThat(v.getJSONArray("values").toListOfFloats()).containsExactly(0.5f, 0.75f);
      assertThat(v.getInt("dimensions")).isEqualTo(4);
    }
  }
}
