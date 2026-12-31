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
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What the index query procedures and the {@code SEARCH} clause accept as arguments: query vector shapes, and null arguments.
 */
class CypherIndexQueryArgumentsTest {
  /**
   * Issue #14792: {@code db.index.vector.queryNodes}, {@code db.index.vector.queryRelationships} and the {@code SEARCH} clause
   * read a query vector only as a {@code float[]}, {@code long[]}, {@code double[]} or a list whose first element is a number.
   * An INT8 / INT16 / INT32 {@code VECTOR} was taken for a record key ("Could not find vertex with key '[B@...'"), a list with a
   * non-number after its first element failed with a ClassCastException or a NullPointerException (HTTP 500), and a list of
   * strings was looked up as a key named by its identity string. Every numeric shape the vector functions read is a query
   * vector; a malformed one is a client error that names the problem; a string is still the key of the record whose vector
   * to search with.
   */
  // Regression: #14792
  @Nested
  class QueryVectorShapes extends TestHelper {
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

  /**
   * Issue #14793: a {@code SEARCH} clause whose query vector evaluates to null failed the whole statement with "Vector parameter
   * is null". As in Neo4j, the {@code SEARCH} of a {@code MATCH} answers no rows for that input row and the other rows are
   * kept. {@code db.index.vector.queryNodes} keeps refusing a null vector by name
   * ({@code CypherVectorQueryNodesGraphitiContractTest.aNullQueryVectorIsRefusedByName}).
   */
  // Regression: #14793
  @Nested
  class SearchWithANullQueryVector extends TestHelper {
    @Override
    public void beginTest() {
      database.command("sql", "CREATE VERTEX TYPE D");
      database.command("sql", "CREATE PROPERTY D.v ARRAY_OF_FLOATS");
      database.command("sql", "CREATE PROPERTY D.name STRING");
      database.command("sql", "CREATE INDEX ON D (v) LSM_VECTOR METADATA {dimensions: 2, similarity: 'EUCLIDEAN'}");
      database.transaction(() -> {
        database.newVertex("D").set("name", "a", "v", new float[] { 1f, 0f }).save();
        database.newVertex("D").set("name", "b", "v", new float[] { 0f, 1f }).save();
      });
    }

    @Test
    void aNullQueryVectorAnswersNoRowsForItsRowOnly() {
      try (final ResultSet rs = database.query("opencypher",
          "UNWIND [[1.0, 0.0], null] AS q MATCH (n:D) SEARCH n IN (VECTOR INDEX `D[v]` FOR q LIMIT 1) SCORE AS s "
              + "RETURN q, n.name AS name, s")) {
        final List<Result> rows = rs.stream().toList();
        assertThat(rows).hasSize(1);
        assertThat(rows.getFirst().<String>getProperty("name")).isEqualTo("a");
      }
    }

    @Test
    void aNullLiteralOrParameterAnswersNoRows() {
      final Map<String, Object> params = new HashMap<>();
      params.put("q", null);
      for (final String vector : List.of("null", "$q"))
        try (final ResultSet rs = database.query("opencypher",
            "MATCH (n:D) SEARCH n IN (VECTOR INDEX `D[v]` FOR " + vector + " LIMIT 1) RETURN n.name AS name", params)) {
          assertThat(rs.hasNext()).as(vector).isFalse();
        }
    }

    @Test
    void anUnknownIndexIsStillRefusedWhenTheVectorIsNull() {
      assertThatThrownBy(() -> database.query("opencypher",
          "MATCH (n:D) SEARCH n IN (VECTOR INDEX `D[name]` FOR null LIMIT 1) RETURN n.name AS name").stream().toList())
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("No vector index found");
    }

    @Test
    void aLimitThatIsNotACountIsStillRefusedWhenTheVectorIsNull() {
      // The null vector answers no rows only where another vector would have been searched
      final Map<String, Object> params = new HashMap<>();
      params.put("q", null);
      for (final Object k : new Object[] { -1, "x", null }) {
        params.put("k", k);
        assertThatThrownBy(() -> database.query("opencypher",
            "MATCH (n:D) SEARCH n IN (VECTOR INDEX `D[v]` FOR $q LIMIT $k) RETURN n.name AS name", params).stream().toList())
            .as(String.valueOf(k)).isInstanceOf(CommandParsingException.class).hasMessageContaining("k must");
      }
    }

    @Test
    void aNullVectorOnARelationshipBindingAnswersNoRows() {
      database.command("sql", "CREATE EDGE TYPE R");
      database.command("sql", "CREATE PROPERTY R.v ARRAY_OF_FLOATS");
      database.command("sql", "CREATE INDEX ON R (v) LSM_VECTOR METADATA {dimensions: 2, similarity: 'EUCLIDEAN'}");
      database.command("opencypher", "MATCH (a:D {name: 'a'}), (b:D {name: 'b'}) CREATE (a)-[:R {v: [1.0, 0.0]}]->(b)");

      try (final ResultSet rs = database.query("opencypher",
          "MATCH ()-[r:R]->() SEARCH r IN (VECTOR INDEX `R[v]` FOR null LIMIT 1) RETURN r")) {
        assertThat(rs.hasNext()).isFalse();
      }
      // The node index is refused for a relationship whatever the vector
      assertThatThrownBy(() -> database.query("opencypher",
          "MATCH ()-[r:R]->() SEARCH r IN (VECTOR INDEX `D[v]` FOR null LIMIT 1) RETURN r").stream().toList())
          .hasMessageContaining("is a relationship");
    }
  }

  /**
   * {@code db.index.fulltext.queryNodes} and {@code db.index.vector.queryNodes} with a null argument name it as an invalid argument, as
   * {@code db.index.fulltext.queryRelationships} does (#12809), instead of dereferencing it into a {@code NullPointerException} reported as
   * an internal error.
   */
  // Regression: #13984
  @Nested
  class NullIndexProcedureArgument extends TestHelper {
    @Override
    protected void beginTest() {
      database.command("opencypher", "CREATE FULLTEXT INDEX qnx_idx FOR (n:QNX) ON EACH [n.t]").close();
    }

    @Test
    void aNullFullTextIndexNameOrQueryIsAnInvalidArgument() {
      assertThatThrownBy(() -> run("CALL db.index.fulltext.queryNodes(null, 'x') YIELD node RETURN count(node) AS c"))
          .hasRootCauseInstanceOf(InvalidArgumentException.class).hasMessageContaining("indexName cannot be null");
      assertThatThrownBy(() -> run("CALL db.index.fulltext.queryNodes('qnx_idx', null) YIELD node RETURN count(node) AS c"))
          .hasRootCauseInstanceOf(InvalidArgumentException.class).hasMessageContaining("queryString cannot be null");
    }

    @Test
    void aNullVectorIndexNameIsAnInvalidArgument() {
      assertThatThrownBy(() -> run("CALL db.index.vector.queryNodes(null, 3, [1.0, 2.0]) YIELD node RETURN count(node) AS c"))
          .hasRootCauseInstanceOf(InvalidArgumentException.class).hasMessageContaining("indexName cannot be null");
    }

    private void run(final String query) {
      // the procedure runs as the rows are read
      try (final ResultSet rs = database.command("opencypher", query)) {
        rs.stream().count();
      }
    }
  }
}
