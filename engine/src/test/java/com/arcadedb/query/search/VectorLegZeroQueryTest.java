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
package com.arcadedb.query.search;

import com.arcadedb.TestHelper;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A dense search over HTTP, gRPC and MCP refused an all-zero {@code queryVector} whatever the index measures, while
 * {@code vector.neighbors} answers it under EUCLIDEAN (the origin is a regular point) and DOT_PRODUCT. Only COSINE has no answer
 * for it: the vector has no direction.
 */
class VectorLegZeroQueryTest extends TestHelper {

  private void createType(final String type, final String similarity) {
    database.command("sql", "CREATE VERTEX TYPE " + type);
    database.command("sql", "CREATE PROPERTY " + type + ".n INTEGER");
    database.command("sql", "CREATE PROPERTY " + type + ".v ARRAY_OF_FLOATS");
    database.command("sql",
        "CREATE INDEX ON " + type + " (v) LSM_VECTOR METADATA {dimensions: 2, similarity: '" + similarity + "'}");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO " + type + " SET n = 0, v = [0.0, 0.0]");
      database.command("sql", "INSERT INTO " + type + " SET n = 1, v = [1.0, 0.0]");
      database.command("sql", "INSERT INTO " + type + " SET n = 2, v = [0.0, 2.0]");
    });
  }

  private JSONObject zeroQuery(final String indexName) {
    return new JSONObject().put("indexName", indexName).put("queryVector", new JSONArray().put(0.0).put(0.0)).put("k", 3);
  }

  @Test
  void euclideanAnswersTheOriginAsAQuery() {
    createType("Euc", "EUCLIDEAN");

    final JSONObject response = VectorSearch.search(database, zeroQuery("Euc[v]"));

    final JSONArray results = response.getJSONArray("results");
    assertThat(results.length()).isEqualTo(3);
    assertThat(results.getJSONObject(0).getJSONObject("properties").getInt("n")).isEqualTo(0);
    assertThat(results.getJSONObject(0).getDouble("distance")).isZero();
    assertThat(results.getJSONObject(1).getJSONObject("properties").getInt("n")).isEqualTo(1);
    assertThat(results.getJSONObject(2).getJSONObject("properties").getInt("n")).isEqualTo(2);
  }

  @Test
  void dotProductAnswersAZeroQuery() {
    createType("Dot", "DOT_PRODUCT");

    assertThat(VectorSearch.search(database, zeroQuery("Dot[v]")).getInt("count")).isGreaterThan(0);
  }

  @Test
  void cosineStillRefusesAZeroQuery() {
    createType("Cos", "COSINE");

    assertThatThrownBy(() -> VectorSearch.search(database, zeroQuery("Cos[v]"))).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("at least one non-zero value");
  }

  /**
   * The argument check runs before any schema lookup and cannot know the similarity, so it must leave the zero query to the build.
   */
  @Test
  void argumentValidationLeavesAZeroDenseQueryToTheIndex() {
    assertThatCode(() -> VectorLeg.validateArguments(zeroQuery("Unknown[v]"), "indexName")).doesNotThrowAnyException();
  }

  /**
   * Issue #15496: the refusal needs the index, so the argument check cannot make it, and a surface that tells a fault of the
   * request from a fault of the engine (MCP in production mode) got it from the build, as engine text. The check against the
   * index makes the same refusal, and nothing else.
   */
  @Test
  void theCheckAgainstTheIndexRefusesAZeroQueryUnderCosineOnly() {
    createType("ChkCos", "COSINE");
    createType("ChkEuc", "EUCLIDEAN");
    createType("ChkDot", "DOT_PRODUCT");

    assertThatThrownBy(() -> VectorLeg.validateQueryAgainstIndex(database, zeroQuery("ChkCos[v]"), "indexName"))
        .isInstanceOf(IllegalArgumentException.class).hasMessage("Dense 'queryVector' must contain at least one non-zero value");
    assertThatCode(() -> VectorLeg.validateQueryAgainstIndex(database, zeroQuery("ChkEuc[v]"), "indexName")).doesNotThrowAnyException();
    assertThatCode(() -> VectorLeg.validateQueryAgainstIndex(database, zeroQuery("ChkDot[v]"), "indexName")).doesNotThrowAnyException();
    // a query with a direction is nothing the check has to look the index up for
    assertThatCode(() -> VectorLeg.validateQueryAgainstIndex(database,
        new JSONObject().put("indexName", "ChkCos[v]").put("queryVector", new JSONArray().put(0.0).put(1.0)), "indexName"))
        .doesNotThrowAnyException();
  }

  /**
   * What the check raises is answered to the caller in every server mode, so it must raise nothing that names the schema: an index
   * that does not resolve, is of another kind or has another dimension count is left to the build, in the order the build reports.
   */
  @Test
  void theCheckAgainstTheIndexLeavesEverySchemaRefusalToTheBuild() {
    createType("SchCos", "COSINE");
    database.command("sql", "CREATE INDEX ON SchCos (n) NOTUNIQUE");

    // no such index
    assertThatCode(() -> VectorLeg.validateQueryAgainstIndex(database, zeroQuery("Missing[v]"), "indexName")).doesNotThrowAnyException();
    // an index that is not a vector one
    assertThatCode(() -> VectorLeg.validateQueryAgainstIndex(database, zeroQuery("SchCos[n]"), "indexName")).doesNotThrowAnyException();
    // another dimension count: the build reports that one first
    final JSONObject threeZeros = new JSONObject().put("indexName", "SchCos[v]")
        .put("queryVector", new JSONArray().put(0.0).put(0.0).put(0.0)).put("k", 3);
    assertThatCode(() -> VectorLeg.validateQueryAgainstIndex(database, threeZeros, "indexName")).doesNotThrowAnyException();
    assertThatThrownBy(() -> VectorSearch.search(database, threeZeros)).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("3 dimensions");
    // a sparse search has its own zero check, made without the index
    assertThatCode(() -> VectorLeg.validateQueryAgainstIndex(database, zeroQuery("SchCos[v]").put("sparse", true), "indexName"))
        .doesNotThrowAnyException();
  }

  @Test
  void theCheckAgainstTheIndexFollowsTheMembersOfALogicalIndex() {
    createLogicalIndex("chkEuc", "ChkEucDoc", "ChkEucA", "ChkEucB", "euclidean");
    createLogicalIndex("chkCos", "ChkCosDoc", "ChkCosA", "ChkCosB", "cosine");

    assertThatCode(() -> VectorLeg.validateQueryAgainstIndex(database, zeroQuery("chkEuc"), "indexName")).doesNotThrowAnyException();
    assertThatThrownBy(() -> VectorLeg.validateQueryAgainstIndex(database, zeroQuery("chkCos"), "indexName"))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("at least one non-zero value");
  }

  @Test
  void hybridSearchAnswersAZeroQueryUnderEuclidean() {
    createType("HybEuc", "EUCLIDEAN");

    final JSONObject response = HybridSearch.search(database, new JSONObject().put("vectorIndexName", "HybEuc[v]")
        .put("queryVector", new JSONArray().put(0.0).put(0.0)).put("k", 3));

    assertThat(response.getInt("count")).isEqualTo(3);
  }

  /**
   * A logical index over several labels (issue #11137) is resolved to its members; the similarity is read from them, so a EUCLIDEAN
   * one answers the origin and a COSINE one refuses it.
   */
  @Test
  void logicalIndexFollowsTheSimilarityOfItsMembers() {
    createLogicalIndex("euc", "EucDoc", "EucA", "EucB", "euclidean");
    createLogicalIndex("cos", "CosDoc", "CosA", "CosB", "cosine");

    final JSONObject response = VectorSearch.search(database, zeroQuery("euc"));
    assertThat(response.getInt("count")).isEqualTo(2);
    assertThat(response.getJSONArray("results").getJSONObject(0).getDouble("distance")).isZero();

    assertThatThrownBy(() -> VectorSearch.search(database, zeroQuery("cos"))).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("at least one non-zero value");
  }

  private void createLogicalIndex(final String indexName, final String parent, final String first, final String second,
      final String similarity) {
    database.command("sql", "CREATE VERTEX TYPE " + parent);
    database.command("sql", "CREATE VERTEX TYPE " + first + " EXTENDS " + parent);
    database.command("sql", "CREATE VERTEX TYPE " + second + " EXTENDS " + parent);
    database.command("opencypher", "CREATE VECTOR INDEX " + indexName + " FOR (n:" + first + "|" + second
        + ") ON n.e OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: '" + similarity + "'}}");
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:" + first + " {e: [0.0, 0.0]})");
      database.command("opencypher", "CREATE (:" + second + " {e: [1.0, 0.0]})");
    });
  }
}
