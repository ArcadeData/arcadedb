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
}
