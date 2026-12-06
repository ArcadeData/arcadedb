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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14793: a {@code SEARCH} clause whose query vector evaluates to null failed the whole statement with "Vector parameter
 * is null". As in Neo4j, the {@code SEARCH} of a {@code MATCH} answers no rows for that input row and the other rows are
 * kept. {@code db.index.vector.queryNodes} keeps refusing a null vector by name
 * ({@code CypherVectorQueryNodesGraphitiContractTest.aNullQueryVectorIsRefusedByName}).
 */
class Issue14793SearchNullQueryVectorTest extends TestHelper {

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
  void queryNodesStillRefusesANullVector() {
    final Map<String, Object> params = new HashMap<>();
    params.put("q", null);
    assertThatThrownBy(() -> database.query("opencypher",
        "CALL db.index.vector.queryNodes('D[v]', 1, $q) YIELD node RETURN node.name AS name", params).stream().toList())
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("Vector parameter is null");
  }
}
