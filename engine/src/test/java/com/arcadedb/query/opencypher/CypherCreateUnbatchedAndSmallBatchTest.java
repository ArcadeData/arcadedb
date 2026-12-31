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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * CREATE fed by earlier rows, with batching off ({@code arcadedb.opencypher.bulkCreateBatchSize=0}: one creation per row),
 * with a batch smaller than the input (several batches per statement) and with the default batch. Every mode must write and
 * answer the same as the others, and as Neo4j 5.26 does for the same statements.
 */
class CypherCreateUnbatchedAndSmallBatchTest extends TestHelper {
  private Object savedBatchSize;

  @BeforeEach
  void saveBatchSize() {
    savedBatchSize = GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.getValue();
  }

  @AfterEach
  void restoreBatchSize() {
    GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.setValue(savedBatchSize);
  }

  private List<Result> run(final String query, final Map<String, Object> params) {
    final List<Result> rows = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", query, params)) {
        while (rs.hasNext())
          rows.add(rs.next());
      }
    });
    return rows;
  }

  private long count(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  @ParameterizedTest
  @ValueSource(ints = { 0, 2, 20_000 })
  void unwindRowsCreateOneNodeEachInInputOrderWithoutTheNullProperties(final int batchSize) {
    GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.setValue(batchSize);
    final List<Map<String, Object>> input = new ArrayList<>();
    for (int i = 1; i <= 5; i++) {
      final Map<String, Object> row = new HashMap<>();
      row.put("id", i);
      row.put("v", i % 2 == 0 ? null : "v" + i);
      input.add(row);
    }
    final List<Result> rows = run("UNWIND $rows AS row CREATE (n:N {id: row.id, v: row.v}) RETURN n.id AS id, keys(n) AS k",
        Map.of("rows", input));

    assertThat(rows).extracting(r -> r.<Object>getProperty("id")).containsExactly(1, 2, 3, 4, 5);
    assertThat(rows.get(0).<List<String>>getProperty("k")).containsExactlyInAnyOrder("id", "v");
    assertThat(rows.get(1).<List<String>>getProperty("k")).containsExactly("id");
    assertThat(count("MATCH (n:N) RETURN count(n) AS c")).isEqualTo(5L);
    assertThat(count("MATCH (n:N) WHERE n.v IS NULL RETURN count(n) AS c")).isEqualTo(2L);
  }

  @ParameterizedTest
  @ValueSource(ints = { 0, 2, 20_000 })
  void matchAfterTheCreateSeesEveryNodeTheStatementCreated(final int batchSize) {
    GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.setValue(batchSize);
    final List<Result> rows = run("UNWIND range(1, 5) AS i CREATE (:X {i: i}) WITH i MATCH (q:X) RETURN i, count(q) AS c ORDER BY i", Map.of());

    assertThat(rows).extracting(r -> r.<Number>getProperty("i").longValue()).containsExactly(1L, 2L, 3L, 4L, 5L);
    assertThat(rows).extracting(r -> r.<Number>getProperty("c").longValue()).containsOnly(5L);
  }

  @ParameterizedTest
  @ValueSource(ints = { 0, 2, 20_000 })
  void relationshipBetweenMatchedNodesPerRow(final int batchSize) {
    GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.setValue(batchSize);
    database.transaction(() -> database.command("opencypher", "UNWIND range(1, 4) AS i CREATE (:N {id: i})").close());

    final List<Map<String, Object>> edges = List.of(Map.of("s", 1, "t", 2, "w", 1.5), Map.of("s", 2, "t", 3, "w", 7), Map.of("s", 9, "t", 1, "w", 0),
        Map.of("s", 3, "t", 3, "w", "self"));
    final List<Result> rows = run("""
        UNWIND $edges AS edge MATCH (s:N {id: edge.s}) MATCH (t:N {id: edge.t})
        CREATE (s)-[e:R {w: edge.w}]->(t) RETURN s.id AS s, t.id AS t, e.w AS w""", Map.of("edges", edges));

    // the row whose source does not exist creates nothing
    assertThat(rows).hasSize(3);
    assertThat(rows).extracting(r -> r.<Object>getProperty("w")).containsExactly(1.5, 7, "self");
    assertThat(count("MATCH (:N {id: 1})-[e:R]->(:N {id: 2}) RETURN count(e) AS c")).isEqualTo(1L);
    assertThat(count("MATCH (:N {id: 3})-[e:R]->(:N {id: 3}) RETURN count(e) AS c")).isEqualTo(1L);
    assertThat(count("MATCH ()-[e:R]->() RETURN count(e) AS c")).isEqualTo(3L);
  }

  @ParameterizedTest
  @ValueSource(ints = { 0, 20_000 })
  void createdPathKeepsThePatternOrderAndTheIncomingDirection(final int batchSize) {
    GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.setValue(batchSize);
    final List<Result> rows = run("""
        UNWIND [1] AS i CREATE p = (a:N {id: 1})<-[:R]-(b:N {id: 2})-[:S]->(c:N {id: 3})
        RETURN length(p) AS l, [x IN nodes(p) | x.id] AS ids, [r IN relationships(p) | type(r)] AS types""", Map.of());

    assertThat(rows).hasSize(1);
    assertThat(rows.getFirst().<Number>getProperty("l").longValue()).isEqualTo(2L);
    assertThat(rows.getFirst().<List<Object>>getProperty("ids")).containsExactly(1, 2, 3);
    assertThat(rows.getFirst().<List<Object>>getProperty("types")).containsExactly("R", "S");
    // (a)<-[:R]-(b) is stored from b to a
    assertThat(count("MATCH (:N {id: 2})-[e:R]->(:N {id: 1}) RETURN count(e) AS c")).isEqualTo(1L);
    assertThat(count("MATCH (:N {id: 1})-[e:R]->(:N {id: 2}) RETURN count(e) AS c")).isZero();
    assertThat(count("MATCH (:N {id: 2})-[e:S]->(:N {id: 3}) RETURN count(e) AS c")).isEqualTo(1L);
  }
}
