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
package com.arcadedb.query;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13240: an upsert or a merge whose key is null or absent cannot match anything, so a path that went on to insert would
 * write a keyless record on every call, which a UNIQUE index does not stop (it takes any number of null keys). Every such
 * statement is refused instead, and nothing is stored however many times it is sent. This pins the embedded Cypher MERGE and
 * SQL UPSERT paths, which the gRPC InsertStream upsert now matches.
 */
class UpsertNullKeyTest extends TestHelper {

  @BeforeEach
  void createSchema() {
    final VertexType t = database.getSchema().createVertexType("T");
    t.createProperty("k", Type.STRING);
    t.createProperty("x", Type.INTEGER);
    t.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "k");

    final VertexType c = database.getSchema().createVertexType("C");
    c.createProperty("a", Type.INTEGER);
    c.createProperty("b", Type.INTEGER);
    c.createProperty("x", Type.INTEGER);
    c.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "a", "b");

    database.getSchema().createEdgeType("R");
    database.transaction(() -> {
      database.newVertex("T").set("k", "a").save();
      database.newVertex("T").set("k", "b").save();
    });
  }

  // Regression: #13240
  @Test
  void cypherMergeOnALiteralNullKeyIsRefused() {
    assertRefusedTwice("opencypher", "MERGE (n:T {k: null}) SET n.x = 1", Map.of(), "MergeReadOwnWrites");
    assertThat(count("T", "k IS NULL")).isZero();
  }

  // Regression: #13240
  @Test
  void cypherMergeOnANullParameterKeyIsRefused() {
    assertRefusedTwice("opencypher", "MERGE (n:T {k: $p}) SET n.x = 1", nullParam("p"), "MergeReadOwnWrites");
    assertThat(count("T", "k IS NULL")).isZero();
  }

  // Regression: #13240
  @Test
  void cypherMergeOnARowThatLacksItsKeyIsRefused() {
    // the shape of the issue: a row map whose key is absent, so row.k is null at run time
    assertRefusedTwice("opencypher", "UNWIND [{x: 1}] AS row MERGE (n:T {k: row.k}) SET n.x = row.x", Map.of(), "MergeReadOwnWrites");
    assertThat(count("T", "k IS NULL")).isZero();
  }

  // Regression: #13240
  @Test
  void cypherMergeOnACompositeKeyWithOneNullPartIsRefused() {
    assertRefusedTwice("opencypher", "MERGE (n:C {a: 1, b: null}) SET n.x = 1", Map.of(), "MergeReadOwnWrites");
    assertRefusedTwice("opencypher", "MERGE (n:C {a: 1, b: $p}) SET n.x = 1", nullParam("p"), "MergeReadOwnWrites");
    assertThat(count("C", null)).isZero();
  }

  // Regression: #13240
  @Test
  void cypherMergeOfARelationshipWithANullKeyIsRefused() {
    assertRefusedTwice("opencypher", "MATCH (a:T {k: 'a'}), (b:T {k: 'b'}) MERGE (a)-[:R {k: null}]->(b)", Map.of(), "MergeReadOwnWrites");
    assertRefusedTwice("opencypher", "MATCH (a:T {k: 'a'}), (b:T {k: 'b'}) MERGE (a)-[:R {k: $p}]->(b)", nullParam("p"),
        "MergeReadOwnWrites");
    assertThat(count("R", null)).isZero();
  }

  // Regression: #13240
  @Test
  void sqlUpsertOnANullKeyIsRefused() {
    assertRefusedTwice("sql", "UPDATE T SET x = 1 UPSERT WHERE k = null", Map.of(), "non-null equality");
    assertRefusedTwice("sql", "UPDATE T SET x = 1 UPSERT WHERE k = :p", nullParam("p"), "non-null equality");
    assertThat(count("T", "k IS NULL")).isZero();
  }

  // Regression: #13240
  @Test
  void sqlUpsertOnAPositionalNullKeyIsRefused() {
    for (int i = 0; i < 2; i++)
      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE T SET x = 1 UPSERT WHERE k = ?", (Object) null)
          .close())).isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("non-null equality");
    assertThat(count("T", "k IS NULL")).isZero();
  }

  // Regression: #13240
  @Test
  void sqlUpsertOnACompositeKeyWithOneNullPartIsRefused() {
    assertRefusedTwice("sql", "UPDATE C SET x = 1 UPSERT WHERE a = 1 AND b = null", Map.of(), "non-null equality");
    assertRefusedTwice("sql", "UPDATE C SET x = 1 UPSERT WHERE a = 1 AND b = :p", nullParam("p"), "non-null equality");
    assertThat(count("C", null)).isZero();
  }

  // Regression: #13240
  @Test
  void anUpsertWithAKeyStillWritesOnceAndMatchesAfterwards() {
    // the refusal is about the null key only: a keyed upsert keeps inserting once and updating after
    database.transaction(() -> database.command("sql", "UPDATE T SET x = 1 UPSERT WHERE k = 'c'").close());
    database.transaction(() -> database.command("sql", "UPDATE T SET x = 2 UPSERT WHERE k = 'c'").close());
    database.transaction(() -> database.command("opencypher", "MERGE (n:T {k: 'd'}) SET n.x = 1").close());
    database.transaction(() -> database.command("opencypher", "MERGE (n:T {k: 'd'}) SET n.x = 2").close());
    assertThat(count("T", "k = 'c' AND x = 2")).isEqualTo(1L);
    assertThat(count("T", "k = 'd' AND x = 2")).isEqualTo(1L);
    assertThat(count("T", null)).isEqualTo(4L);
  }

  private void assertRefusedTwice(final String language, final String statement, final Map<String, Object> params,
      final String message) {
    for (int i = 0; i < 2; i++)
      assertThatThrownBy(() -> database.transaction(() -> database.command(language, statement, params).close()))
          .as("%s: %s", language, statement).hasMessageContaining(message);
  }

  private static Map<String, Object> nullParam(final String name) {
    final Map<String, Object> params = new HashMap<>();
    params.put(name, null);
    return params;
  }

  private long count(final String type, final String where) {
    try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS cnt FROM " + type + (where != null ? " WHERE " + where : ""))) {
      return rs.next().<Number>getProperty("cnt").longValue();
    }
  }
}
