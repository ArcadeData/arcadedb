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
package com.arcadedb.index;

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14553
 * <p>
 * A transaction that inserts a duplicate of a committed UNIQUE key holds two records with that key until the uniqueness check
 * of its commit. An index lookup of the key in that window answers both, as a scan does. It used to answer only the pending one,
 * so {@code DELETE ... WHERE k = 2} left the committed record behind and the commit succeeded.
 */
class Issue14553UniqueLookupPendingDuplicateTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> {
      final DocumentType type = database.getSchema().createDocumentType("U", 4);
      type.createProperty("k", Type.INTEGER);
      type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "k");
      database.newDocument("U").set("k", 2).set("tag", "old").save("U_0");
    });
  }

  /** The pending duplicate in the bucket of the committed record (one bucket index) and in another one (the early return). */
  @ParameterizedTest
  @ValueSource(strings = { "U_0", "U_1", "U_3" })
  void theLookupAnswersTheCommittedRecordBesideThePendingDuplicate(final String bucket) {
    database.transaction(() -> {
      database.newDocument("U").set("k", 2).set("tag", "new").save(bucket);

      assertThat(tags("SELECT tag FROM U WHERE k = 2")).containsExactlyInAnyOrder("old", "new");
      assertThat(tags("SELECT tag FROM U WHERE k + 0 = 2")).containsExactlyInAnyOrder("old", "new");

      final Set<RID> rids = new HashSet<>();
      try (final IndexCursor cursor = database.getSchema().getIndexByName("U[k]").get(new Object[] { 2 })) {
        while (cursor.hasNext())
          rids.add(cursor.next().getIdentity());
      }
      assertThat(rids).hasSize(2);

      database.rollback();
    });
  }

  @ParameterizedTest
  @ValueSource(strings = { "U_0", "U_2" })
  void deleteByKeyRemovesBothRecords(final String bucket) {
    database.transaction(() -> {
      database.newDocument("U").set("k", 2).set("tag", "new").save(bucket);
      try (final ResultSet rs = database.command("sql", "DELETE FROM U WHERE k = 2")) {
        assertThat(rs.next().<Number>getProperty("count").longValue()).isEqualTo(2L);
      }
    });

    assertThat(tags("SELECT tag FROM U WHERE k + 0 = 2")).isEmpty();
    assertThat(tags("SELECT tag FROM U WHERE k = 2")).isEmpty();
  }

  @Test
  void cypherMatchByKeyDeletesBothNodes() {
    database.transaction(() -> {
      database.getSchema().createVertexType("V", 2).createProperty("k", Type.INTEGER);
      database.getSchema().getType("V").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "k");
      database.command("opencypher", "CREATE (:V {k: 2})").close();
    });

    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          "CREATE (:V {k: 2}) WITH 1 AS one MATCH (v:V {k: 2}) DELETE v RETURN count(*) AS deleted")) {
        assertThat(rs.next().<Number>getProperty("deleted").longValue()).isEqualTo(2L);
      }
    });

    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM V")) {
      assertThat(rs.next().<Number>getProperty("c").longValue()).isZero();
    }
  }

  /** A pending entry of another key changes nothing for the lookup of a committed key. */
  @Test
  void aPendingEntryOfAnotherKeyChangesNothing() {
    database.transaction(() -> {
      database.newDocument("U").set("k", 3).save("U_2");
      assertThat(tags("SELECT tag FROM U WHERE k = 2")).containsExactly("old");

      // a key the INTEGER key cannot hold matches no pending entry either, and is never compared with one (issue #10541)
      try (final IndexCursor cursor = database.getSchema().getIndexByName("U[k]").get(new Object[] { LocalDate.of(2020, 1, 1) })) {
        assertThat(cursor.hasNext()).isFalse();
      }
    });
    assertThat(tags("SELECT tag FROM U WHERE k = 2")).containsExactly("old");
  }

  /** A UNIQUE HASH index answers the committed record beside the pending duplicate as the LSM tree does. */
  @ParameterizedTest
  @ValueSource(strings = { "H_0", "H_1" })
  void aHashIndexAnswersTheCommittedRecordBesideThePendingDuplicate(final String bucket) {
    database.transaction(() -> {
      final DocumentType type = database.getSchema().createDocumentType("H", 2);
      type.createProperty("k", Type.INTEGER);
      type.createTypeIndex(Schema.INDEX_TYPE.HASH, true, "k");
      database.newDocument("H").set("k", 2).set("tag", "old").save("H_0");
    });

    database.transaction(() -> {
      database.newDocument("H").set("k", 2).set("tag", "new").save(bucket);
      assertThat(tags("SELECT tag FROM H WHERE k = 2")).containsExactlyInAnyOrder("old", "new");
      try (final ResultSet rs = database.command("sql", "DELETE FROM H WHERE k = 2")) {
        assertThat(rs.next().<Number>getProperty("count").longValue()).isEqualTo(2L);
      }
    });
    assertThat(tags("SELECT tag FROM H WHERE k + 0 = 2")).isEmpty();
  }

  /**
   * The openCypher chain count pinned to the one vertex of a UNIQUE key looks the vertex up when it runs: with a pending duplicate
   * the key has two vertices, and the count walks the paths of both, as the row pipeline does.
   */
  @Test
  void theCountPinnedByAUniqueKeyCountsThePathsOfThePendingDuplicate() {
    database.transaction(() -> {
      database.getSchema().createVertexType("R", 2).createProperty("k", Type.STRING);
      database.getSchema().getType("R").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "k");
      database.getSchema().createVertexType("C");
      database.getSchema().createEdgeType("OF");
      database.command("opencypher", "CREATE (:C)-[:OF]->(:R {k: 'a'})").close();
    });

    final String counted = "MATCH (c:C)-[:OF]->(r:R {k: 'a'}) RETURN count(*) AS n";
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + counted)) {
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("seeded anchor: unique key R[k]");
    }

    database.transaction(() -> {
      database.command("opencypher", "CREATE (r:R {k: 'a'}) CREATE (:C)-[:OF]->(r) CREATE (:C)-[:OF]->(r)").close();
      assertThat(cypherCount("MATCH (c:C)-[:OF]->(r:R {k: 'a'}) RETURN sum(1) AS n")).isEqualTo(3L);
      assertThat(cypherCount(counted)).isEqualTo(3L);
      database.rollback();
    });

    assertThat(cypherCount(counted)).isEqualTo(1L);
  }

  private long cypherCount(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      final Number n = rs.next().getProperty("n");
      return n == null ? 0L : n.longValue();
    }
  }

  private List<Object> tags(final String sql) {
    final List<Object> tags = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext())
        tags.add(rs.next().getProperty("tag"));
    }
    return tags;
  }
}
