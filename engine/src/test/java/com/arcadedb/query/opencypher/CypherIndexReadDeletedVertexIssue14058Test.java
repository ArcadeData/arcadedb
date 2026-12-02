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
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14058, without a race to win: a read answered by an index names records, and a commit that deletes one of them after the
 * index answered leaves an entry with no record behind. The read skips it, as it would not have found it had the commit come
 * first, instead of failing with a {@code RecordNotFoundException} (404).
 * <p>
 * The delete is committed between two batches of one read: the first batch opens the index cursor, which holds the entries of the
 * pages it read, then the vertices not served yet are deleted, then the read goes on. The same read through a label scan never
 * sees the deleted vertices, so every shape below has to answer what the label scan answers: the range scan, the seek (a key with more
 * entries than one consistent lookup serves, the leading property of a composite key), the index join and the MATCH NODE step.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherIndexReadDeletedVertexIssue14058Test extends TestHelper {
  /** Vertices that carry the sought key: more than a batch (100 rows) and than ConsistentKeyLookup serves in one state (256 entries). */
  private static final int  TARGET     = 1_000;
  /** Vertices that carry another key, so that the index is what serves the read and not a scan of the label. */
  private static final int  BACKGROUND = 20_000;
  /** The vertices of the target with an id from here on are deleted while the read is under way. */
  private static final int  KEEP       = 500;
  private static final long KEY        = 7L;

  @Test
  void aRangeReadSkipsAVertexDeletedAfterTheIndexAnswered() {
    populate("p");
    final String query = "MATCH (n:L) WHERE n.p >= 7 AND n.p < 8 RETURN n.id AS id";

    assertThat(plan(query)).contains("NodeIndexRangeScan");
    assertSkipsTheDeleted(readDeletingMidway(query));
  }

  @Test
  void aSeekOfAKeyWithManyEntriesSkipsAVertexDeletedAfterTheIndexAnswered() {
    populate("p");
    final String query = "MATCH (n:L) WHERE n.p = 7 RETURN n.id AS id";

    assertThat(plan(query)).contains("NodeIndexSeek");
    assertSkipsTheDeleted(readDeletingMidway(query));
  }

  @Test
  void aSeekOfTheLeadingPropertyOfACompositeKeySkipsAVertexDeletedAfterTheIndexAnswered() {
    populate("p", "q");
    final String query = "MATCH (n:L) WHERE n.p = 7 RETURN n.id AS id";

    assertThat(plan(query)).contains("NodeIndexSeek");
    assertSkipsTheDeleted(readDeletingMidway(query));
  }

  @Test
  void anIndexJoinSkipsAVertexDeletedAfterTheIndexAnswered() {
    populate("p");
    database.getSchema().createVertexType("A");
    database.transaction(() -> database.newVertex("A").set("p", KEY).save());
    final String query = "MATCH (a:A), (n:L) WHERE n.p = a.p RETURN n.id AS id";

    assertThat(plan(query)).contains("IndexNestedLoopJoin");
    assertSkipsTheDeleted(readDeletingMidway(query));
  }

  @Test
  void anOptionalMatchOfAnIndexedPropertySkipsAVertexDeletedAfterTheIndexAnswered() {
    populate("p");
    // an OPTIONAL MATCH is not planned by the cost-based optimizer: its MATCH NODE step reads the index itself
    final String query = "OPTIONAL MATCH (n:L {p: 7}) RETURN n.id AS id";

    assertThat(plan(query)).contains("MATCH NODE (n:L)").contains("[index: L[p]]");
    assertSkipsTheDeleted(readDeletingMidway(query));
  }

  /** What the reads must answer: every vertex that is still there, once, and not the ones deleted before they were loaded. */
  private static void assertSkipsTheDeleted(final List<Long> ids) {
    final Set<Long> distinct = new HashSet<>(ids);
    assertThat(distinct).as("no vertex is served twice").hasSameSizeAs(ids);
    for (long id = 1; id < KEEP; id++)
      assertThat(distinct).as("the vertex %d is still there", id).contains(id);
    assertThat(ids).as("the vertices deleted before they were loaded are not rows").hasSizeLessThan(TARGET);
  }

  /**
   * Opens the read, takes its first row, which reads a batch and so opens the index cursor, deletes the vertices at the end of the
   * range in another transaction, and takes the remaining rows.
   */
  private List<Long> readDeletingMidway(final String query) {
    final List<Long> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      ids.add(rs.next().<Number>getProperty("id").longValue());
      database.transaction(() -> database.command("opencypher", "MATCH (n:L) WHERE n.id >= " + KEEP + " AND n.id <= " + TARGET + " DELETE n").close());
      while (rs.hasNext())
        ids.add(rs.next().<Number>getProperty("id").longValue());
    }
    return ids;
  }

  private void populate(final String... indexedProperties) {
    database.getSchema().createVertexType("L");
    database.getSchema().getType("L").createProperty("id", Type.LONG);
    for (final String property : indexedProperties)
      database.getSchema().getType("L").createProperty(property, Type.LONG);
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "L", indexedProperties);

    database.transaction(() -> {
      for (int i = 1; i <= TARGET; i++)
        database.newVertex("L").set("id", i).set("p", KEY).set("q", i).save();
      for (int i = 1; i <= BACKGROUND; i++)
        database.newVertex("L").set("id", TARGET + i).set("p", 1_000L + i).set("q", i).save();
    });
  }

  private String plan(final String query) {
    try (final ResultSet rs = database.query("opencypher", "PROFILE " + query)) {
      while (rs.hasNext())
        rs.next();
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }
}
