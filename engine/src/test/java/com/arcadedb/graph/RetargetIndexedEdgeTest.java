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
package com.arcadedb.graph;

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Re-pointing an edge ({@code UPDATE E SET @in = ...}, {@code edge.set("@in", ...)}, issue #9799) on an edge type that has an index: the SQL
 * statement saves the record it updated, and that save used to fail with "Cannot read original buffer for record" because
 * {@code GraphEngine.moveEdge} left the instance with no image to diff the indexed properties against.
 */
class RetargetIndexedEdgeTest extends TestHelper {
  private RID x;
  private RID y;
  private RID z;

  @BeforeEach
  void createGraph() {
    database.command("sql", "CREATE VERTEX TYPE V").close();
    database.command("sql", "CREATE EDGE TYPE U UNIQUE").close();
    database.command("sql", "CREATE EDGE TYPE P").close();
    database.command("sql", "CREATE PROPERTY P.w INTEGER").close();
    database.command("sql", "CREATE INDEX ON P (w) NOTUNIQUE").close();
    database.transaction(() -> {
      x = database.newVertex("V").set("id", 1).save().getIdentity();
      y = database.newVertex("V").set("id", 2).save().getIdentity();
      z = database.newVertex("V").set("id", 3).save().getIdentity();
    });
  }

  private long count(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  private long uniqueEntries(final RID out, final RID in) {
    long n = 0;
    final IndexCursor cursor = database.getSchema().getIndexByName("U[@out,@in]").get(new Object[] { out, in });
    // ONLY A NON-NULL next() IS AN ENTRY: hasNext() IS OPTIMISTIC ON AN LSM CURSOR
    while (cursor.hasNext())
      if (cursor.next() != null)
        ++n;
    return n;
  }

  private void assertDatabaseIsConsistent() {
    try (final ResultSet rs = database.command("sql", "CHECK DATABASE")) {
      final Result result = rs.next();
      assertThat(result.<Number>getProperty("totalErrors").intValue()).as("CHECK DATABASE: %s", result).isZero();
      assertThat(result.<Number>getProperty("orphanedExternalRecords").longValue()).as("CHECK DATABASE: %s", result).isZero();
    }
  }

  /**
   * An edge type {@code X} with a UNIQUE endpoint index and an EXTERNAL property, and three vertices of a one-bucket type whose
   * positions take a different number of bytes in the edge's compressed endpoint prefix: {@code [near, far0, far]}, far0 at
   * position 1 and far at position 299. The prefix is variable-length, so where the properties of the replacement start is not
   * where they started in the record it replaced.
   */
  private RID[] createEdgeWithAnExternalProperty(final String blob) {
    database.command("sql", "CREATE VERTEX TYPE N BUCKETS 1").close();
    database.command("sql", "CREATE EDGE TYPE X UNIQUE").close();
    database.getSchema().getType("X").createProperty("blob", Type.STRING).setExternal(true);

    final RID[] rids = new RID[3];
    database.transaction(() -> {
      final RID[] all = new RID[300];
      for (int i = 0; i < all.length; i++)
        all[i] = database.newVertex("N").set("i", i).save().getIdentity();
      rids[0] = all[0];
      rids[1] = all[1];
      rids[2] = all[all.length - 1];
      all[0].asVertex().newEdge("X", all[1], "blob", blob);
    });
    return rids;
  }

  @Test
  void sqlUpdateOfTheEndpointOfAnEdgeOfAUniqueType() {
    database.transaction(() -> x.asVertex().newEdge("U", y, "w", 1));

    database.transaction(() -> database.command("sql", "UPDATE U SET @in = " + z + " WHERE @out = " + x).close());

    assertThat(count("SELECT count(*) AS c FROM U WHERE @out = " + x + " AND @in = " + z)).isEqualTo(1L);
    assertThat(count("SELECT count(*) AS c FROM U WHERE @in = " + y)).isZero();
    assertThat(x.asVertex().countEdges(Vertex.DIRECTION.OUT, "U")).isEqualTo(1L);
    assertThat(z.asVertex().countEdges(Vertex.DIRECTION.IN, "U")).isEqualTo(1L);
    assertThat(y.asVertex().countEdges(Vertex.DIRECTION.IN, "U")).isZero();
    // THE UNIQUE KEY MOVED WITH THE EDGE
    assertThat(uniqueEntries(x, z)).isEqualTo(1L);
    assertThat(uniqueEntries(x, y)).isZero();
    database.transaction(() -> x.asVertex().newEdge("U", y, "w", 2));
    assertThatThrownBy(() -> database.transaction(() -> x.asVertex().newEdge("U", z, "w", 3))).isInstanceOf(DuplicatedKeyException.class);
    assertDatabaseIsConsistent();
  }

  @Test
  void sqlUpdateOfAnEdgeCreatedInTheSameTransaction() {
    database.transaction(() -> {
      x.asVertex().newEdge("U", y, "w", 1);
      database.command("sql", "UPDATE U SET @out = " + z + " WHERE @in = " + y).close();
    });

    assertThat(count("SELECT count(*) AS c FROM U WHERE @out = " + z + " AND @in = " + y)).isEqualTo(1L);
    assertThat(x.asVertex().countEdges(Vertex.DIRECTION.OUT, "U")).isZero();
    assertThat(z.asVertex().countEdges(Vertex.DIRECTION.OUT, "U")).isEqualTo(1L);
    assertThat(uniqueEntries(z, y)).isEqualTo(1L);
    assertThat(uniqueEntries(x, y)).isZero();
    assertDatabaseIsConsistent();
  }

  @Test
  void sqlUpdateOfAnEndpointAndAnIndexedPropertyTogether() {
    database.transaction(() -> x.asVertex().newEdge("P", y, "w", 1));

    database.transaction(() -> database.command("sql", "UPDATE P SET @in = " + z + ", w = 7 WHERE @out = " + x).close());

    assertThat(count("SELECT count(*) AS c FROM P WHERE w = 7")).isEqualTo(1L);
    assertThat(count("SELECT count(*) AS c FROM P WHERE w = 1")).isZero();
    assertThat(count("SELECT count(*) AS c FROM P WHERE @in = " + z + " AND @out = " + x)).isEqualTo(1L);
    assertThat(y.asVertex().countEdges(Vertex.DIRECTION.IN, "P")).isZero();
    assertThat(z.asVertex().countEdges(Vertex.DIRECTION.IN, "P")).isEqualTo(1L);
    assertDatabaseIsConsistent();
  }

  @Test
  void javaSetOfTheEndpointFollowedBySaveOnAnIndexedType() {
    final RID[] created = new RID[1];
    database.transaction(() -> created[0] = x.asVertex().newEdge("P", y, "w", 1).getIdentity());
    final RID edge = created[0];

    database.transaction(() -> {
      final MutableEdge e = edge.asEdge().modify();
      e.set("@in", z).set("w", 5).save();
    });

    assertThat(count("SELECT count(*) AS c FROM P WHERE w = 5 AND @in = " + z)).isEqualTo(1L);
    assertThat(count("SELECT count(*) AS c FROM P WHERE w = 1")).isZero();
    assertDatabaseIsConsistent();
  }

  /**
   * Both endpoints in one statement move the same instance twice: the second move cleans up the first replacement, from the image
   * the instance was re-pointed at, so the UNIQUE key of the intermediate position is freed too.
   */
  @Test
  void sqlUpdateOfBothEndpointsMovesTheEdgeTwice() {
    database.transaction(() -> x.asVertex().newEdge("U", y, "w", 1));

    database.transaction(() -> database.command("sql", "UPDATE U SET @in = " + z + ", @out = " + y + " WHERE @out = " + x).close());

    assertThat(count("SELECT count(@rid) AS c FROM U")).isEqualTo(1L);
    assertThat(count("SELECT count(@rid) AS c FROM U WHERE @out = " + y + " AND @in = " + z)).isEqualTo(1L);
    assertThat(uniqueEntries(y, z)).isEqualTo(1L);
    assertThat(uniqueEntries(x, z)).isZero();
    assertThat(uniqueEntries(x, y)).isZero();
    database.transaction(() -> x.asVertex().newEdge("U", z, "w", 2));
    assertDatabaseIsConsistent();
  }

  /**
   * The save that follows the move re-serializes the record, and the serializer reuses the EXTERNAL records of the image the
   * instance holds. It finds them from where that image's properties start, which moved with the endpoint prefix.
   */
  @Test
  void sqlUpdateOfAnEndpointOfAnEdgeWithAnExternalProperty() {
    final String blob = "b".repeat(2048);
    final RID[] rids = createEdgeWithAnExternalProperty(blob);

    database.transaction(() -> database.command("sql", "UPDATE X SET @in = " + rids[2] + " WHERE @out = " + rids[0]).close());

    try (final ResultSet rs = database.query("sql", "SELECT blob FROM X WHERE @out = " + rids[0] + " AND @in = " + rids[2])) {
      assertThat(rs.next().<String>getProperty("blob")).isEqualTo(blob);
      assertThat(rs.hasNext()).isFalse();
    }
    assertThat(count("SELECT count(@rid) AS c FROM X")).isEqualTo(1L);
    assertDatabaseIsConsistent();
  }

  /** The same, with both endpoints moved in one statement: the second move cascades the EXTERNAL records of the first replacement. */
  @Test
  void sqlUpdateOfBothEndpointsOfAnEdgeWithAnExternalProperty() {
    final String blob = "b".repeat(2048);
    final RID[] rids = createEdgeWithAnExternalProperty(blob);

    database.transaction(() -> database.command("sql",
        "UPDATE X SET @in = " + rids[2] + ", @out = " + rids[1] + " WHERE @out = " + rids[0]).close());

    try (final ResultSet rs = database.query("sql", "SELECT blob FROM X WHERE @out = " + rids[1] + " AND @in = " + rids[2])) {
      assertThat(rs.next().<String>getProperty("blob")).isEqualTo(blob);
      assertThat(rs.hasNext()).isFalse();
    }
    assertThat(count("SELECT count(@rid) AS c FROM X")).isEqualTo(1L);
    assertDatabaseIsConsistent();
  }

  /** The Java API with an endpoint and the EXTERNAL property changed together, then saved. */
  @Test
  void javaSetOfTheEndpointAndAnExternalPropertyFollowedBySave() {
    final RID[] rids = createEdgeWithAnExternalProperty("b".repeat(2048));
    final String changed = "c".repeat(3000);

    database.transaction(() -> {
      final MutableEdge e = rids[0].asVertex().getEdges(Vertex.DIRECTION.OUT, "X").iterator().next().modify();
      e.set("@in", rids[2]).set("blob", changed).save();
    });

    try (final ResultSet rs = database.query("sql", "SELECT blob FROM X WHERE @out = " + rids[0] + " AND @in = " + rids[2])) {
      assertThat(rs.next().<String>getProperty("blob")).isEqualTo(changed);
      assertThat(rs.hasNext()).isFalse();
    }
    assertDatabaseIsConsistent();
  }
}
