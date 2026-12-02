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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.engine.Bucket;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.schema.InternalBucketNaming;
import com.arcadedb.schema.Schema;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class DropBucketStatementExecutionTest extends TestHelper {
  @Test
  void dropBucketWithExistentType() {
    final String className = "testPlain";
    final Schema schema = database.getSchema();
    schema.createDocumentType(className);

    assertThat(schema.getType(className)).isNotNull();

    for (Bucket bucket : database.getSchema().getType(className).getBuckets(false)) {
      assertThatThrownBy(() -> database.command("sql", "drop bucket " + bucket.getName())).isInstanceOf(CommandExecutionException.class);

      database.command("sql", "alter type " + className + " bucket -" + bucket.getName());

      final ResultSet result = database.command("sql", "drop bucket " + bucket.getName());
      assertThat(result.hasNext()).isTrue();
      final Result next = result.next();
      assertThat(next.<String>getProperty("operation")).isEqualTo("drop bucket");
      assertThat(result.hasNext()).isFalse();
      result.close();

      assertThat(schema.existsBucket(bucket.getName())).isFalse();
    }
  }

  /**
   * The {@code _out_edges} / {@code _in_edges} buckets of a vertex type belong to no type, but every vertex of the type points into
   * them: dropping one used to be accepted, after which the traversals answered fewer edges than exist and CHECK DATABASE reported
   * the missing edge lists.
   */
  @Test
  void dropEdgeListBucketOfAVertexTypeIsRefused() {
    final Schema schema = database.getSchema();
    schema.createVertexType("Person");
    schema.createEdgeType("Knows");
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("Person").set("name", "a").save();
      final MutableVertex b = database.newVertex("Person").set("name", "b").save();
      a.newEdge("Knows", b).save();
    });

    final String vertexBucket = schema.getType("Person").getBuckets(false).get(0).getName();
    for (final String edgeListBucket : new String[] { InternalBucketNaming.outEdgesBucketName(vertexBucket),
        InternalBucketNaming.inEdgesBucketName(vertexBucket) }) {
      assertThatThrownBy(() -> database.command("sql", "DROP BUCKET " + edgeListBucket)).isInstanceOf(InvalidArgumentException.class)
          .hasMessageContaining(edgeListBucket).hasMessageContaining("Person");
      assertThat(schema.existsBucket(edgeListBucket)).isTrue();
    }

    try (final ResultSet rs = database.query("sql", "SELECT out('Knows').size() AS n FROM Person WHERE name = 'a'")) {
      assertThat(rs.next().<Number>getProperty("n").intValue()).isEqualTo(1);
    }
    try (final ResultSet rs = database.command("sql", "CHECK DATABASE")) {
      assertThat(rs.next().<Number>getProperty("totalErrors").intValue()).isZero();
    }
  }

  /** A bucket that only happens to end like an edge-list bucket, with no vertex bucket behind the name, is an ordinary bucket. */
  @Test
  void dropBucketNamedLikeAnEdgeListBucketWithoutAnOwnerIsAllowed() {
    final Schema schema = database.getSchema();
    schema.createBucket("Orphan_0_out_edges");

    database.command("sql", "DROP BUCKET Orphan_0_out_edges").close();

    assertThat(schema.existsBucket("Orphan_0_out_edges")).isFalse();
  }
}
