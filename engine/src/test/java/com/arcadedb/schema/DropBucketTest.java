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
package com.arcadedb.schema;

import com.arcadedb.TestHelper;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.DatabaseChecker;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import java.util.Collection;
import java.util.Map;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class DropBucketTest extends TestHelper {

  @Test
  void createDropCluster() {
    database.getSchema().createBucket("test");
    assertThat(database.getSchema().getBucketByName("test")).isNotNull();
    database.getSchema().dropBucket("test");
    assertThat(database.getSchema().existsBucket("test")).isFalse();
  }

  /*
   * {@code DROP BUCKET} of a bucket that was attached to a vertex type also drops the two edge-list buckets the type
   * made for it, as {@code DROP TYPE} does for the buckets of a vertex type. {@code CHECK DATABASE} then reports no unreferenced file.
   */

  // Regression: #14693
  @Test
  void dropBucketDropsItsEdgeListBuckets() {
    database.command("sql", "CREATE VERTEX TYPE V");
    database.command("sql", "CREATE BUCKET eb");
    database.command("sql", "ALTER TYPE V BUCKET +eb");
    assertThat(database.getSchema().existsBucket("eb_out_edges")).isTrue();
    assertThat(database.getSchema().existsBucket("eb_in_edges")).isTrue();

    database.command("sql", "ALTER TYPE V BUCKET -eb");
    database.command("sql", "DROP BUCKET eb");

    assertThat(database.getSchema().existsBucket("eb_out_edges")).isFalse();
    assertThat(database.getSchema().existsBucket("eb_in_edges")).isFalse();
    assertNoUnreferencedFile();

    // the name can be used again, also by another vertex type
    database.command("sql", "CREATE BUCKET eb");
    database.command("sql", "CREATE VERTEX TYPE W");
    database.command("sql", "ALTER TYPE W BUCKET +eb");
    assertThat(database.getSchema().existsBucket("eb_out_edges")).isTrue();
    assertNoUnreferencedFile();
  }

  // Regression: #14693
  /** The detached bucket keeps its edge-list buckets, but the type no longer counts them among its involved buckets. */
  @Test
  void detachedEdgeListBucketsLeaveTheInvolvedBucketsOfTheType() {
    database.command("sql", "CREATE VERTEX TYPE V");
    database.command("sql", "CREATE BUCKET eb");
    database.command("sql", "ALTER TYPE V BUCKET +eb");
    assertThat(involvedBucketNames("V")).contains("eb_out_edges", "eb_in_edges");

    database.command("sql", "ALTER TYPE V BUCKET -eb");

    assertThat(involvedBucketNames("V")).doesNotContain("eb", "eb_out_edges", "eb_in_edges");
    assertThat(database.getSchema().existsBucket("eb_out_edges")).isTrue();
  }

  // Regression: #14693
  @Test
  void dropAfterAReopen() {
    database.command("sql", "CREATE VERTEX TYPE V");
    database.command("sql", "CREATE BUCKET eb");
    database.command("sql", "ALTER TYPE V BUCKET +eb");
    database.command("sql", "ALTER TYPE V BUCKET -eb");

    reopenDatabase();
    database.command("sql", "DROP BUCKET eb");

    assertThat(database.getSchema().existsBucket("eb_out_edges")).isFalse();
    assertThat(database.getSchema().existsBucket("eb_in_edges")).isFalse();
    assertNoUnreferencedFile();
  }

  // Regression: #14693
  /** A bucket with the name of an edge-list bucket that a type owns is user data: it stays. */
  @Test
  void bucketOwnedByATypeStays() {
    database.command("sql", "CREATE BUCKET eb");
    database.command("sql", "CREATE BUCKET eb_out_edges");
    database.command("sql", "CREATE DOCUMENT TYPE D BUCKET eb_out_edges");
    database.transaction(() -> database.command("sql", "INSERT INTO D SET x = 1"));

    database.command("sql", "DROP BUCKET eb");

    assertThat(database.getSchema().existsBucket("eb_out_edges")).isTrue();
    assertThat(database.countType("D", false)).isEqualTo(1L);
  }

  // Regression: #14693
  /**
   * A bucket with the name of an edge-list bucket that no type owns any longer, but that holds the records of the type it was
   * detached from, is user data too: only its name says it is an edge-list bucket.
   */
  @Test
  void unownedBucketHoldingDocumentsStays() {
    database.command("sql", "CREATE BUCKET eb");
    database.command("sql", "CREATE BUCKET eb_out_edges");
    database.command("sql", "CREATE BUCKET eb_in_edges");
    database.command("sql", "CREATE DOCUMENT TYPE D");
    database.command("sql", "ALTER TYPE D BUCKET +eb_out_edges");
    database.transaction(() -> database.newDocument("D").set("x", 1).save("eb_out_edges"));
    database.command("sql", "ALTER TYPE D BUCKET -eb_out_edges");

    database.command("sql", "DROP BUCKET eb");

    // the one with the records stays, the empty one goes: it holds nothing to lose
    assertThat(database.getSchema().existsBucket("eb_out_edges")).isTrue();
    assertThat(database.getSchema().existsBucket("eb_in_edges")).isFalse();

    database.command("sql", "ALTER TYPE D BUCKET +eb_out_edges");
    assertThat(database.countBucket("eb_out_edges")).isEqualTo(1L);
    assertNoUnreferencedFile();
  }

  // Regression: #14693
  /**
   * Detaching a bucket of a vertex type that has an index drops the sub-index of the bucket, which can rebuild the bucket maps
   * while the edge-list buckets still answer to the type: they must not be taken for buckets in use by the drop that follows.
   */
  @Test
  void dropBucketOfAnIndexedVertexType() {
    database.command("sql", "CREATE VERTEX TYPE V");
    database.command("sql", "CREATE PROPERTY V.id INTEGER");
    database.command("sql", "CREATE INDEX ON V (id) UNIQUE");
    database.command("sql", "CREATE BUCKET eb");
    database.command("sql", "ALTER TYPE V BUCKET +eb");
    database.transaction(() -> database.newVertex("V").set("id", 1).save("eb"));

    database.command("sql", "ALTER TYPE V BUCKET -eb");
    assertThat(involvedBucketNames("V")).doesNotContain("eb", "eb_out_edges", "eb_in_edges");

    database.command("sql", "DROP BUCKET eb");

    assertThat(database.getSchema().existsBucket("eb_out_edges")).isFalse();
    assertThat(database.getSchema().existsBucket("eb_in_edges")).isFalse();
    assertNoUnreferencedFile();
  }

  // Regression: #14693
  /** The edge lists of the vertices of the dropped bucket go with it, and a bucket created under the same name starts without them. */
  @Test
  void dropBucketHoldingVerticesWithEdges() {
    database.command("sql", "CREATE VERTEX TYPE V");
    database.command("sql", "CREATE EDGE TYPE E");
    database.command("sql", "CREATE BUCKET eb");
    database.command("sql", "ALTER TYPE V BUCKET +eb");
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("V").save("eb");
      final MutableVertex b = database.newVertex("V").save("eb");
      a.newEdge("E", b);
      b.newEdge("E", a);
    });
    assertThat(database.countBucket("eb_out_edges")).isGreaterThan(0L);
    assertThat(database.countBucket("eb_in_edges")).isGreaterThan(0L);

    database.command("sql", "ALTER TYPE V BUCKET -eb");
    database.command("sql", "DROP BUCKET eb");

    assertThat(database.getSchema().existsBucket("eb_out_edges")).isFalse();
    assertThat(database.getSchema().existsBucket("eb_in_edges")).isFalse();
    assertNoUnreferencedFile();

    // DROP BUCKET takes the vertices and leaves the edge records that connected them, as it did before: they go here, so that the
    // integrity check at the end of the test judges what the drop of the bucket is answerable for
    database.command("sql", "DROP TYPE E UNSAFE");

    database.command("sql", "CREATE BUCKET eb");
    database.command("sql", "ALTER TYPE V BUCKET +eb");
    assertThat(database.countBucket("eb_out_edges")).isZero();
    assertThat(database.countBucket("eb_in_edges")).isZero();
    database.transaction(() -> {
      final MutableVertex c = database.newVertex("V").save("eb");
      assertThat(c.countEdges(Vertex.DIRECTION.BOTH, null)).isZero();
    });
    assertNoUnreferencedFile();
  }

  private String[] involvedBucketNames(final String typeName) {
    return database.getSchema().getType(typeName).getInvolvedBuckets().stream().map(Bucket::getName).toArray(String[]::new);
  }

  @SuppressWarnings("unchecked")
  private void assertNoUnreferencedFile() {
    final Map<String, Object> result = new DatabaseChecker(database).setVerboseLevel(0).check();
    assertThat((Collection<String>) result.get("unreferencedFiles")).isEmpty();
  }
}
