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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.engine.Bucket;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.InternalBucketNaming;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;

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
   * the missing edge lists (issue #14752).
   */
  @Test
  void dropEdgeListBucketOfAVertexTypeIsRefused() {
    final Schema schema = database.getSchema();
    final String vertexBucket = createPersonsWithAnEdge();

    for (final String edgeListBucket : new String[] { InternalBucketNaming.outEdgesBucketName(vertexBucket),
        InternalBucketNaming.inEdgesBucketName(vertexBucket) }) {
      assertThatThrownBy(() -> database.command("sql", "DROP BUCKET `" + edgeListBucket + "`")).isInstanceOf(InvalidArgumentException.class)
          .hasMessageContaining(edgeListBucket).hasMessageContaining("'Person'").hasMessageContaining("DROP TYPE Person");
      assertThat(schema.existsBucket(edgeListBucket)).isTrue();

      // the same bucket selected by its id
      final int bucketId = schema.getBucketByName(edgeListBucket).getFileId();
      assertThatThrownBy(() -> database.command("sql", "DROP BUCKET " + bucketId)).isInstanceOf(InvalidArgumentException.class)
          .hasMessageContaining("'Person'");
      assertThat(schema.existsBucket(edgeListBucket)).isTrue();
    }

    assertEdgesAreIntact();
  }

  /** {@code IF EXISTS} only forgives a bucket that is not there: it does not turn the refusal into a silent drop. */
  @Test
  void dropEdgeListBucketIfExistsIsRefused() {
    final String edgeListBucket = InternalBucketNaming.outEdgesBucketName(createPersonsWithAnEdge());

    assertThatThrownBy(() -> database.command("sql", "DROP BUCKET `" + edgeListBucket + "` IF EXISTS")).isInstanceOf(
        InvalidArgumentException.class).hasMessageContaining("'Person'");

    assertEdgesAreIntact();
  }

  /** The stripe buckets of a promoted vertex hold the edge chunks of a super node: the type keeps them, as it keeps the edge lists. */
  @Test
  void dropStripeBucketOfAPromotedVertexIsRefused() {
    final Schema schema = database.getSchema();
    schema.createVertexType("Person", 1);
    schema.createEdgeType("Likes");
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, 16);

    final RID[] hub = new RID[1];
    database.transaction(() -> {
      final MutableVertex hubVertex = database.newVertex("Person").set("name", "hub").save();
      hub[0] = hubVertex.getIdentity();
      for (int i = 0; i < 200; i++)
        database.newVertex("Person").set("name", "fan" + i).save().newEdge("Likes", hubVertex);
    });
    final String stripe = InternalBucketNaming.superNodeStripeBucketName("Person", 0);
    assertThat(schema.existsBucket(stripe)).as("the hub is promoted").isTrue();

    assertThatThrownBy(() -> database.command("sql", "DROP BUCKET `" + stripe + "`")).isInstanceOf(InvalidArgumentException.class)
        .hasMessageContaining(stripe).hasMessageContaining("'Person'");

    assertThat(schema.existsBucket(stripe)).isTrue();
    database.transaction(() -> assertThat(hub[0].asVertex().countEdges(Vertex.DIRECTION.IN, "Likes")).isEqualTo(200));
  }

  /** The paired bucket of EXTERNAL values holds the values the records of the type point to. */
  @Test
  void dropPairedBucketOfExternalValuesIsRefused() {
    final Schema schema = database.getSchema();
    final DocumentType type = schema.createDocumentType("Doc", 1);
    type.createProperty("blob", Type.STRING).setExternal(true);
    final String paired = InternalBucketNaming.externalPropertyBucketName(type.getBuckets(false).getFirst().getName());

    final RID[] saved = new RID[1];
    database.transaction(() -> saved[0] = database.newDocument("Doc").set("blob", "kept value").save().getIdentity());
    assertThat(schema.existsBucket(paired)).isTrue();

    assertThatThrownBy(() -> database.command("sql", "DROP BUCKET `" + paired + "`")).isInstanceOf(InvalidArgumentException.class)
        .hasMessageContaining(paired).hasMessageContaining("'Doc'").hasMessageContaining("DROP TYPE Doc");

    assertThat(schema.existsBucket(paired)).isTrue();
    database.transaction(() -> assertThat(saved[0].asDocument().getString("blob")).isEqualTo("kept value"));
  }

  /**
   * A vertex bucket detached from its type keeps its vertices, and they still point into its edge-list buckets, which no type keeps
   * any more (issue #14693): those buckets are refused as long as the vertex bucket holds records (issue #15495), and go with the
   * vertex bucket when it is dropped.
   */
  @Test
  void dropEdgeListBucketOfADetachedVertexBucketIsRefused() {
    final String detached = createConnectedPersonsInADetachedBucket();
    final String outEdges = InternalBucketNaming.outEdgesBucketName(detached);
    final String inEdges = InternalBucketNaming.inEdgesBucketName(detached);
    final long segments = database.countBucket(outEdges);
    assertThat(segments).isPositive();

    assertThatThrownBy(() -> database.command("sql", "DROP BUCKET `" + outEdges + "`")).isInstanceOf(InvalidArgumentException.class)
        .hasMessageContaining(outEdges).hasMessageContaining("'" + detached + "'").hasMessageContaining("DROP BUCKET " + detached);
    assertThatThrownBy(() -> database.command("sql", "DROP BUCKET `" + inEdges + "`")).isInstanceOf(InvalidArgumentException.class)
        .hasMessageContaining(inEdges).hasMessageContaining("'" + detached + "'");

    assertThat(database.getSchema().existsBucket(outEdges)).isTrue();
    assertThat(database.getSchema().existsBucket(inEdges)).isTrue();
    assertThat(database.countBucket(outEdges)).isEqualTo(segments);
    assertDetachedEdgesAreIntact(detached);

    // dropping the vertex bucket takes its edge-list buckets with it (issue #14693). The edge type goes first, so no edge record is
    // left pointing at the dropped vertices
    database.getSchema().dropType("Knows");
    database.getSchema().dropType("Person");
    database.command("sql", "DROP BUCKET `" + detached + "`").close();
    assertThat(database.getSchema().existsBucket(detached)).isFalse();
    assertThat(database.getSchema().existsBucket(outEdges)).isFalse();
    assertThat(database.getSchema().existsBucket(inEdges)).isFalse();
  }

  /** The same refusal once a reopen rebuilt the schema, which never listed the edge lists of a detached bucket (issue #15495). */
  @Test
  void dropEdgeListBucketOfADetachedVertexBucketIsRefusedAfterReopen() {
    final String detached = createConnectedPersonsInADetachedBucket();
    final String outEdges = InternalBucketNaming.outEdgesBucketName(detached);
    final long segments = database.countBucket(outEdges);

    reopenDatabase();

    assertThat(database.getSchema().getInvolvedTypeByBucketId(database.getSchema().getBucketByName(outEdges).getFileId())).isNull();
    assertThatThrownBy(() -> database.command("sql", "DROP BUCKET `" + outEdges + "`")).isInstanceOf(InvalidArgumentException.class)
        .hasMessageContaining(outEdges).hasMessageContaining("'" + detached + "'");

    assertThat(database.countBucket(outEdges)).isEqualTo(segments);
    assertDetachedEdgesAreIntact(detached);
  }

  /** TRUNCATE BUCKET of the edge-list bucket of a detached vertex bucket lost the edges the same way (issue #15495). */
  @Test
  void truncateEdgeListBucketOfADetachedVertexBucketIsRefused() {
    final String detached = createConnectedPersonsInADetachedBucket();
    final String outEdges = InternalBucketNaming.outEdgesBucketName(detached);
    final long segments = database.countBucket(outEdges);

    assertThatThrownBy(() -> database.command("sql", "TRUNCATE BUCKET `" + outEdges + "`")).isInstanceOf(InvalidArgumentException.class)
        .hasMessageContaining(outEdges).hasMessageContaining("'" + detached + "'");
    assertThatThrownBy(() -> database.command("sql", "TRUNCATE BUCKET `" + outEdges + "` UNSAFE"))
        .isInstanceOf(InvalidArgumentException.class);

    assertThat(database.countBucket(outEdges)).isEqualTo(segments);
    assertDetachedEdgesAreIntact(detached);
  }

  /** Once its vertex bucket is empty no record points into the edge-list bucket, which is then an ordinary bucket again. */
  @Test
  void dropEdgeListBucketOfAnEmptyDetachedVertexBucketIsAllowed() {
    final String detached = createConnectedPersonsInADetachedBucket();
    final String outEdges = InternalBucketNaming.outEdgesBucketName(detached);

    database.command("sql", "TRUNCATE BUCKET `" + detached + "`").close();
    assertThat(database.countBucket(detached)).isZero();

    database.command("sql", "DROP BUCKET `" + outEdges + "`").close();
    assertThat(database.getSchema().existsBucket(outEdges)).isFalse();
  }

  /** Two connected Person vertices saved into the second bucket of the type, which is then detached: answers its name. */
  private String createConnectedPersonsInADetachedBucket() {
    final Schema schema = database.getSchema();
    final DocumentType person = schema.createVertexType("Person", 2);
    schema.createEdgeType("Knows");
    final Bucket detached = person.getBuckets(false).get(1);

    database.transaction(() -> {
      final MutableVertex a = database.newVertex("Person").set("name", "a").save(detached.getName());
      final MutableVertex b = database.newVertex("Person").set("name", "b").save(detached.getName());
      a.newEdge("Knows", b);
    });

    person.removeBucket(detached);
    assertThat(schema.getTypeByBucketId(detached.getFileId())).isNull();
    assertThat(schema.getInvolvedTypeByBucketId(schema.getBucketByName(InternalBucketNaming.outEdgesBucketName(detached.getName()))
        .getFileId())).isNull();
    return detached.getName();
  }

  /** The vertices of the detached bucket still reach each other through their edge lists. */
  private void assertDetachedEdgesAreIntact(final String detached) {
    database.transaction(() -> {
      final long[] edges = new long[1];
      database.scanBucket(detached, record -> {
        final Vertex v = record.asVertex();
        if ("a".equals(v.getString("name")))
          edges[0] = v.countEdges(Vertex.DIRECTION.OUT, null);
        return true;
      });
      assertThat(edges[0]).isEqualTo(1);
    });
  }

  /** A bucket that only happens to end like an edge-list bucket, with no vertex bucket behind the name, is an ordinary bucket. */
  @Test
  void dropBucketNamedLikeAnEdgeListBucketWithoutAnOwnerIsAllowed() {
    final Schema schema = database.getSchema();
    schema.createBucket("Orphan_0_out_edges");

    database.command("sql", "DROP BUCKET Orphan_0_out_edges").close();

    assertThat(schema.existsBucket("Orphan_0_out_edges")).isFalse();
  }

  /** Two vertices of type Person, in one bucket, joined by a Knows edge: answers the name of their bucket. */
  private String createPersonsWithAnEdge() {
    final Schema schema = database.getSchema();
    schema.createVertexType("Person", 1);
    schema.createEdgeType("Knows");
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("Person").set("name", "a").save();
      final MutableVertex b = database.newVertex("Person").set("name", "b").save();
      a.newEdge("Knows", b);
    });
    return schema.getType("Person").getBuckets(false).getFirst().getName();
  }

  private void assertEdgesAreIntact() {
    try (final ResultSet rs = database.query("sql", "SELECT out('Knows').size() AS n FROM Person WHERE name = 'a'")) {
      assertThat(rs.next().<Number>getProperty("n").intValue()).isEqualTo(1);
    }
    try (final ResultSet rs = database.query("sql", "SELECT in('Knows').size() AS n FROM Person WHERE name = 'b'")) {
      assertThat(rs.next().<Number>getProperty("n").intValue()).isEqualTo(1);
    }
    try (final ResultSet rs = database.command("sql", "CHECK DATABASE")) {
      assertThat(rs.next().<Number>getProperty("totalErrors").longValue()).isZero();
    }
  }
}
