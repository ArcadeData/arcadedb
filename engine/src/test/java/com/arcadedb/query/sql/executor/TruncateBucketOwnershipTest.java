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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.RID;
import com.arcadedb.engine.Bucket;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.graph.MutableEdgeSegment;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.StripeDirectory;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.InternalBucketNaming;
import com.arcadedb.schema.Type;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code TRUNCATE BUCKET} answers for the buckets of a type that the type keeps for its own use: the edge-list buckets of a vertex
 * bucket, the stripe buckets of a promoted vertex and the paired buckets of EXTERNAL values. They are not buckets a statement empties
 * on its own: the type that keeps them is emptied with {@code TRUNCATE TYPE}. A bucket no type owns or keeps is still truncated. The
 * records that store an edge list are removed with the vertex or the edge list that owns them, not by the RID they are named by.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class TruncateBucketOwnershipTest {
  private static final String PATH = "target/databases/TruncateBucketOwnershipTest";

  private static final int KNOWS = 3;
  private static final int LIKES = 2;

  private DatabaseFactory factory;
  private Database        database;
  private String          vertexBucket;
  private long            segmentsBefore;

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();

    database.getSchema().createVertexType("Person", 1);
    database.getSchema().createEdgeType("Knows");
    database.getSchema().createEdgeType("Likes");
    vertexBucket = database.getSchema().getType("Person").getBuckets(false).getFirst().getName();

    database.transaction(() -> {
      final MutableVertex a = database.newVertex("Person").set("name", "a").save();
      final MutableVertex b = database.newVertex("Person").set("name", "b").save();
      final MutableVertex c = database.newVertex("Person").set("name", "c").save();
      a.newEdge("Knows", b);
      a.newEdge("Knows", c);
      c.newEdge("Knows", a);
      b.newEdge("Likes", c);
      c.newEdge("Likes", b);
    });
    segmentsBefore = recordsIn(InternalBucketNaming.outEdgesBucketName(vertexBucket));
    assertThat(segmentsBefore).isPositive();
  }

  @AfterEach
  void tearDown() {
    unbindUser();
    if (database.isTransactionActive())
      database.rollback();
    database.drop();
    factory.close();
  }

  @ParameterizedTest
  @CsvSource({ "out,false", "out,true", "in,false", "in,true" })
  void edgeListBucketIsNotTruncatedByName(final String direction, final boolean unsafe) {
    final String bucketName = edgeListBucketName(direction);

    assertThatThrownBy(() -> database.command("sql", "TRUNCATE BUCKET `" + bucketName + "`" + (unsafe ? " UNSAFE" : "")).close())
        .isInstanceOf(InvalidArgumentException.class)
        .hasMessageContaining(bucketName)
        .hasMessageContaining("'Person'")
        .hasMessageContaining("TRUNCATE TYPE Person UNSAFE");

    assertEdgesAreIntact();
  }

  @ParameterizedTest
  @CsvSource({ "out,false", "out,true", "in,false", "in,true" })
  void edgeListBucketIsNotTruncatedById(final String direction, final boolean unsafe) {
    final int bucketId = database.getSchema().getBucketByName(edgeListBucketName(direction)).getFileId();

    assertThatThrownBy(() -> database.command("sql", "TRUNCATE BUCKET " + bucketId + (unsafe ? " UNSAFE" : "")).close())
        .isInstanceOf(InvalidArgumentException.class)
        .hasMessageContaining("'Person'");

    assertEdgesAreIntact();
  }

  @ParameterizedTest
  @CsvSource({ "out,false", "out,true", "in,false", "in,true" })
  void edgeListBucketIsNotTruncatedForAUserWithoutTheDeleteGrantOfTheEdgeType(final String direction, final boolean unsafe) {
    bindUserRefusing(SecurityDatabaseUser.ACCESS.DELETE_RECORD, "Knows");

    // the user really is refused on the edge type...
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "DELETE FROM Knows").close()))
        .isInstanceOf(SecurityException.class);

    // ...and the statement does not hand it a way around that
    final String bucketName = edgeListBucketName(direction);
    assertThatThrownBy(() -> database.command("sql", "TRUNCATE BUCKET `" + bucketName + "`" + (unsafe ? " UNSAFE" : "")).close())
        .isInstanceOf(InvalidArgumentException.class)
        .hasMessageContaining("'Person'");

    unbindUser();
    assertEdgesAreIntact();
  }

  @Test
  void stripeBucketsOfAPromotedVertexAreNotTruncated() {
    final RID hub = promotedHub(200);
    final String stripe = InternalBucketNaming.superNodeStripeBucketName("Person", 0);
    assertThat(database.getSchema().existsBucket(stripe)).as("the hub is promoted").isTrue();
    final long chunksBefore = recordsIn(stripe);

    for (final String suffix : new String[] { "", " UNSAFE" })
      assertThatThrownBy(() -> database.command("sql", "TRUNCATE BUCKET `" + stripe + "`" + suffix).close())
          .isInstanceOf(InvalidArgumentException.class)
          .hasMessageContaining(stripe)
          .hasMessageContaining("'Person'");

    assertThat(recordsIn(stripe)).isEqualTo(chunksBefore);
    database.transaction(() -> assertThat(hub.asVertex().countEdges(Vertex.DIRECTION.IN, "Likes")).isEqualTo(200));
  }

  @Test
  void pairedBucketOfExternalValuesIsNotTruncated() {
    final DocumentType type = database.getSchema().createDocumentType("Doc", 1);
    type.createProperty("blob", Type.STRING).setExternal(true);
    final String bucketName = type.getBuckets(false).getFirst().getName();
    final String paired = InternalBucketNaming.externalPropertyBucketName(bucketName);

    final RID[] saved = new RID[1];
    database.transaction(() -> saved[0] = database.newDocument("Doc").set("blob", "kept value").save().getIdentity());
    // the records of a paired bucket cannot be materialized by a scan, so its counter is what there is to compare
    final long valuesBefore = database.countBucket(paired);
    assertThat(valuesBefore).isPositive();

    for (final String suffix : new String[] { "", " UNSAFE" })
      assertThatThrownBy(() -> database.command("sql", "TRUNCATE BUCKET `" + paired + "`" + suffix).close())
          .isInstanceOf(InvalidArgumentException.class)
          .hasMessageContaining(paired)
          .hasMessageContaining("'Doc'")
          .hasMessageContaining("'TRUNCATE TYPE Doc'");

    assertThat(database.countBucket(paired)).isEqualTo(valuesBefore);
    database.transaction(() -> assertThat(saved[0].asDocument().getString("blob")).isEqualTo("kept value"));
  }

  @Test
  void bucketOfTheTypeIsStillTruncated() {
    assertThat(recordsIn(vertexBucket)).isEqualTo(3);

    database.command("sql", "TRUNCATE BUCKET `" + vertexBucket + "` UNSAFE").close();

    assertThat(recordsIn(vertexBucket)).isZero();
  }

  @Test
  void bucketDetachedFromItsTypeIsStillTruncated() {
    final DocumentType type = database.getSchema().createDocumentType("Parked", 2);
    final Bucket kept = type.getBuckets(false).get(0);
    final Bucket detached = type.getBuckets(false).get(1);
    database.transaction(() -> {
      for (int i = 0; i < 5; i++)
        database.newDocument("Parked").set("n", i).save(detached.getName());
    });
    assertThat(recordsIn(detached.getName())).isEqualTo(5);

    type.removeBucket(detached);
    assertThat(database.getSchema().getTypeByBucketId(detached.getFileId())).isNull();
    assertThat(database.getSchema().getInvolvedTypeByBucketId(detached.getFileId())).isNull();

    database.command("sql", "TRUNCATE BUCKET `" + detached.getName() + "`").close();

    assertThat(recordsIn(detached.getName())).isZero();
    assertThat(database.getSchema().existsBucket(kept.getName())).isTrue();
  }

  @Test
  void standaloneBucketIsStillTruncated() {
    database.getSchema().createBucket("Standalone");

    final ResultSet result = database.command("sql", "TRUNCATE BUCKET Standalone");
    assertThat(result.hasNext()).isTrue();
    result.close();
  }

  @Test
  void edgeListRecordsOfABucketNoTypeKeepsAreStillTruncated() {
    database.getSchema().createBucket("Leftover_out_edges");
    final DatabaseInternal internal = (DatabaseInternal) database;
    database.transaction(
        () -> internal.createRecord(new MutableEdgeSegment(internal, LocalDatabase.getNewEdgeListSize(0)), "Leftover_out_edges"));
    assertThat(recordsIn("Leftover_out_edges")).isEqualTo(1);

    database.command("sql", "TRUNCATE BUCKET Leftover_out_edges").close();

    assertThat(recordsIn("Leftover_out_edges")).isZero();
  }

  @Test
  void edgeListRecordNamedByItsRidIsNotDeleted() {
    bindUserRefusing(SecurityDatabaseUser.ACCESS.DELETE_RECORD, "Knows");
    final RID segment = firstRecordOf(InternalBucketNaming.outEdgesBucketName(vertexBucket));

    // the delete a protocol answers by RID, and the one a record answers for itself
    assertThatThrownBy(
        () -> database.transaction(() -> ((DatabaseInternal) database).deleteRecordReportingVeto(database.lookupByRID(segment, false))))
        .isInstanceOf(InvalidArgumentException.class)
        .hasMessageContaining(segment.toString())
        .hasMessageContaining("'Person'");
    assertThatThrownBy(() -> database.transaction(() -> database.lookupByRID(segment, true).delete()))
        .isInstanceOf(InvalidArgumentException.class);

    unbindUser();
    assertEdgesAreIntact();
  }

  @Test
  void stripeDirectoryNamedByItsRidIsNotDeleted() {
    final RID hub = promotedHub(200);
    final RID[] directory = new RID[1];
    database.transaction(() -> {
      directory[0] = ((VertexInternal) hub.asVertex()).getInEdgesHeadChunk();
      assertThat(database.lookupByRID(directory[0], true)).isInstanceOf(StripeDirectory.class);
    });

    assertThatThrownBy(
        () -> database.transaction(() -> ((DatabaseInternal) database).deleteRecordReportingVeto(database.lookupByRID(directory[0], true))))
        .isInstanceOf(InvalidArgumentException.class)
        .hasMessageContaining("'Person'");

    database.transaction(() -> {
      assertThat(database.existsRecord(directory[0])).isTrue();
      assertThat(hub.asVertex().countEdges(Vertex.DIRECTION.IN, "Likes")).isEqualTo(200);
    });
  }

  @Test
  void edgeListsGoWithTheVertexThatOwnsThem() {
    final String outEdges = InternalBucketNaming.outEdgesBucketName(vertexBucket);
    final String inEdges = InternalBucketNaming.inEdgesBucketName(vertexBucket);

    database.transaction(() -> database.command("sql", "DELETE FROM Person").close());

    assertThat(recordsIn(vertexBucket)).isZero();
    assertThat(recordsIn(outEdges)).isZero();
    assertThat(recordsIn(inEdges)).isZero();
    assertThat(recordsOf("Knows")).isZero();
    assertThat(recordsOf("Likes")).isZero();
  }

  @Test
  void edgeListsOfAPromotedVertexGoWithIt() {
    final RID hub = promotedHub(200);
    final String stripe = InternalBucketNaming.superNodeStripeBucketName("Person", 0);
    assertThat(recordsIn(stripe)).isPositive();

    database.transaction(() -> hub.asVertex().delete());

    assertThat(recordsIn(stripe)).isZero();
    // the edges of the hub went with it, the two between the other vertices are untouched
    assertThat(recordsOf("Likes")).isEqualTo(LIKES);
    database.transaction(() -> assertThat(database.existsRecord(hub)).isFalse());
  }

  /** A vertex with so many incoming edges that its edge list is promoted to the striped layout. */
  private RID promotedHub(final int fans) {
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, 16);

    final RID[] hub = new RID[1];
    database.transaction(() -> {
      final MutableVertex hubVertex = database.newVertex("Person").set("name", "hub").save();
      hub[0] = hubVertex.getIdentity();
      for (int i = 0; i < fans; i++)
        database.newVertex("Person").set("name", "fan" + i).save().newEdge("Likes", hubVertex);
    });
    return hub[0];
  }

  /** The records found by scanning the bucket: the cleanup asserted here is the physical one, not what a counter says. */
  private long recordsIn(final String bucketName) {
    final long[] found = new long[1];
    database.scanBucket(bucketName, record -> {
      ++found[0];
      return true;
    });
    return found[0];
  }

  /** The records of the type found by a query that reads them, counted by {@code count(@rid)}. */
  private long recordsOf(final String typeName) {
    try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS n FROM " + typeName)) {
      return ((Number) rs.next().getProperty("n")).longValue();
    }
  }

  private RID firstRecordOf(final String bucketName) {
    final RID[] first = new RID[1];
    database.scanBucket(bucketName, record -> {
      first[0] = record.getIdentity();
      return false;
    });
    assertThat(first[0]).isNotNull();
    return first[0];
  }

  private String edgeListBucketName(final String direction) {
    return "out".equals(direction) ?
        InternalBucketNaming.outEdgesBucketName(vertexBucket) :
        InternalBucketNaming.inEdgesBucketName(vertexBucket);
  }

  /** Every edge is still there, found from the vertices and counted in its own bucket, and the edge lists hold their segments. */
  private void assertEdgesAreIntact() {
    assertThat(recordsIn(InternalBucketNaming.outEdgesBucketName(vertexBucket))).isEqualTo(segmentsBefore);
    assertThat(recordsOf("Knows")).isEqualTo(KNOWS);
    assertThat(recordsOf("Likes")).isEqualTo(LIKES);

    database.transaction(() -> {
      long knows = 0;
      long likes = 0;
      final List<RID> vertices = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", "SELECT FROM Person")) {
        while (rs.hasNext())
          vertices.add(rs.next().getIdentity().get());
      }
      for (final RID rid : vertices) {
        final Vertex vertex = rid.asVertex();
        knows += vertex.countEdges(Vertex.DIRECTION.OUT, "Knows");
        likes += vertex.countEdges(Vertex.DIRECTION.OUT, "Likes");
      }
      assertThat(knows).isEqualTo(KNOWS);
      assertThat(likes).isEqualTo(LIKES);
    });
  }

  private void unbindUser() {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
  }

  /** A user that resolves permissions as the server does: the grant is keyed on the buckets a type involves. */
  private void bindUserRefusing(final SecurityDatabaseUser.ACCESS refused, final String typeName) {
    final DocumentType type = database.getSchema().getType(typeName);
    final Set<Integer> gated = new HashSet<>();
    for (final Bucket bucket : type.getInvolvedBuckets())
      gated.add(bucket.getFileId());
    assertThat(gated).isNotEmpty();

    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return "restricted";
      }

      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return true;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return access != refused || !gated.contains(fileId);
      }

      @Override
      public boolean requestAccessOnType(final String name, final ACCESS access) {
        return access != refused || !typeName.equals(name);
      }

      @Override
      public long getResultSetLimit() {
        return -1L;
      }

      @Override
      public long getReadTimeout() {
        return -1L;
      }
    });
  }
}
