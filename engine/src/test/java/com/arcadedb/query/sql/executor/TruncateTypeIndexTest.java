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

import com.arcadedb.database.Record;
import com.arcadedb.event.BeforeRecordDeleteListener;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.TestHelper;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.RangeIndex;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.schema.LSMVectorIndexMetadata;
import com.arcadedb.schema.Schema;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * TRUNCATE TYPE and the indexes on the type: they must be empty afterwards, so that the same unique keys can be inserted again,
 * and keep their configuration (LSM_VECTOR dimensions and similarity).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class TruncateTypeIndexTest extends TestHelper {

  // Regression: #4352
  @Test
  void truncateTypeClearsUniqueIndexOnVertex() {
    database.command("sql", "CREATE VERTEX TYPE Worker");
    database.command("sql", "CREATE PROPERTY Worker.name STRING");
    database.command("sql", "CREATE INDEX ON Worker(name) UNIQUE");

    database.transaction(() ->
      database.command("sql", "INSERT INTO Worker SET name = 'John'"));

    // sanity check: 1 record and 1 index entry
    assertCount("Worker", 1);
    assertIndexSize("Worker[name]", 1);

    database.transaction(() ->
      database.command("sql", "TRUNCATE TYPE Worker UNSAFE"));

    assertCount("Worker", 0);
    assertIndexSize("Worker[name]", 0);

    // this used to fail with "Duplicated key 'John' found on index" because the index still pointed
    // to the (now deleted) record
    database.transaction(() ->
      database.command("sql", "INSERT INTO Worker SET name = 'John'"));

    assertCount("Worker", 1);
    assertIndexSize("Worker[name]", 1);
  }

  // Regression: #4352
  @Test
  void truncateTypeClearsUniqueIndexOnDocument() {
    database.command("sql", "CREATE DOCUMENT TYPE Tag");
    database.command("sql", "CREATE PROPERTY Tag.code STRING");
    database.command("sql", "CREATE INDEX ON Tag(code) UNIQUE");

    database.transaction(() -> {
      database.command("sql", "INSERT INTO Tag SET code = 'A'");
      database.command("sql", "INSERT INTO Tag SET code = 'B'");
    });

    assertCount("Tag", 2);
    assertIndexSize("Tag[code]", 2);

    database.transaction(() ->
      database.command("sql", "TRUNCATE TYPE Tag"));

    assertCount("Tag", 0);
    assertIndexSize("Tag[code]", 0);

    database.transaction(() -> {
      database.command("sql", "INSERT INTO Tag SET code = 'A'");
      database.command("sql", "INSERT INTO Tag SET code = 'B'");
    });

    assertCount("Tag", 2);
    assertIndexSize("Tag[code]", 2);
  }

  // Regression: #4352
  /**
   * Mimics the console/HTTP flow where each command runs in its own implicit transaction
   * (autoTransaction = true). This is the exact pattern reported in issue #4352.
   */
  @Test
  void truncateTypeWithAutoTransactionClearsUniqueIndex() {
    database.setAutoTransaction(true);
    try {
      database.command("sql", "CREATE VERTEX TYPE Worker");
      database.command("sql", "CREATE PROPERTY Worker.name STRING");
      database.command("sql", "CREATE INDEX ON Worker(name) UNIQUE");

      database.command("sql", "INSERT INTO Worker SET name = 'John'");

      assertCount("Worker", 1);
      assertIndexSize("Worker[name]", 1);

      database.command("sql", "TRUNCATE TYPE Worker UNSAFE");

      assertCount("Worker", 0);
      assertIndexSize("Worker[name]", 0);

      database.command("sql", "INSERT INTO Worker SET name = 'John'");

      assertCount("Worker", 1);
      assertIndexSize("Worker[name]", 1);
    } finally {
      database.setAutoTransaction(false);
    }
  }

  // Regression: #4352
  /**
   * Truncate a large type (more records than the truncateBatchSize) so the batched commit/begin runs.
   */
  @Test
  void truncateLargeTypeWithBatchedCommitClearsUniqueIndex() {
    database.command("sql", "CREATE VERTEX TYPE Worker");
    database.command("sql", "CREATE PROPERTY Worker.name STRING");
    database.command("sql", "CREATE INDEX ON Worker(name) UNIQUE");

    final int total = 60_000;
    database.begin();
    for (int i = 0; i < total; i++) {
      database.command("sql", "INSERT INTO Worker SET name = ?", "w" + i);
      if ((i + 1) % 10_000 == 0) {
        database.commit();
        database.begin();
      }
    }
    database.commit();

    assertCount("Worker", total);

    database.transaction(() ->
      database.command("sql", "TRUNCATE TYPE Worker UNSAFE"));

    assertCount("Worker", 0);
    // index must be empty too (was failing: infinite-loop iteration on stale tombstones)
    assertIndexSize("Worker[name]", 0);

    // re-insert ALL the same keys: must succeed (used to fail with duplicate-key)
    database.begin();
    for (int i = 0; i < total; i++) {
      database.command("sql", "INSERT INTO Worker SET name = ?", "w" + i);
      if ((i + 1) % 10_000 == 0) {
        database.commit();
        database.begin();
      }
    }
    database.commit();

    assertCount("Worker", total);
    assertIndexSize("Worker[name]", total);
  }

  // Regression: #4352
  @Test
  void truncateTypePolymorphicClearsUniqueIndexes() {
    database.command("sql", "CREATE VERTEX TYPE Worker");
    database.command("sql", "CREATE PROPERTY Worker.name STRING");
    database.command("sql", "CREATE INDEX ON Worker(name) UNIQUE");

    database.command("sql", "CREATE VERTEX TYPE Manager EXTENDS Worker");

    database.transaction(() -> {
      database.command("sql", "INSERT INTO Worker SET name = 'John'");
      database.command("sql", "INSERT INTO Manager SET name = 'Jane'");
    });

    assertCount("Worker", 2);

    database.transaction(() ->
      database.command("sql", "TRUNCATE TYPE Worker POLYMORPHIC UNSAFE"));

    assertCount("Worker", 0);

    database.transaction(() -> {
      database.command("sql", "INSERT INTO Worker SET name = 'John'");
      database.command("sql", "INSERT INTO Manager SET name = 'Jane'");
    });

    assertCount("Worker", 2);
  }

  // Regression: #4359
  @Test
  void truncateTypePreservesLSMVectorMetadata() {
    database.command("sql", "CREATE VERTEX TYPE Doc");
    database.command("sql", "CREATE PROPERTY Doc.embedding ARRAY_OF_FLOATS");
    database.command("sql", """
        CREATE INDEX ON Doc (embedding) LSM_VECTOR
        METADATA { dimensions: 4, similarity: 'COSINE' }""");

    database.transaction(() -> database.command("sql",
        "INSERT INTO Doc SET embedding = [0.1, 0.2, 0.3, 0.4]"));

    assertVectorMetadata("Doc[embedding]", 4, "COSINE");

    database.transaction(() -> database.command("sql", "TRUNCATE TYPE Doc UNSAFE"));

    // After truncate the index must still carry the original dimensions and similarity:
    // a regression would surface here as dimensions == 0.
    assertVectorMetadata("Doc[embedding]", 4, "COSINE");

    // and the next insert of the same shape vector must succeed
    database.transaction(() -> database.command("sql",
        "INSERT INTO Doc SET embedding = [0.5, 0.6, 0.7, 0.8]"));

    final ResultSet count = database.query("sql", "SELECT count(*) AS cnt FROM Doc");
    assertThat(count.next().<Long>getProperty("cnt")).isEqualTo(1L);
    count.close();
  }

  // Regression: #4359
  @Test
  void truncateTypePreservesLSMVectorMetadataWithExtraOptions() {
    database.command("sql", "CREATE VERTEX TYPE Doc");
    database.command("sql", "CREATE PROPERTY Doc.name STRING");
    database.command("sql", "CREATE PROPERTY Doc.embedding ARRAY_OF_FLOATS");
    database.command("sql", "CREATE INDEX ON Doc (name) UNIQUE");
    database.command("sql", """
        CREATE INDEX ON Doc (embedding) LSM_VECTOR
        METADATA {
          dimensions: 3,
          similarity: 'COSINE',
          idPropertyName: 'name',
          maxConnections: 24,
          beamWidth: 150
        }""");

    database.transaction(() -> {
      database.command("sql", "INSERT INTO Doc SET name = 'a', embedding = [1.0, 0.0, 0.0]");
      database.command("sql", "INSERT INTO Doc SET name = 'b', embedding = [0.0, 1.0, 0.0]");
    });

    final LSMVectorIndexMetadata before = lookupVectorMetadata("Doc[embedding]");
    assertThat(before.dimensions).isEqualTo(3);
    assertThat(before.similarityFunction.name()).isEqualTo("COSINE");
    assertThat(before.idPropertyName).isEqualTo("name");
    assertThat(before.maxConnections).isEqualTo(24);
    assertThat(before.beamWidth).isEqualTo(150);

    database.transaction(() -> database.command("sql", "TRUNCATE TYPE Doc UNSAFE"));

    final LSMVectorIndexMetadata after = lookupVectorMetadata("Doc[embedding]");
    assertThat(after.dimensions).isEqualTo(3);
    assertThat(after.similarityFunction.name()).isEqualTo("COSINE");
    assertThat(after.idPropertyName).isEqualTo("name");
    assertThat(after.maxConnections).isEqualTo(24);
    assertThat(after.beamWidth).isEqualTo(150);

    // unique index on name keeps working after truncate
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Doc SET name = 'a', embedding = [1.0, 0.0, 0.0]");
      database.command("sql", "INSERT INTO Doc SET name = 'b', embedding = [0.0, 1.0, 0.0]");
    });
  }

  private void assertCount(final String typeName, final long expected) {
    final ResultSet rs = database.query("sql", "SELECT count(*) as cnt FROM " + typeName);
    assertThat(rs.next().<Long>getProperty("cnt")).isEqualTo(expected);
    rs.close();
  }

  private void assertIndexSize(final String indexName, final long expected) {
    final RangeIndex index = (RangeIndex) database.getSchema().getIndexByName(indexName);
    long count = 0;
    final IndexCursor cursor = index.iterator(true);
    while (cursor.hasNext()) {
      cursor.next();
      count++;
    }
    assertThat(count).as("Index '%s' size", indexName).isEqualTo(expected);
  }

  private void assertVectorMetadata(final String indexName, final int dimensions, final String similarity) {
    final LSMVectorIndexMetadata meta = lookupVectorMetadata(indexName);
    assertThat(meta.dimensions).as("index '%s' dimensions", indexName).isEqualTo(dimensions);
    assertThat(meta.similarityFunction.name()).as("index '%s' similarity", indexName).isEqualTo(similarity);
  }

  private LSMVectorIndexMetadata lookupVectorMetadata(final String indexName) {
    final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName(indexName);
    assertThat(index).as("vector index '%s' must exist", indexName).isNotNull();
    assertThat(index.getType()).isEqualTo(Schema.INDEX_TYPE.LSM_VECTOR);
    return (LSMVectorIndexMetadata) index.getMetadata();
  }

  // ---- TRUNCATE TYPE was slow and incomplete: under HA a large batch stalled the leader heartbeat, the leader change interrupted a
  // mid-scan commit, and the swallowed failure reported a partial truncate as success. RIDs are now buffered in a read-only scan,
  // deleted in small batches after it, and a delete or commit failure propagates

  // Regression: #4817
  @Test
  void truncateEdgeTypeCompletelyAcrossManySmallBatches() {
    // Force several commit batches with a small dataset.
    database.getConfiguration().setValue(GlobalConfiguration.TRUNCATE_BATCH_SIZE, 100);

    final int total = 1000;
    database.command("sql", "CREATE VERTEX TYPE Node");
    database.command("sql", "CREATE EDGE TYPE Link");

    database.transaction(() -> {
      final MutableVertex hub = database.newVertex("Node").set("name", "hub").save();
      for (int i = 0; i < total; i++) {
        final MutableVertex leaf = database.newVertex("Node").set("n", i).save();
        hub.newEdge("Link", leaf);
      }
    });

    assertThat(database.countType("Link", false)).isEqualTo((long) total);

    database.transaction(() -> database.command("sql", "TRUNCATE TYPE Link UNSAFE"));

    // Every edge must be gone, not just the first batch.
    assertThat(database.countType("Link", false)).isEqualTo(0L);

    // The hub vertex's out-edge list must be empty too (bidirectional cleanup ran).
    database.transaction(() -> {
      final var hub = database.query("sql", "SELECT FROM Node WHERE name = 'hub'").next().getVertex().get();
      assertThat(hub.countEdges(Vertex.DIRECTION.OUT, "Link")).isEqualTo(0L);
    });

    // New edges can still be created after the truncate.
    database.transaction(() -> {
      final var a = database.newVertex("Node").set("name", "a").save();
      final var b = database.newVertex("Node").set("name", "b").save();
      a.newEdge("Link", b);
    });
    assertThat(database.countType("Link", false)).isEqualTo(1L);
  }

  // Regression: #4817
  @Test
  void truncateSurfacesDeleteFailureInsteadOfReportingSuccess() {
    database.getConfiguration().setValue(GlobalConfiguration.TRUNCATE_BATCH_SIZE, 100);

    final int total = 500;
    database.command("sql", "CREATE DOCUMENT TYPE Doc");
    database.command("sql", "CREATE PROPERTY Doc.n INTEGER");
    database.command("sql", "CREATE INDEX ON Doc(n) NOTUNIQUE");

    database.transaction(() -> {
      for (int i = 0; i < total; i++)
        database.command("sql", "INSERT INTO Doc SET n = ?", i);
    });

    // Simulate an interrupted truncate: blow up partway through the deletion phase.
    final AtomicInteger deletes = new AtomicInteger();
    final BeforeRecordDeleteListener boom = (final Record record) -> {
      if (deletes.incrementAndGet() == 250)
        throw new RuntimeException("simulated mid-truncate failure");
      return true;
    };
    database.getSchema().getType("Doc").getEvents().registerListener(boom);

    try {
      // The command MUST fail loudly rather than silently report a partial truncate as success.
      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "TRUNCATE TYPE Doc")))
          .hasMessageContaining("simulated mid-truncate failure");
    } finally {
      database.getSchema().getType("Doc").getEvents().unregisterListener(boom);
    }

    // The index dropped during truncate must have been recreated (schema not left without it),
    // so the type stays usable.
    assertThat(database.getSchema().getType("Doc").getAllIndexes(true)).isNotEmpty();

    // A retry now completes the truncate cleanly.
    database.transaction(() -> database.command("sql", "TRUNCATE TYPE Doc"));
    assertThat(database.countType("Doc", false)).isEqualTo(0L);

    // Re-insert and the recreated index is consistent.
    database.transaction(() -> database.command("sql", "INSERT INTO Doc SET n = 1"));
    assertThat(database.query("sql", "SELECT FROM Doc WHERE n = 1").stream().count()).isEqualTo(1L);
  }
}
