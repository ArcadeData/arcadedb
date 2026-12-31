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
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.partitioning.PartitioningTestFixture;
import com.arcadedb.schema.LocalDocumentType;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Pins {@code REBUILD TYPE <Type> WITH repartition = true}. Verifies that running the rebuild
 * (a) clears the type's {@code needsRepartition} flag, (b) reports the moved-record count, and
 * (c) leaves all records still findable. Issue #4087.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class RebuildTypeRepartitionTest extends TestHelper {

  private static final String TYPE_NAME = "PartDoc";

  @Test
  void rebuildTypeWithRepartitionClearsTheFlag() {
    createPartitionedType();
    populate();

    final LocalDocumentType type = (LocalDocumentType) database.getSchema().getType(TYPE_NAME);
    type.setNeedsRepartition(true);
    assertThat(type.isNeedsRepartition()).isTrue();

    final ResultSet rs = database.command("sql", "REBUILD TYPE " + TYPE_NAME + " WITH repartition = true");
    final Result row = rs.next();
    rs.close();

    assertThat(row.<Boolean>getProperty("repartition")).isTrue();
    assertThat(row.<Long>getProperty("recordsRebuilt")).isEqualTo(4L);
    assertThat(row.<Long>getProperty("recordsMoved")).isNotNull();
    assertThat(type.isNeedsRepartition())
        .as("a successful repartition rebuild must clear the needsRepartition flag")
        .isFalse();
  }

  @Test
  void recordsRemainFindableAfterRepartitionRebuild() {
    createPartitionedType();
    populate();

    // Force a stale-mapping state by adding a bucket (PartitionedBucketSelectionStrategy
    // semantically invalidates the modulus); the rebuild must move the affected records back
    // into their hash-target buckets and clear the flag.
    final LocalDocumentType type = (LocalDocumentType) database.getSchema().getType(TYPE_NAME);
    final LocalBucket extra = (LocalBucket) database.getSchema().createBucket(TYPE_NAME + "_extra");
    type.addBucket(extra);
    assertThat(type.isNeedsRepartition()).isTrue();

    database.command("sql", "REBUILD TYPE " + TYPE_NAME + " WITH repartition = true").close();

    assertThat(type.isNeedsRepartition()).isFalse();

    // Every tenant must still be findable after the rebuild. Records may have new RIDs.
    for (final String tenant : new String[] { "acme", "globex", "initech", "umbrella" }) {
      final ResultSet rs = database.query("sql", "SELECT FROM " + TYPE_NAME + " WHERE tenant_id = '" + tenant + "'");
      assertThat(rs.hasNext()).as("tenant '" + tenant + "' must remain findable after repartition").isTrue();
      assertThat(rs.next().<String>getProperty("tenant_id")).isEqualTo(tenant);
      rs.close();
    }
  }

  @Test
  void rebuildWithoutRepartitionLeavesFlagAlone() {
    createPartitionedType();
    populate();

    final LocalDocumentType type = (LocalDocumentType) database.getSchema().getType(TYPE_NAME);
    type.setNeedsRepartition(true);

    try {
      database.command("sql", "REBUILD TYPE " + TYPE_NAME).close();

      assertThat(type.isNeedsRepartition())
          .as("REBUILD TYPE without `repartition = true` must NOT touch the flag")
          .isTrue();
    } finally {
      // Always clear so a regression here doesn't poison the next test with a stale flag.
      type.setNeedsRepartition(false);
    }
  }

  @Test
  void repartitionRebuildIsIdempotent() {
    // A second REBUILD TYPE WITH repartition = true on a freshly-rebuilt type must be safe and
    // a no-op: nothing to move, flag stays cleared, no records lost. Mirrors the on-retry path
    // an operator follows after a partial failure - the docs guarantee idempotency, this test
    // pins it.
    createPartitionedType();
    populate();

    final LocalDocumentType type = (LocalDocumentType) database.getSchema().getType(TYPE_NAME);
    type.setNeedsRepartition(true);

    // First run: should clear the flag.
    database.command("sql", "REBUILD TYPE " + TYPE_NAME + " WITH repartition = true").close();
    assertThat(type.isNeedsRepartition()).isFalse();

    // Second run: zero records should need moving.
    final ResultSet rs = database.command("sql", "REBUILD TYPE " + TYPE_NAME + " WITH repartition = true");
    final Result row = rs.next();
    rs.close();
    assertThat(row.<Long>getProperty("recordsMoved"))
        .as("a re-run on an already-clean type must move zero records")
        .isEqualTo(0L);
    assertThat(type.isNeedsRepartition()).isFalse();

    // Every record must still be findable.
    for (final String tenant : new String[] { "acme", "globex", "initech", "umbrella" }) {
      try (final ResultSet check = database.query("sql",
          "SELECT FROM " + TYPE_NAME + " WHERE tenant_id = '" + tenant + "'")) {
        assertThat(check.hasNext()).as("tenant '" + tenant + "' must still be reachable").isTrue();
      }
    }
  }

  @Test
  void unknownSettingIsRejected() {
    createPartitionedType();
    assertThatThrownBy(() -> database.command("sql", "REBUILD TYPE " + TYPE_NAME + " WITH foo = 'bar'"))
        .hasMessageContaining("Unrecognized setting")
        .hasMessageContaining("repartition");
  }

  @Test
  void repartitionMustBeBoolean() {
    createPartitionedType();
    assertThatThrownBy(() -> database.command("sql", "REBUILD TYPE " + TYPE_NAME + " WITH repartition = 42"))
        .hasMessageContaining("repartition")
        .hasMessageContaining("true or false");
  }

  @Test
  void repartitionOnVertexTypeIsRefused() {
    // Vertex repartition would give every vertex a new RID. Inbound edges from other vertices
    // would silently dangle, and outbound-edge segments stored on the vertex are wiped by the
    // delete+re-insert. There's no safe in-place fix, so the rebuild is refused outright; the
    // documented workflow is drop and re-import under the new partitioning.
    createPartitionedVertexType();
    populateVertices();

    assertThatThrownBy(() -> database.command("sql", "REBUILD TYPE PartV WITH repartition = true"))
        .hasMessageContaining("repartition")
        .hasMessageContaining("not supported")
        .hasMessageContaining("PartV");
  }

  @Test
  void repartitionOnEdgeTypeIsRefused() {
    // Edge RIDs are referenced from adjacent vertices' edge segments; repartitioning an edge
    // type would orphan every such reference. Same unconditional refusal as vertex types.
    database.transaction(() -> {
      database.getSchema().buildEdgeType().withName("PartE").withTotalBuckets(4).create();
      database.command("sql", "CREATE PROPERTY PartE.kind STRING");
      database.command("sql", "CREATE INDEX ON PartE(kind) UNIQUE");
      database.command("sql", "ALTER TYPE PartE BucketSelectionStrategy `partitioned('kind')`");
    });

    assertThatThrownBy(() -> database.command("sql", "REBUILD TYPE PartE WITH repartition = true"))
        .hasMessageContaining("repartition")
        .hasMessageContaining("not supported")
        .hasMessageContaining("PartE");
  }

  @Test
  void alterTypeRepartitionOnVertexIsRefused() {
    // The atomic ALTER TYPE WITH repartition path chains a REBUILD; the guard must trip there
    // too so the destructive path is consistent regardless of entry point.
    database.transaction(() -> {
      database.getSchema().buildVertexType().withName("PartV").withTotalBuckets(4).create();
      database.command("sql", "CREATE PROPERTY PartV.tenant_id STRING");
      database.command("sql", "CREATE PROPERTY PartV.payload STRING");
      database.command("sql", "CREATE INDEX ON PartV(tenant_id) UNIQUE");
    });
    assertThatThrownBy(() ->
        database.command("sql",
            "ALTER TYPE PartV BucketSelectionStrategy `partitioned('tenant_id')` WITH repartition = true"))
        .hasMessageContaining("not supported")
        .hasMessageContaining("PartV");
  }

  // ---- shared scaffolding -------------------------------------------------

  private void createPartitionedType() {
    PartitioningTestFixture.createPartitionedDocType(database, TYPE_NAME, 4, true);
  }

  private void populate() {
    PartitioningTestFixture.populateDocs(database, TYPE_NAME, true);
  }

  private void createPartitionedVertexType() {
    PartitioningTestFixture.createPartitionedVertexType(database, "PartV", 4);
  }

  private void populateVertices() {
    PartitioningTestFixture.populateVertices(database, "PartV");
  }

  // ---- REBUILD TYPE ... WITH repartition = true inside a caller-owned transaction cleared the type's needsRepartition flag at once, a
  // schema change that a rollback does not undo: the record moves were rolled back, the flag said the data was partitioned, and
  // partition-pruned lookups missed most records. The flag is cleared only by a rebuild that owns its transaction

  private static final int RECORDS = 400;

  // Regression: #14703
  @Test
  void rollbackKeepsTheFlagAndEveryLookupFindsItsRow() {
    createMisplacedRecords();
    database.begin();
    final long moved = rebuild();
    assertThat(moved).as("the rebuild must have moved records, or the rollback undoes nothing").isGreaterThan(0L);
    database.rollback();

    assertThat(type().isNeedsRepartition()).isTrue();
    assertEveryLookupFindsItsRow();
  }

  // Regression: #14703
  @Test
  void commitKeepsTheFlagUntilARebuildOutsideATransactionClearsIt() {
    createMisplacedRecords();
    database.begin();
    assertThat(rebuild()).isGreaterThan(0L);
    database.commit();

    // The flag is schema and is not cleared from inside a transaction that could still roll back: queries keep reading every bucket
    assertThat(type().isNeedsRepartition()).isTrue();
    assertEveryLookupFindsItsRow();

    // The committed moves left nothing to move: the re-run outside the transaction only clears the flag
    assertThat(rebuild()).isZero();
    assertThat(type().isNeedsRepartition()).isFalse();
    assertEveryLookupFindsItsRow();
  }

  // Regression: #14703
  @Test
  void rebuildOutsideATransactionClearsTheFlag() {
    createMisplacedRecords();
    assertThat(rebuild()).isGreaterThan(0L);

    assertThat(type().isNeedsRepartition()).isFalse();
    assertEveryLookupFindsItsRow();
  }

  // Regression: #14703
  @Test
  void theWarningSaysTheFlagIsKeptOnlyWhenThereIsAFlagToKeep() {
    createMisplacedRecords();
    database.begin();
    final Result kept = rebuildRow();
    database.commit();
    assertThat(kept.<String>getProperty("warning")).contains("keeps needsRepartition = true");
    assertThat(type().isNeedsRepartition()).isTrue();

    assertThat(rebuildRow().<String>getProperty("warning")).isNull();
    assertThat(type().isNeedsRepartition()).isFalse();

    // Nothing to keep any more: a repartition in a transaction must not claim that pruning stays off
    database.begin();
    final Result nothingToKeep = rebuildRow();
    database.commit();
    assertThat(nothingToKeep.<String>getProperty("warning")).isNull();
    assertThat(type().isNeedsRepartition()).isFalse();
    assertEveryLookupFindsItsRow();
  }

  // Regression: #14703
  @Test
  void alterTypeInATransactionKeepsTheFlagAndCarriesTheWarning() {
    createMisplacedRecords();
    database.command("sql", "CREATE BUCKET P_extra2");

    database.begin();
    final Result row;
    try (final ResultSet rs = database.command("sql", "ALTER TYPE P BUCKET +P_extra2 WITH repartition = true")) {
      row = rs.next();
    }
    assertThat(row.<Long>getProperty("repartitionMoved")).isGreaterThan(0L);
    assertThat(row.<String>getProperty("warning")).contains("keeps needsRepartition = true");
    database.rollback();

    assertThat(type().isNeedsRepartition()).isTrue();
    assertEveryLookupFindsItsRow();
  }

  // Regression: #14703
  @Test
  void onlyARepartitionRunsWithoutTheTransactionOfItsCaller() {
    createMisplacedRecords();
    assertThat(analyze("REBUILD TYPE P WITH repartition = true")).isTrue();
    assertThat(analyze("ALTER TYPE P BUCKET +P_extra WITH repartition = true")).isTrue();
    // A rebuild or an alter that touches no flag keeps the transaction its caller opens around it
    assertThat(analyze("REBUILD TYPE P")).isFalse();
    assertThat(analyze("REBUILD TYPE P WITH batchSize = 10")).isFalse();
    assertThat(analyze("ALTER TYPE P BUCKET +P_extra")).isFalse();
  }

  private void createMisplacedRecords() {
    database.command("sql", "CREATE DOCUMENT TYPE P BUCKETS 4");
    database.command("sql", "CREATE PROPERTY P.k INTEGER");
    database.command("sql", "CREATE INDEX ON P (k) UNIQUE");
    database.command("sql", "ALTER TYPE P BUCKETSELECTIONSTRATEGY `partitioned('k')`");
    database.transaction(() -> {
      for (int k = 0; k < RECORDS; k++)
        database.newDocument("P").set("k", k).save();
    });
    database.command("sql", "CREATE BUCKET P_extra");
    // A fifth bucket changes the modulus: most records now sit outside their hash-target bucket, and the flag says so
    database.command("sql", "ALTER TYPE P BUCKET +P_extra");
    assertThat(type().isNeedsRepartition()).isTrue();
  }

  private boolean analyze(final String sql) {
    return database.getQueryEngine("sql").analyze(sql).managesItsOwnTransactions();
  }

  private long rebuild() {
    return rebuildRow().<Long>getProperty("recordsMoved");
  }

  private Result rebuildRow() {
    try (final ResultSet rs = database.command("sql", "REBUILD TYPE P WITH repartition = true")) {
      return rs.next();
    }
  }

  private LocalDocumentType type() {
    return (LocalDocumentType) database.getSchema().getType("P");
  }

  private void assertEveryLookupFindsItsRow() {
    int misses = 0;
    for (int k = 0; k < RECORDS; k++)
      try (final ResultSet rs = database.query("sql", "SELECT FROM P WHERE k = ?", k)) {
        if (rs.stream().count() != 1)
          misses++;
      }
    assertThat(misses).isZero();
    try (final ResultSet rs = database.query("sql", "SELECT count() AS c FROM P")) {
      assertThat(rs.next().<Long>getProperty("c")).isEqualTo((long) RECORDS);
    }
  }
}
