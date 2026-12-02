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
package com.arcadedb.query.sql;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.LocalDocumentType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14703: {@code REBUILD TYPE ... WITH repartition = true} run inside a caller-owned transaction cleared the type's
 * {@code needsRepartition} flag at once, a schema change that a rollback of the transaction does not undo. The record moves were
 * rolled back, the flag said the data was partitioned, and partition-pruned lookups missed most records. The flag is now cleared
 * only by a rebuild that owns its transaction.
 */
class Issue14703RebuildRepartitionRollbackTest extends TestHelper {
  private static final int RECORDS = 400;

  @BeforeEach
  void createMisplacedRecords() {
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

  @Test
  void rollbackKeepsTheFlagAndEveryLookupFindsItsRow() {
    database.begin();
    final long moved = rebuild();
    assertThat(moved).as("the rebuild must have moved records, or the rollback undoes nothing").isGreaterThan(0L);
    database.rollback();

    assertThat(type().isNeedsRepartition()).isTrue();
    assertEveryLookupFindsItsRow();
  }

  @Test
  void commitKeepsTheFlagUntilARebuildOutsideATransactionClearsIt() {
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

  @Test
  void rebuildOutsideATransactionClearsTheFlag() {
    assertThat(rebuild()).isGreaterThan(0L);

    assertThat(type().isNeedsRepartition()).isFalse();
    assertEveryLookupFindsItsRow();
  }

  private long rebuild() {
    try (final ResultSet rs = database.command("sql", "REBUILD TYPE P WITH repartition = true")) {
      final Result row = rs.next();
      return row.<Long>getProperty("recordsMoved");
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
