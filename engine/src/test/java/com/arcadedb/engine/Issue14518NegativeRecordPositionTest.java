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
package com.arcadedb.engine;

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14518
 * <p>
 * A record id with a negative position names no record. Read as a slot it lands in the page header: a delete through a record
 * that was not loaded (as the gRPC DeleteRecord does) zeroed the record count of the first page, so every record of that page
 * was gone while the delete reported success, and a read failed with a raw {@code IndexOutOfBoundsException}.
 */
class Issue14518NegativeRecordPositionTest extends TestHelper {
  private int bucketId;

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.getSchema().buildDocumentType().withName("D").withTotalBuckets(1).create();
      for (int i = 0; i < 10; i++)
        database.newDocument("D").set("x", i).save();
    });
    bucketId = database.getSchema().getType("D").getBuckets(false).getFirst().getFileId();
  }

  @ParameterizedTest
  @ValueSource(longs = { -1, -2, -5, -2048, -2049, Long.MIN_VALUE })
  void aDeleteOfANegativePositionIsRefusedAndDeletesNothing(final long position) {
    final RID rid = new RID(bucketId, position);
    assertThatThrownBy(() -> database.transaction(() -> database.lookupByRID(rid, false).delete()))
        .isInstanceOf(RecordNotFoundException.class);
    assertThat(scanned()).isEqualTo(10);
    assertThat(database.countType("D", false)).isEqualTo(10);
  }

  @ParameterizedTest
  @ValueSource(longs = { -1, -5, -100, Long.MIN_VALUE })
  void aReadOfANegativePositionIsNotFound(final long position) {
    final RID rid = new RID(bucketId, position);
    database.transaction(() -> {
      assertThatThrownBy(() -> database.lookupByRID(rid, true)).isInstanceOf(RecordNotFoundException.class);
      assertThat(database.existsRecord(rid)).isFalse();
    });
  }

  private int scanned() {
    int n = 0;
    try (final ResultSet rs = database.query("sql", "SELECT x FROM D")) {
      while (rs.hasNext()) {
        rs.next();
        n++;
      }
    }
    return n;
  }
}
