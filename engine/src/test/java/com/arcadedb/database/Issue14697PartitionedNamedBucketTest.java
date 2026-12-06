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
package com.arcadedb.database;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Issue #14697: on a type with partitioned bucket selection, a record written into a named bucket its partition key does not map to
 * was missed by every lookup by the key (pruned to the mapped bucket), and the UNIQUE index accepted the same key once per bucket.
 * A named bucket that is not the record's partition bucket is now refused. The key 50 maps to the third bucket, T_2.
 */
class Issue14697PartitionedNamedBucketTest extends TestHelper {

  @Override
  protected void beginTest() {
    for (final String typeName : new String[] { "T", "VT" }) {
      database.command("sql", "CREATE " + ("T".equals(typeName) ? "DOCUMENT" : "VERTEX") + " TYPE " + typeName + " BUCKETS 3");
      database.command("sql", "CREATE PROPERTY " + typeName + ".k INTEGER");
      database.command("sql", "CREATE INDEX ON " + typeName + " (k) UNIQUE");
      database.command("sql", "ALTER TYPE " + typeName + " BUCKETSELECTIONSTRATEGY `partitioned('k')`");
    }
  }

  @Test
  void insertIntoAnotherBucketThanThePartitionBucketIsRefused() {
    final Throwable thrown = catchThrowable(() -> database.transaction(() -> database.command("sql", "INSERT INTO BUCKET:T_0 SET k = 50")));

    assertThat(thrown).isNotNull();
    assertThat(thrown).hasStackTraceContaining("maps to bucket 'T_2'");
    assertThat(database.countType("T", false)).isEqualTo(0);
  }

  @Test
  void insertIntoThePartitionBucketIsAcceptedAndFoundByTheKey() {
    database.transaction(() -> database.command("sql", "INSERT INTO BUCKET:T_2 SET k = 50"));

    assertThat(countByKey("T", 50)).isEqualTo(1);
    assertThat(catchThrowable(() -> database.transaction(() -> database.command("sql", "INSERT INTO T SET k = 50")))).isNotNull();
    assertThat(database.countType("T", false)).isEqualTo(1);
  }

  @Test
  void theJavaApiSaveIntoAnotherBucketIsRefused() {
    final Throwable thrown = catchThrowable(() -> database.transaction(() -> database.newDocument("T").set("k", 50).save("T_1")));

    assertThat(thrown).isInstanceOf(IllegalArgumentException.class);
    assertThat(thrown.getMessage()).contains("maps to bucket 'T_2'");
    assertThat(database.countType("T", false)).isEqualTo(0);
  }

  @Test
  void moveVertexToAnotherBucketThanThePartitionBucketIsRefusedAndTheVertexStays() {
    database.transaction(() -> database.command("sql", "INSERT INTO VT SET k = 50"));

    final Throwable thrown = catchThrowable(
        () -> database.transaction(() -> database.command("sql", "MOVE VERTEX (SELECT FROM VT WHERE k = 50) TO BUCKET:VT_0")));

    assertThat(thrown).isNotNull();
    assertThat(thrown).hasStackTraceContaining("maps to bucket 'VT_2'");
    assertThat(countByKey("VT", 50)).isEqualTo(1);
    assertThat(database.countType("VT", false)).isEqualTo(1);
  }

  private long countByKey(final String typeName, final int key) {
    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM " + typeName + " WHERE k = ?", key)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }
}
