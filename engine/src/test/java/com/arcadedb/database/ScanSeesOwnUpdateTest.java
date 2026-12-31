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

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issues #16031 and #16372: scanType() and scanBucket() inside a transaction answer a record as this transaction updated it, as SELECT,
 * iterateType() and iterateBucket() do.
 */
class ScanSeesOwnUpdateTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.command("sql", "CREATE DOCUMENT TYPE T BUCKETS 1").close();
    database.command("sql", "CREATE PROPERTY T.k INTEGER").close();
    database.command("sql", "CREATE PROPERTY T.v STRING").close();
    database.command("sql", "CREATE INDEX ON T (k) UNIQUE").close();
    database.transaction(() -> database.newDocument("T").set("k", 1).set("v", "old").save());
  }

  @Test
  void updateBySql() {
    database.begin();
    database.command("sql", "UPDATE T SET v = 'new' WHERE k = 1").close();

    assertThat(scanType()).containsExactly("new");
    database.rollback();

    database.transaction(() -> assertThat(scanType()).containsExactly("old"));
  }

  @Test
  void updateBySaveOfACommittedAndOfAnInsertedRecord() {
    database.begin();
    database.newDocument("T").set("k", 2).set("v", "inserted").save();
    database.iterateType("T", false).forEachRemaining(r -> r.asDocument().modify().set("v", "new").save());

    assertThat(scanType()).containsExactly("new", "new");
    database.commit();

    database.transaction(() -> assertThat(scanType()).containsExactly("new", "new"));
  }

  @Test
  void updateMadeByTheCallbackAfterItCommittedAndBeganAgain() {
    database.transaction(() -> database.newDocument("T").set("k", 2).set("v", "old").save());

    database.begin();
    final List<String> seen = new ArrayList<>();
    database.scanType("T", false, r -> {
      seen.add(r.getString("v"));
      if (seen.size() == 1) {
        database.commit();
        database.begin();
        database.command("sql", "UPDATE T SET v = 'new' WHERE k = 2").close();
      }
      return true;
    });
    database.rollback();

    assertThat(seen).containsExactly("old", "new");
  }

  @Test
  void truncateAfterAnUpdateOfTheIndexedProperty() {
    database.begin();
    database.command("sql", "UPDATE T SET k = 5 WHERE k = 1").close();
    database.command("sql", "TRUNCATE TYPE T").close();
    database.commit();

    assertThat(database.countType("T", false)).isZero();
    // countType() can answer from a counter: a scan reads the records
    try (final ResultSet result = database.query("sql", "SELECT FROM T")) {
      assertThat(result.stream()).isEmpty();
    }
    database.transaction(() -> assertThat(scanType()).isEmpty());
    // neither key may be left in the unique index
    database.transaction(() -> {
      database.newDocument("T").set("k", 1).save();
      database.newDocument("T").set("k", 5).save();
    });
    try (final ResultSet result = database.query("sql", "SELECT FROM T WHERE k IN [1, 5]")) {
      assertThat(result.stream().count()).isEqualTo(2);
    }
  }

  @Test
  void aRecordDeletedInTheTransactionIsNotScanned() {
    database.transaction(() -> database.newDocument("T").set("k", 2).set("v", "old").save());

    database.begin();
    database.command("sql", "DELETE FROM T WHERE k = 1").close();
    // and one that was updated before it was deleted
    database.command("sql", "UPDATE T SET v = 'new' WHERE k = 2").close();
    database.command("sql", "DELETE FROM T WHERE k = 2").close();

    assertThat(scanType()).isEmpty();
    database.commit();
  }

  @Test
  void aRecordCreatedInTheTransactionIsScannedOnce() {
    database.begin();
    database.newDocument("T").set("k", 2).set("v", "inserted").save();

    assertThat(scanType()).containsExactlyInAnyOrder("old", "inserted");
    database.rollback();
  }

  @Test
  void aPolymorphicScanAnswersTheUpdateOfASubtypeRecord() {
    database.command("sql", "CREATE DOCUMENT TYPE S EXTENDS T BUCKETS 1").close();
    database.transaction(() -> database.newDocument("S").set("k", 2).set("v", "old of S").save());

    database.begin();
    database.command("sql", "UPDATE S SET v = 'new of S' WHERE k = 2").close();

    final List<String> seen = new ArrayList<>();
    database.scanType("T", true, r -> seen.add(r.getTypeName() + " " + r.getString("v")));
    assertThat(seen).containsExactlyInAnyOrder("T old", "S new of S");
    database.rollback();
  }

  @Test
  void rebuildTypeKeepsTheUpdateOfTheTransaction() {
    database.begin();
    database.command("sql", "UPDATE T SET v = 'new' WHERE k = 1").close();
    database.command("sql", "REBUILD TYPE T").close();
    // the rebuild does not commit the transaction of its caller
    assertThat(database.isTransactionActive()).isTrue();
    database.commit();

    database.transaction(() -> assertThat(scanType()).containsExactly("new"));
  }

  @Test
  void scanBucketAnswersTheUpdateOfTheTransaction() {
    database.begin();
    database.newDocument("T").set("k", 2).set("v", "inserted").save();
    database.command("sql", "UPDATE T SET v = 'new'").close();

    assertThat(scanBucket()).containsExactly("new", "new");
    database.rollback();

    database.transaction(() -> assertThat(scanBucket()).containsExactly("old"));
  }

  @Test
  void scanBucketDoesNotAnswerARecordDeletedInTheTransaction() {
    database.begin();
    database.command("sql", "UPDATE T SET v = 'new' WHERE k = 1").close();
    database.command("sql", "DELETE FROM T WHERE k = 1").close();

    assertThat(scanBucket()).isEmpty();
    database.rollback();

    database.transaction(() -> assertThat(scanBucket()).containsExactly("old"));
  }

  @Test
  void scanBucketOutsideATransaction() {
    assertThat(database.isTransactionActive()).isFalse();
    assertThat(scanBucket()).containsExactly("old");
  }

  @Test
  void truncateBucketAfterAnUpdateOfTheIndexedProperty() {
    database.begin();
    database.command("sql", "UPDATE T SET k = 5 WHERE k = 1").close();
    database.command("sql", "TRUNCATE BUCKET " + bucketName()).close();
    database.commit();

    database.transaction(() -> assertThat(scanBucket()).isEmpty());
    // neither key may be left in the unique index
    database.transaction(() -> {
      database.newDocument("T").set("k", 1).save();
      database.newDocument("T").set("k", 5).save();
    });
    try (final ResultSet result = database.query("sql", "SELECT FROM T WHERE k IN [1, 5]")) {
      assertThat(result.stream().count()).isEqualTo(2);
    }
  }

  private String bucketName() {
    return database.getSchema().getType("T").getBuckets(false).getFirst().getName();
  }

  private List<String> scanBucket() {
    final List<String> values = new ArrayList<>();
    database.scanBucket(bucketName(), r -> values.add(r.asDocument().getString("v")));
    return values;
  }

  private List<String> scanType() {
    final List<String> values = new ArrayList<>();
    database.scanType("T", false, r -> values.add(r.getString("v")));
    return values;
  }
}
