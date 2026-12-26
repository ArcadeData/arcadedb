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
package com.arcadedb.index;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A caller that writes into the array of {@link IndexCursor#getKeys()} does not change the keys the running transaction is going to
 * commit.
 */
class IndexCursorKeysCopyTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.command("sql", "CREATE DOCUMENT TYPE T BUCKETS 1").close();
    database.command("sql", "CREATE PROPERTY T.k INTEGER").close();
    database.command("sql", "CREATE INDEX ON T (k) NOTUNIQUE").close();
  }

  @ParameterizedTest(name = "ascending {0}")
  @ValueSource(booleans = { true, false })
  void writingIntoTheKeysOfAPendingEntryDoesNotChangeTheCommit(final boolean ascending) {
    database.begin();
    database.newDocument("T").set("k", 1).save();

    overwriteTheKeysOfEveryEntry(ascending, 1);
    database.commit();

    assertThat(count(1)).isOne();
    assertThat(count(99)).isZero();
  }

  @ParameterizedTest(name = "ascending {0}")
  @ValueSource(booleans = { true, false })
  void severalPendingRecordsUnderOneKeyKeepTheirKey(final boolean ascending) {
    database.begin();
    for (int i = 0; i < 3; i++)
      database.newDocument("T").set("k", 1).save();

    overwriteTheKeysOfEveryEntry(ascending, 3);
    database.commit();

    assertThat(count(1)).isEqualTo(3);
    assertThat(count(99)).isZero();
  }

  @ParameterizedTest(name = "ascending {0}")
  @ValueSource(booleans = { true, false })
  void committedAndPendingEntriesKeepTheirKeys(final boolean ascending) {
    database.transaction(() -> {
      database.newDocument("T").set("k", 1).save();
      database.newDocument("T").set("k", 2).save();
    });

    database.begin();
    // one pending record under a committed key, and one under a key of its own
    database.newDocument("T").set("k", 2).save();
    database.newDocument("T").set("k", 3).save();

    overwriteTheKeysOfEveryEntry(ascending, 4);
    database.commit();

    assertThat(count(1)).isOne();
    assertThat(count(2)).isEqualTo(2);
    assertThat(count(3)).isOne();
    assertThat(count(99)).isZero();
  }

  private void overwriteTheKeysOfEveryEntry(final boolean ascending, final int expectedEntries) {
    int entries = 0;
    try (final IndexCursor cursor = ((RangeIndex) database.getSchema().getIndexByName("T[k]")).iterator(ascending)) {
      while (cursor.hasNext()) {
        cursor.next();
        cursor.getKeys()[0] = 99;
        entries++;
      }
    }
    assertThat(entries).isEqualTo(expectedEntries);
  }

  private long count(final int k) {
    try (final ResultSet rows = database.query("sql", "SELECT count(@rid) AS n FROM T WHERE k = ?", k)) {
      return rows.next().<Long>getProperty("n");
    }
  }
}
