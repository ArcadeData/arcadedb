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

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14544
 * <p>
 * The record an UPSERT writes, inserted or found, keeps the {@code key = value} of its WHERE after CONTENT (which replaces every
 * property) and after REMOVE of the key, so every run of the same statement updates that one record instead of inserting another.
 */
class Issue14544UpsertKeepsWhereKeyTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> database.getSchema().createDocumentType("T"));
  }

  @Test
  void contentUpsertKeepsTheKeyAndEveryRunWritesOneRecord() {
    command("UPDATE T CONTENT {\"v\": 1} UPSERT WHERE k = 6");
    command("UPDATE T CONTENT {\"v\": 2} UPSERT WHERE k = 6");
    command("UPDATE T CONTENT {\"v\": 3} UPSERT WHERE k = 6");
    assertThat(rows()).containsExactly("k=6 v=3");
  }

  @Test
  void removeOfTheKeyKeepsTheKeyAndEveryRunWritesOneRecord() {
    command("UPDATE T REMOVE k UPSERT WHERE k = 6");
    command("UPDATE T REMOVE k UPSERT WHERE k = 6");
    command("UPDATE T REMOVE k UPSERT WHERE k = 6");
    assertThat(rows()).containsExactly("k=6 v=null");
  }

  @Test
  void aKeyAnOperationSetsKeepsThatValue() {
    command("UPDATE T SET k = 9 UPSERT WHERE k = 6");
    assertThat(rows()).containsExactly("k=9 v=null");
  }

  @Test
  void aRecordTheUpsertFindsKeepsTheKeyAfterContent() {
    command("INSERT INTO T SET k = 6, v = 0, w = 0");
    command("UPDATE T CONTENT {\"v\": 1} UPSERT WHERE k = 6");
    assertThat(rows()).containsExactly("k=6 v=1");
    assertThat(database.query("sql", "SELECT w FROM T").next().<Object>getProperty("w")).isNull();
  }

  @Test
  void aPlainUpdateContentStillReplacesTheWholeRecord() {
    command("INSERT INTO T SET k = 6, v = 0");
    command("UPDATE T CONTENT {\"v\": 1} WHERE k = 6");
    assertThat(rows()).containsExactly("k=null v=1");
  }

  private void command(final String sql) {
    database.transaction(() -> database.command("sql", sql).close());
  }

  private List<String> rows() {
    return database.query("sql", "SELECT k, v FROM T").stream()
        .map(r -> "k=" + r.getProperty("k") + " v=" + r.getProperty("v")).toList();
  }
}
