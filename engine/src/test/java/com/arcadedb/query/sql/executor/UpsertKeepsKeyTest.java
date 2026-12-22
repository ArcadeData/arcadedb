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
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14544
 * <p>
 * The record an UPSERT writes, inserted or found, keeps the key of the UNIQUE index it is looked up by after CONTENT (which replaces
 * every property) and after REMOVE of the key, so every run of the same statement updates that one record instead of inserting
 * another.
 */
class UpsertKeepsKeyTest extends TestHelper {
  @Override
  protected void beginTest() {
    command("CREATE DOCUMENT TYPE T");
    command("CREATE PROPERTY T.k INTEGER");
    command("CREATE INDEX ON T (k) UNIQUE");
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
  void aNullAssignedToTheKeyKeepsTheKey() {
    command("UPDATE T SET k = null, v = 1 UPSERT WHERE k = 6");
    command("UPDATE T MERGE {\"k\": null, \"v\": 2} UPSERT WHERE k = 6");
    command("UPDATE T CONTENT {\"k\": null, \"v\": 3} UPSERT WHERE k = 6");
    assertThat(rows()).containsExactly("k=6 v=3");
  }

  @Test
  void aKeyAnOperationSetsKeepsThatValue() {
    command("UPDATE T SET k = 9 UPSERT WHERE k = 6");
    command("UPDATE T CONTENT {\"k\": 10, \"v\": 1} UPSERT WHERE k = 7");
    assertThat(rows()).containsExactlyInAnyOrder("k=9 v=null", "k=10 v=1");
  }

  @Test
  void aRecordTheUpsertFindsKeepsTheKeyAfterContent() {
    command("INSERT INTO T SET k = 6, v = 0, w = 0");
    command("UPDATE T CONTENT {\"v\": 1} UPSERT WHERE k = 6");
    assertThat(rows()).containsExactly("k=6 v=1");
    assertThat(property("w")).isNull();
  }

  @Test
  void aPlainUpdateContentStillReplacesTheWholeRecord() {
    command("INSERT INTO T SET k = 6, v = 0");
    command("UPDATE T CONTENT {\"v\": 1} WHERE k = 6");
    assertThat(rows()).containsExactly("k=null v=1");
  }

  @Test
  void aParameterKeyIsKept() {
    for (int i = 1; i <= 3; i++) {
      final Map<String, Object> params = Map.of("k", 6, "content", Map.of("v", i));
      database.transaction(() -> database.command("sql", "UPDATE T CONTENT :content UPSERT WHERE k = :k", params).close());
    }
    assertThat(rows()).containsExactly("k=6 v=3");
  }

  @Test
  void everyPropertyOfACompositeKeyIsKept() {
    command("CREATE DOCUMENT TYPE C");
    command("CREATE PROPERTY C.k INTEGER");
    command("CREATE PROPERTY C.j INTEGER");
    command("CREATE INDEX ON C (k, j) UNIQUE");
    command("UPDATE C CONTENT {\"v\": 1} UPSERT WHERE j = 7 AND k = 6");
    command("UPDATE C REMOVE j UPSERT WHERE k = 6 AND j = 7");
    command("UPDATE C CONTENT {\"v\": 3} UPSERT WHERE k = 6 AND j = 7");
    assertThat(database.query("sql", "SELECT k, j, v FROM C").stream()
        .map(r -> r.getProperty("k") + " " + r.getProperty("j") + " " + r.getProperty("v")).toList()).containsExactly("6 7 3");
  }

  /** Only the key is kept: the operations do to the other properties of the WHERE what the statement says. */
  @Test
  void aPropertyOfTheWhereThatIsNotInTheKeyCanBeRemoved() {
    command("INSERT INTO T SET k = 6, v = 0, status = 'old'");
    command("UPDATE T REMOVE status UPSERT WHERE k = 6 AND status = 'old'");
    assertThat(rows()).containsExactly("k=6 v=0");
    assertThat(property("status")).isNull();

    command("UPDATE T SET status = 'old' WHERE k = 6");
    command("UPDATE T CONTENT {\"v\": 1} UPSERT WHERE k = 6 AND status = 'old'");
    assertThat(rows()).containsExactly("k=6 v=1");
    assertThat(property("status")).isNull();
  }

  @Test
  void aPropertyOfTheWhereThatIsNotInTheKeyIsRemovedFromAnInsertedRecordToo() {
    command("UPDATE T REMOVE status UPSERT WHERE k = 6 AND status = 'old'");
    assertThat(rows()).containsExactly("k=6 v=null");
    assertThat(property("status")).isNull();
  }

  @Test
  void returnAfterAnswersTheKeyAndReturnBeforeTheRecordAsItWas() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "UPDATE T CONTENT {\"v\": 1} UPSERT RETURN AFTER WHERE k = 6")) {
        final Result after = rs.next();
        assertThat(after.<Integer>getProperty("k")).isEqualTo(6);
        assertThat(after.<Integer>getProperty("v")).isEqualTo(1);
      }
    });
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "UPDATE T CONTENT {\"v\": 2} UPSERT RETURN BEFORE WHERE k = 6")) {
        final Result before = rs.next();
        assertThat(before.<Integer>getProperty("k")).isEqualTo(6);
        assertThat(before.<Integer>getProperty("v")).isEqualTo(1);
      }
    });
    assertThat(rows()).containsExactly("k=6 v=2");
  }

  private void command(final String sql) {
    database.transaction(() -> database.command("sql", sql).close());
  }

  private Object property(final String name) {
    return database.query("sql", "SELECT " + name + " FROM T").next().getProperty(name);
  }

  private List<String> rows() {
    return database.query("sql", "SELECT k, v FROM T").stream()
        .map(r -> "k=" + r.getProperty("k") + " v=" + r.getProperty("v")).toList();
  }
}
