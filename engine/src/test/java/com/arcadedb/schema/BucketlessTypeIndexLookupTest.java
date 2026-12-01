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
package com.arcadedb.schema;

import com.arcadedb.TestHelper;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code ALTER TYPE ... BUCKET -} can legitimately leave a type without buckets. An index declared on such a type is still held by
 * the buckets of its sub types, and a lookup through it must find their records instead of refusing to pick a bucket for the keys.
 */
class BucketlessTypeIndexLookupTest extends TestHelper {

  private void createHierarchy() {
    database.command("sql", "CREATE VERTEX TYPE Base");
    database.command("sql", "CREATE PROPERTY Base.c DOUBLE");
    database.command("sql", "CREATE VERTEX TYPE Child EXTENDS Base");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Base SET c = 1.5");
      database.command("sql", "INSERT INTO Child SET c = 2.5");
    });
    database.command("sql", "CREATE INDEX ON Base (c) NOTUNIQUE");
    database.command("sql", "ALTER TYPE Base BUCKET -Base_0");
  }

  private List<String> types(final String language, final String query) {
    final List<String> result = new ArrayList<>();
    try (final ResultSet rs = database.query(language, query)) {
      while (rs.hasNext())
        result.add(rs.next().<String>getProperty("t"));
    }
    return result;
  }

  @Test
  void sqlLookupOnTheTypeWithoutBucketsFindsTheSubTypeRecord() {
    createHierarchy();
    assertThat(database.getSchema().getType("Base").getBuckets(false)).isEmpty();
    assertThat(types("sql", "SELECT @type AS t FROM Base WHERE c = 2.5")).containsExactly("Child");
  }

  @Test
  void sqlLookupOnTheSubTypeThroughTheInheritedIndexFindsItsRecord() {
    createHierarchy();
    assertThat(types("sql", "SELECT @type AS t FROM Child WHERE c = 2.5")).containsExactly("Child");
    assertThat(types("sql", "SELECT @type AS t FROM Child WHERE c = 1.5")).isEmpty();
  }

  @Test
  void cypherLookupOnTheTypeWithoutBuckets() {
    createHierarchy();
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:Base) WHERE n.c = 2.5 RETURN count(n) AS count")) {
      assertThat(rs.next().<Long>getProperty("count")).isEqualTo(1L);
    }
  }

  @Test
  void indexGetOnTheTypeWithoutBuckets() {
    createHierarchy();
    final TypeIndex index = database.getSchema().getType("Base").getAllIndexes(true).iterator().next();
    assertThat(index.get(new Object[] { 2.5 }).hasNext()).isTrue();
    assertThat(index.get(new Object[] { 1.5 }).hasNext()).isFalse();
  }
}
