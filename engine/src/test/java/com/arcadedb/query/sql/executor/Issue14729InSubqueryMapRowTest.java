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

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #14729: {@code x IN (SELECT m FROM Q)} where the column {@code m} holds a MAP matched every scalar
 * equal to one of the map's values. A map is one value, as in the literal list and LET forms; a LIST column is still matched item
 * by item.
 */
class Issue14729InSubqueryMapRowTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE DOCUMENT TYPE Q");
    database.command("sql", "CREATE DOCUMENT TYPE I");
    database.command("sql", "CREATE PROPERTY I.x INTEGER");
    database.command("sql", "CREATE INDEX ON I (x) NOTUNIQUE");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO P CONTENT [{\"k\":1,\"x\":1},{\"k\":2,\"x\":5},{\"k\":3,\"x\":{\"a\":5,\"b\":1}},"
          + "{\"k\":4,\"x\":\"a\"},{\"k\":5,\"x\":[5,1]}]");
      database.command("sql", "INSERT INTO Q CONTENT [{\"m\":{\"a\":5,\"b\":1},\"l\":[5,1]}]");
      database.command("sql", "INSERT INTO I CONTENT [{\"k\":1,\"x\":1},{\"k\":2,\"x\":5},{\"k\":3,\"x\":7}]");
    });
  }

  @Test
  void mapRowMatchesOnlyTheMap() {
    assertThat(keys("SELECT k FROM P WHERE x IN (SELECT m FROM Q) ORDER BY k")).containsExactly(3);
    assertThat(keys("SELECT k FROM P WHERE x IN (SELECT {'a':5,'b':1} AS m) ORDER BY k")).containsExactly(3);
    assertThat(keys("SELECT k FROM P WHERE x IN (SELECT m FROM Q WHERE m.a = 5) ORDER BY k")).containsExactly(3);
  }

  @Test
  void sameAnswerAsTheListAndLetForms() {
    final List<Integer> expected = keys("SELECT k FROM P WHERE x IN [{\"a\":5,\"b\":1}] ORDER BY k");
    assertThat(expected).containsExactly(3);
    assertThat(keys("SELECT k FROM P LET $l = (SELECT m FROM Q) WHERE x IN $l.m ORDER BY k")).isEqualTo(expected);
    assertThat(keys("SELECT k FROM P WHERE x = (SELECT m FROM Q)[0].m ORDER BY k")).isEqualTo(expected);
    assertThat(keys("SELECT k FROM P WHERE x IN (SELECT m FROM Q) ORDER BY k")).isEqualTo(expected);
  }

  @Test
  void notInKeepsTheScalarsEqualToAMapValue() {
    assertThat(keys("SELECT k FROM P WHERE x NOT IN (SELECT m FROM Q) ORDER BY k")).containsExactly(1, 2, 4, 5);
  }

  @Test
  void indexedPropertyIsNotMatchedByAMapValue() {
    assertThat(keys("SELECT k FROM I WHERE x IN (SELECT m FROM Q) ORDER BY k")).isEmpty();
    assertThat(keys("SELECT k FROM I WHERE x NOT IN (SELECT m FROM Q) ORDER BY k")).containsExactly(1, 2, 3);
  }

  @Test
  void listRowIsStillMatchedItemByItem() {
    assertThat(keys("SELECT k FROM P WHERE x IN (SELECT l FROM Q) ORDER BY k")).containsExactly(1, 2, 5);
  }

  /** {@code =} against one sub-query row compares its first property the same way: a map is one value there too. */
  @Test
  void equalityWithAMapRowMatchesOnlyTheMap() {
    assertThat(keys("SELECT k FROM P WHERE x = (SELECT m FROM Q)[0] ORDER BY k")).containsExactly(3);
    assertThat(keys("SELECT k FROM P WHERE x <> (SELECT m FROM Q)[0] ORDER BY k")).containsExactly(1, 2, 4, 5);
  }

  /** A BINARY value is one value too, not a sequence of bytes: a scalar equal to one of its bytes is no match. */
  @Test
  void binaryRowIsOneValue() {
    database.command("sql", "CREATE DOCUMENT TYPE B");
    database.command("sql", "CREATE PROPERTY B.b BINARY");
    database.transaction(() -> {
      database.newDocument("B").set("b", new byte[] { 5, 1 }).save();
      // distinct arrays: an equal content matches, a different content does not
      database.newDocument("P").set("k", 6).set("x", new byte[] { 5, 1 }).save();
      database.newDocument("P").set("k", 7).set("x", new byte[] { 5, 2 }).save();
    });

    assertThat(keys("SELECT k FROM P WHERE x IN (SELECT b FROM B) ORDER BY k")).contains(6).doesNotContain(1, 2, 7);
    assertThat(keys("SELECT k FROM P WHERE x = (SELECT b FROM B)[0] ORDER BY k")).contains(6).doesNotContain(1, 2, 7);
    assertThat(keys("SELECT k FROM P WHERE x NOT IN (SELECT b FROM B) ORDER BY k")).contains(1, 2, 7).doesNotContain(6);
    assertThat(keys("SELECT k FROM I WHERE x IN (SELECT b FROM B) ORDER BY k")).isEmpty();
    assertThat(keys("SELECT k FROM P WHERE x IN (SELECT b FROM B) ORDER BY k")).isEqualTo(
        keys("SELECT k FROM P WHERE x IN ? ORDER BY k", List.of(new byte[] { 5, 1 })));
  }

  private List<Integer> keys(final String sql, final Object... args) {
    final List<Integer> out = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql, args)) {
      while (rs.hasNext())
        out.add(rs.next().<Number>getProperty("k").intValue());
    }
    return out;
  }
}
