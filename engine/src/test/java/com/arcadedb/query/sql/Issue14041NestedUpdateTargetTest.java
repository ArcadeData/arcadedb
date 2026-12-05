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
import com.arcadedb.exception.CommandSemanticException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14041: a SQL UPDATE that writes into a nested path of a property - a key of a map, an element of a list - refused the
 * write in three different ways: a raw NullPointerException (HTTP 500), a raw IllegalStateException (HTTP 500) and a silent
 * no-op the statement reported as a change ("count: 1") while the record was untouched. Every one of them is refused cleanly
 * now, with a message that names the cause.
 */
class Issue14041NestedUpdateTargetTest extends TestHelper {

  @BeforeEach
  void createSchema() {
    database.command("sql", "CREATE DOCUMENT TYPE D");
    database.command("sql", "CREATE PROPERTY D.n INTEGER");
    database.command("sql", "CREATE PROPERTY D.s STRING");
    database.command("sql", "CREATE PROPERTY D.m MAP");
    database.command("sql", "CREATE PROPERTY D.l LIST OF STRING");
    database.transaction(() -> database.command("sql", "INSERT INTO D SET n = 5, s = 'abc', m = {k: 1}, l = ['x']"));
    // a second record whose map and list have no value at all
    database.transaction(() -> database.command("sql", "INSERT INTO D SET n = 6, s = 'abc'"));
  }

  @Test
  void writingIntoAMapThatHasNoValueIsRefused() {
    assertRefused("UPDATE D SET m.kk = 1 WHERE n = 6", "kk", "has none", "MAP");
    assertRefused("UPDATE D SET l[0] = 'z' WHERE n = 6", "[0]", "has none", "LIST");
  }

  @Test
  void writingIntoAPropertyThatIsNotACollectionIsRefused() {
    assertRefused("UPDATE D SET n.kk = 1 WHERE n = 5", "kk", "Integer", "MAP");
    assertRefused("UPDATE D SET s.kk = 1 WHERE n = 5", "kk", "String", "MAP");
    assertRefused("UPDATE D SET l.kk = 1 WHERE n = 5", "kk", "ArrayList", "MAP");
    assertRefused("UPDATE D SET @rid.x = 1 WHERE n = 5", "x", "MAP");
    assertRefused("UPDATE D SET s[0] = 'z' WHERE n = 5", "[0]", "String", "LIST");
  }

  @Test
  void removingFromAPropertyThatIsNotACollectionIsRefused() {
    assertRefused("UPDATE D REMOVE s[0] WHERE n = 5", "String", "LIST");
    assertRefused("UPDATE D REMOVE n[0] WHERE n = 5", "Integer", "LIST");
    assertRefused("UPDATE D REMOVE n.kk WHERE n = 5", "kk", "Integer", "MAP");
  }

  @Test
  void theWriteThatCanLandStillWorks() {
    database.transaction(() -> database.command("sql", "UPDATE D SET m.kk = 1 WHERE n = 5"));
    database.transaction(() -> database.command("sql", "UPDATE D SET l[0] = 'z' WHERE n = 5"));

    try (final var rs = database.query("sql", "SELECT m, l FROM D WHERE n = 5")) {
      final var row = rs.next();
      assertThat(row.<Map<String, Object>>getProperty("m")).containsEntry("k", 1).containsEntry("kk", 1);
      assertThat(row.<List<Object>>getProperty("l")).containsExactly("z");
    }

    // the removal of a key of a map still works
    database.transaction(() -> database.command("sql", "UPDATE D REMOVE m.k WHERE n = 5"));
    try (final var rs = database.query("sql", "SELECT m FROM D WHERE n = 5")) {
      assertThat(rs.next().<Map<String, Object>>getProperty("m")).containsEntry("kk", 1).doesNotContainKey("k");
    }
  }

  @Test
  void aRefusedWriteLeavesTheRecordUnchanged() {
    assertThatThrownBy(() -> database.command("sql", "UPDATE D SET s[0] = 'z' WHERE n = 5"))
        .isInstanceOf(CommandSemanticException.class);

    try (final var rs = database.query("sql", "SELECT s FROM D WHERE n = 5")) {
      assertThat(rs.next().<String>getProperty("s")).isEqualTo("abc");
    }
  }

  private void assertRefused(final String sql, final String... messageParts) {
    assertThatThrownBy(() -> database.command("sql", sql)).isInstanceOf(CommandSemanticException.class)
        .hasMessageContainingAll(messageParts);
  }
}
