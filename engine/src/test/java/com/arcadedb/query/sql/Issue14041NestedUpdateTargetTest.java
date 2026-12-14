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
    assertRefused("UPDATE D SET m.kk = 1 WHERE n = 6", "kk", "has no value", "MAP");
    assertRefused("UPDATE D SET l[0] = 'z' WHERE n = 6", "[0]", "has no value", "LIST");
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

  @Test
  void aListIndexThatIsNotANumberIsRefusedAsAWrongIndex() {
    assertRefused("UPDATE D SET l['a'] = 'z' WHERE n = 5", "[a]", "index", "integer");
    assertRefused("UPDATE D SET l[nothing] = 'z' WHERE n = 5", "index", "integer");
  }

  @Test
  void anEmbeddedDocumentIsWrittenAndLosesAPropertyThroughTheDottedFormOnly() {
    database.command("sql", "CREATE DOCUMENT TYPE E");
    database.command("sql", "CREATE PROPERTY D.e EMBEDDED OF E");
    database.transaction(() -> database.command("sql", "INSERT INTO D SET n = 7, e = {\"@type\": \"E\", \"k\": 1, \"r\": 2}"));

    // the bracket form used to be dropped in silence while the statement reported the record as updated
    assertRefused("UPDATE D SET e['kk'] = 2 WHERE n = 7", "[kk]", "document", "SET e.k");

    database.transaction(() -> database.command("sql", "UPDATE D SET e.kd = 3 WHERE n = 7"));
    database.transaction(() -> database.command("sql", "UPDATE D REMOVE e.r WHERE n = 7"));

    try (final var rs = database.query("sql", "SELECT e.k AS k, e.kk AS kk, e.kd AS kd, e.r AS r FROM D WHERE n = 7")) {
      final var row = rs.next();
      assertThat(row.<Integer>getProperty("k")).isEqualTo(1);
      assertThat(row.<Integer>getProperty("kk")).isNull();
      assertThat(row.<Integer>getProperty("kd")).isEqualTo(3);
      assertThat(row.<Integer>getProperty("r")).isNull();
    }
  }

  @Test
  void removingFromAPropertyThatHasNoValueStaysANoOp() {
    // nothing to remove is not an error: the removal is idempotent
    database.transaction(() -> database.command("sql", "UPDATE D REMOVE l[0] WHERE n = 6"));
    database.transaction(() -> database.command("sql", "UPDATE D REMOVE l[0..1] WHERE n = 6"));
    database.transaction(() -> database.command("sql", "UPDATE D REMOVE m.k WHERE n = 6"));

    try (final var rs = database.query("sql", "SELECT l, m FROM D WHERE n = 6")) {
      final var row = rs.next();
      assertThat(row.<Object>getProperty("l")).isNull();
      assertThat(row.<Object>getProperty("m")).isNull();
    }
  }

  @Test
  void aVertexPropertyPathIsStillWrittenAndRemoved() {
    database.command("sql", "CREATE VERTEX TYPE V14041");
    database.transaction(() -> database.command("sql", "CREATE VERTEX V14041 SET name = 'a', m = {k: 1, r: 2}, l = ['x']"));

    database.transaction(() -> database.command("sql", "UPDATE V14041 SET m.kk = 3, l[1] = 'y' WHERE name = 'a'"));
    database.transaction(() -> database.command("sql", "UPDATE V14041 REMOVE m.r, l[0] WHERE name = 'a'"));

    try (final var rs = database.query("sql", "SELECT m, l FROM V14041 WHERE name = 'a'")) {
      final var row = rs.next();
      assertThat(row.<Map<String, Object>>getProperty("m")).containsOnlyKeys("k", "kk");
      assertThat(row.<List<Object>>getProperty("l")).containsExactly("y");
    }
  }

  @Test
  void writingARangeIntoAPropertyThatIsNotAListIsRefused() {
    assertRefused("UPDATE D SET l[0..1] = 'z' WHERE n = 6", "[0..1]", "has no value", "LIST");
    assertRefused("UPDATE D SET s[0..1] = 'z' WHERE n = 5", "[0..1]", "String", "LIST");
    assertRefused("UPDATE D SET m[0..1] = 'z' WHERE n = 5", "[0..1]", "LIST");

    try (final var rs = database.query("sql", "SELECT s, m FROM D WHERE n = 5")) {
      final var row = rs.next();
      assertThat(row.<String>getProperty("s")).isEqualTo("abc");
      assertThat(row.<Map<String, Object>>getProperty("m")).containsOnlyKeys("k");
    }
  }

  @Test
  void writingARangePastTheEndOfAListGrowsIt() {
    // a single index past the end grows the list up to it, the range used to answer an IndexOutOfBoundsException
    database.transaction(() -> database.command("sql", "UPDATE D SET l[1..3] = 'z' WHERE n = 5"));

    try (final var rs = database.query("sql", "SELECT l FROM D WHERE n = 5")) {
      assertThat(rs.next().<List<Object>>getProperty("l")).containsExactly("x", "z", "z");
    }
  }

  private void assertRefused(final String sql, final String... messageParts) {
    assertThatThrownBy(() -> database.command("sql", sql)).isInstanceOf(CommandSemanticException.class)
        .hasMessageContainingAll(messageParts);
  }
}
