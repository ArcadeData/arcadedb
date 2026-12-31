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
import com.arcadedb.database.Document;
import com.arcadedb.database.EmbeddedDocument;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A SQL UPDATE that writes into a nested path of a property (a key of a map, an element of a list, a property of an embedded
 * document): what is refused, with a message that names the cause, and the conversion of the written element to the declared
 * type of a {@code LIST OF <T>} / {@code MAP OF <T>} property, as the whole-value write converts it.
 */
class UpdateNestedTargetTest extends TestHelper {

  @BeforeEach
  void createNestedTargets() {
    database.command("sql", "CREATE DOCUMENT TYPE D");
    database.command("sql", "CREATE PROPERTY D.n INTEGER");
    database.command("sql", "CREATE PROPERTY D.s STRING");
    database.command("sql", "CREATE PROPERTY D.m MAP");
    database.command("sql", "CREATE PROPERTY D.l LIST OF STRING");
    database.transaction(() -> database.command("sql", "INSERT INTO D SET n = 5, s = 'abc', m = {k: 1}, l = ['x']"));
    // a second record whose map and list have no value at all
    database.transaction(() -> database.command("sql", "INSERT INTO D SET n = 6, s = 'abc'"));
  }

  // Regression: #14041
  @Test
  void writingIntoAMapThatHasNoValueIsRefused() {
    assertRefused("UPDATE D SET m.kk = 1 WHERE n = 6", "kk", "has no value", "MAP");
    assertRefused("UPDATE D SET l[0] = 'z' WHERE n = 6", "[0]", "has no value", "LIST");
  }

  // Regression: #14041
  @Test
  void writingIntoAPropertyThatIsNotACollectionIsRefused() {
    assertRefused("UPDATE D SET n.kk = 1 WHERE n = 5", "kk", "Integer", "MAP");
    assertRefused("UPDATE D SET s.kk = 1 WHERE n = 5", "kk", "String", "MAP");
    assertRefused("UPDATE D SET l.kk = 1 WHERE n = 5", "kk", "ArrayList", "MAP");
    assertRefused("UPDATE D SET @rid.x = 1 WHERE n = 5", "x", "MAP");
    assertRefused("UPDATE D SET s[0] = 'z' WHERE n = 5", "[0]", "String", "LIST");
  }

  // Regression: #14041
  @Test
  void removingFromAPropertyThatIsNotACollectionIsRefused() {
    assertRefused("UPDATE D REMOVE s[0] WHERE n = 5", "String", "LIST");
    assertRefused("UPDATE D REMOVE n[0] WHERE n = 5", "Integer", "LIST");
    assertRefused("UPDATE D REMOVE n.kk WHERE n = 5", "kk", "Integer", "MAP");
  }

  // Regression: #14041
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

  // Regression: #14041
  @Test
  void aRefusedWriteLeavesTheRecordUnchanged() {
    assertThatThrownBy(() -> database.command("sql", "UPDATE D SET s[0] = 'z' WHERE n = 5"))
        .isInstanceOf(CommandSemanticException.class);

    try (final var rs = database.query("sql", "SELECT s FROM D WHERE n = 5")) {
      assertThat(rs.next().<String>getProperty("s")).isEqualTo("abc");
    }
  }

  // Regression: #14041
  @Test
  void aListIndexThatIsNotANumberIsRefusedAsAWrongIndex() {
    assertRefused("UPDATE D SET l['a'] = 'z' WHERE n = 5", "[a]", "index", "integer");
    assertRefused("UPDATE D SET l[nothing] = 'z' WHERE n = 5", "index", "integer");
  }

  // Regression: #14041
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

  // Regression: #14041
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

  // Regression: #14041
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

  // Regression: #14041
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

  // Regression: #14041
  @Test
  void writingARangePastTheEndOfAListGrowsIt() {
    // a single index past the end grows the list up to it, the range used to answer an IndexOutOfBoundsException
    database.transaction(() -> database.command("sql", "UPDATE D SET l[1..3] = 'z' WHERE n = 5"));

    try (final var rs = database.query("sql", "SELECT l FROM D WHERE n = 5")) {
      assertThat(rs.next().<List<Object>>getProperty("l")).containsExactly("x", "z", "z");
    }
  }

  @BeforeEach
  void createTypedCollections() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Emb");
      database.command("sql", "CREATE PROPERTY Emb.x INTEGER");
      database.command("sql", "CREATE DOCUMENT TYPE V");
      database.command("sql", "CREATE PROPERTY V.ld LIST OF DATE");
      database.command("sql", "CREATE PROPERTY V.ll LIST OF LONG");
      database.command("sql", "CREATE PROPERTY V.md MAP OF DOUBLE");
      database.command("sql", "CREATE PROPERTY V.li LIST OF INTEGER");
      database.command("sql", "CREATE PROPERTY V.lf LIST OF FLOAT");
      database.command("sql", "CREATE PROPERTY V.le LIST OF Emb");
      database.command("sql", "CREATE PROPERTY V.me MAP OF Emb");
      for (final String tag : new String[] { "nested", "whole" })
        database.command("sql", "INSERT INTO V SET tag = ?, ld = ['2020-01-01'], ll = [1], md = {'a': 1.5}, li = [1], lf = [1.5], "
            + "le = [{'x': 1}], me = {'k': {'x': 1}}", tag);
    });
  }

  // Regression: #14979
  @Test
  void nestedElementIsStoredLikeTheWholeValue() {
    database.transaction(() -> {
      database.command("sql", "UPDATE V SET ld[0] = '2021-03-04 15:16:17'.asDateTime(), ll[0] = 7, md.a = 2, li[0] = '5', lf[0] = 2.5, "
          + "le[0] = {'x': '2'}, me.k = {'x': '3'} WHERE tag = 'nested'");
      database.command("sql", "UPDATE V SET ld = ['2021-03-04 15:16:17'.asDateTime()], ll = [7], md = {'a': 2}, li = ['5'], lf = [2.5], "
          + "le = [{'x': '2'}], me = {'k': {'x': '3'}} WHERE tag = 'whole'");
    });

    final Document nested = load("nested");
    final Document whole = load("whole");
    for (final Document doc : new Document[] { nested, whole }) {
      assertThat(doc.getList("ld").getFirst()).isEqualTo(LocalDate.of(2021, 3, 4));
      assertThat(doc.getList("ll").getFirst()).isEqualTo(7L);
      assertThat(doc.getMap("md").get("a")).isEqualTo(2.0d);
      assertThat(doc.getList("li").getFirst()).isEqualTo(5);
      assertThat(doc.getList("lf").getFirst()).isEqualTo(2.5f);

      // the element replaces the one at [0]: it is not also appended to the list the record holds
      assertThat(doc.getList("le")).hasSize(1);
      final Object listElement = doc.getList("le").getFirst();
      assertThat(listElement).isInstanceOf(EmbeddedDocument.class);
      assertThat(((EmbeddedDocument) listElement).getTypeName()).isEqualTo("Emb");
      assertThat(((EmbeddedDocument) listElement).get("x")).isEqualTo(2);

      assertThat(doc.getMap("me")).hasSize(1);
      final Object mapValue = doc.getMap("me").get("k");
      assertThat(mapValue).isInstanceOf(EmbeddedDocument.class);
      assertThat(((EmbeddedDocument) mapValue).get("x")).isEqualTo(3);
    }
  }

  // Regression: #14979
  @Test
  void bracketMapKeyAndCompoundAssignmentConvertToo() {
    database.transaction(() -> database.command("sql", "UPDATE V SET md['b'] = 4, ll[0] += 1 WHERE tag = 'nested'"));

    final Document nested = load("nested");
    assertThat(nested.getMap("md").get("b")).isEqualTo(4.0d);
    assertThat(nested.getList("ll").getFirst()).isEqualTo(2L);

    // several indexes in one selector: every written element is converted
    database.transaction(() -> database.command("sql", "UPDATE V SET ll[0,1] = 5 WHERE tag = 'nested'"));
    assertThat(load("nested").getList("ll")).containsExactly(5L, 5L);
  }

  // Regression: #14979
  @Test
  void byItemIndexAgreesWithTheScan() {
    database.transaction(() -> {
      database.command("sql", "UPDATE V SET ld[0] = '2021-03-04 15:16:17'.asDateTime() WHERE tag = 'nested'");
      database.command("sql", "UPDATE V SET ld = ['2021-03-04 15:16:17'.asDateTime()] WHERE tag = 'whole'");
    });

    final String query = "SELECT tag FROM V WHERE ld CONTAINS '2021-03-04'.asDate() ORDER BY tag";
    assertThat(tags(query)).containsExactly("nested", "whole");

    database.transaction(() -> database.command("sql", "CREATE INDEX ON V (ld BY ITEM) NOTUNIQUE"));
    assertThat(tags(query)).containsExactly("nested", "whole");
  }

  // Regression: #14979
  @Test
  void replacingAnEmbeddedElementAndAnUntypedMapEntryStillWork() {
    database.transaction(() -> database.command("sql", "UPDATE V SET le[0] = {'x': 9} WHERE tag = 'nested'"));
    final Object element = load("nested").getList("le").getFirst();
    assertThat(((EmbeddedDocument) element).get("x")).isEqualTo(9);

    // a map element of a map without a declared OF type is stored as it is
    database.transaction(() -> {
      database.command("sql", "UPDATE V SET free = {'a': 1} WHERE tag = 'nested'");
      database.command("sql", "UPDATE V SET free.a = '2021-03-04' WHERE tag = 'nested'");
    });
    assertThat(load("nested").getMap("free").get("a")).isEqualTo("2021-03-04");
  }

  // Regression: #14979
  @Test
  void rangeWriteConvertsTheValueItWritesIntoEverySlot() {
    database.transaction(() -> database.command("sql", "UPDATE V SET ll = [1, 2, 3] WHERE tag = 'nested'"));
    database.transaction(() -> database.command("sql", "UPDATE V SET ll[0..2] = 9 WHERE tag = 'nested'"));
    assertThat(load("nested").getList("ll")).containsExactly(9L, 9L, 3L);

    // a range writes the right-hand value into each slot as it is, never unpacked: a list is no LONG element and is refused
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE V SET ll[0..2] = [4, 5] WHERE tag = 'nested'")))
        .hasMessageContaining("'V.ll' has been declared as LIST of 'LONG'");
    assertThat(load("nested").getList("ll")).containsExactly(9L, 9L, 3L);
  }

  // Regression: #14979
  @Test
  void inconvertibleElementIsRefusedAndTheRecordIsLeftAsItWas() {
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE V SET li[0] = 'abc' WHERE tag = 'nested'")))
        .hasMessageContaining("property 'li'").rootCause().hasMessageContaining("abc");
    assertThat(load("nested").getList("li")).containsExactly(1);
  }

  // Regression: #14979
  @Test
  void aModifierThatWritesNoElementIsNotConverted() {
    // a property name on a List is no element of it: refused by the target, as before, not by the element conversion
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE V SET li.x = 'abc' WHERE tag = 'nested'")))
        .hasMessageContaining("only a MAP or a document can be written into");
    assertThat(load("nested").getList("li")).containsExactly(1);
  }

  private void assertRefused(final String sql, final String... messageParts) {
    assertThatThrownBy(() -> database.command("sql", sql)).isInstanceOf(CommandSemanticException.class)
        .hasMessageContainingAll(messageParts);
  }

  private Document load(final String tag) {
    try (final ResultSet rs = database.query("sql", "SELECT FROM V WHERE tag = ?", tag)) {
      return rs.next().toElement();
    }
  }

  private List<String> tags(final String query) {
    final List<String> tags = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        tags.add(row.getProperty("tag"));
      }
    }
    return tags;
  }
}
