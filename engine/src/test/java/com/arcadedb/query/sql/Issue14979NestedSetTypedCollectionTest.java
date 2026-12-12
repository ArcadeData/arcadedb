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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * #14979: {@code UPDATE ... SET l[i] = v} and {@code SET m.k = v} on a {@code LIST OF <T>} / {@code MAP OF <T>} property wrote the
 * right-hand value into the stored collection as it was, so the element was not converted to the declared type the way the
 * whole-value write converts it: a LIST OF DATE kept a time of day (and a BY ITEM index then disagreed with the scan), a LIST OF
 * LONG held an INTEGER, and a convertible value ('5' into a LIST OF INTEGER, a map into a LIST OF Emb) was refused.
 */
class Issue14979NestedSetTypedCollectionTest extends TestHelper {

  @BeforeEach
  void createSchema() {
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

  @Test
  void inconvertibleElementIsRefusedAndTheRecordIsLeftAsItWas() {
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE V SET li[0] = 'abc' WHERE tag = 'nested'")))
        .hasMessageContaining("property 'li'").rootCause().hasMessageContaining("abc");
    assertThat(load("nested").getList("li")).containsExactly(1);
  }

  @Test
  void aModifierThatWritesNoElementIsNotConverted() {
    // a property name on a List is no element of it: refused by the target, as before, not by the element conversion (the
    // target's refusal is worded by issue #14041)
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE V SET li.x = 'abc' WHERE tag = 'nested'")))
        .hasMessageContaining("Cannot set the property 'x'").hasMessageContaining("only a MAP or a document can be written into");
    assertThat(load("nested").getList("li")).containsExactly(1);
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
