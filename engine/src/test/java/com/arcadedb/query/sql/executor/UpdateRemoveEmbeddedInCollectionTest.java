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
import com.arcadedb.database.Document;
import com.arcadedb.database.EmbeddedDocument;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #14842: modifying an embedded document that is an element of a LIST or a MAP property (SQL
 * {@code UPDATE ... REMOVE l[0].x}, or {@code modify()} on the element) failed with a ClassCastException, because the element
 * read the property back expecting to find itself there instead of the collection that holds it.
 */
public class UpdateRemoveEmbeddedInCollectionTest extends TestHelper {
  public UpdateRemoveEmbeddedInCollectionTest() {
    autoStartTx = true;
  }

  @Override
  public void beginTest() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.command("sql", "CREATE DOCUMENT TYPE Emb");
      database.command("sql", "CREATE PROPERTY T.l LIST OF Emb");
      database.command("sql", "CREATE PROPERTY T.m MAP OF Emb");
    });
  }

  @Test
  void removeFieldOfListElement() {
    insert(1);

    database.command("sql", "UPDATE T REMOVE l[0].x WHERE k = 1");

    final List<?> l = reread(1).getList("l");
    assertThat(field(l.get(0), "x")).isNull();
    assertThat(field(l.get(0), "y")).isEqualTo(4);
    assertThat(field(l.get(1), "x")).isEqualTo(3);
  }

  @Test
  void removeFieldOfSecondOfTwoEqualElementsLeavesTheFirst() {
    insert(2);

    database.command("sql", "UPDATE T REMOVE l[1].x WHERE k = 2");

    final List<?> l = reread(2).getList("l");
    assertThat(field(l.get(0), "x")).isEqualTo(3);
    assertThat(field(l.get(1), "x")).isNull();
    assertThat(field(l.get(1), "y")).isEqualTo(4);
  }

  @Test
  void removeFieldOfMapValue() {
    insert(3);

    database.command("sql", "UPDATE T REMOVE m['a'].x WHERE k = 3");

    final Map<String, Object> m = reread(3).getMap("m");
    assertThat(field(m.get("a"), "x")).isNull();
    assertThat(field(m.get("a"), "y")).isEqualTo(10);
  }

  @Test
  void returnBeforeShowsTheElementBeforeTheRemoval() {
    insert(4);

    final ResultSet rs = database.command("sql", "UPDATE T REMOVE l[0].x RETURN BEFORE l WHERE k = 4");
    final List<?> before = rs.next().getProperty("l");
    assertThat(field(before.get(0), "x")).isEqualTo(3);

    assertThat(field(reread(4).getList("l").get(0), "x")).isNull();
  }

  @Test
  void removeTogetherWithSetAndRepeated() {
    insert(5);

    database.command("sql", "UPDATE T SET v = 1 REMOVE l[0].x WHERE k = 5");
    database.command("sql", "UPDATE T REMOVE l[0].x WHERE k = 5");
    database.command("sql", "UPDATE T REMOVE l[5].x WHERE k = 5");

    final Document row = reread(5);
    assertThat(row.getInteger("v")).isEqualTo(1);
    final List<?> l = row.getList("l");
    assertThat(l).hasSize(2);
    assertThat(field(l.get(0), "x")).isNull();
    assertThat(field(l.get(0), "y")).isEqualTo(4);
  }

  @Test
  void modifyListElementThroughJavaApi() {
    final RID rid = insert(6);
    database.commit();
    database.begin();

    final MutableDocument owner = rid.asDocument().modify();
    final EmbeddedDocument element = (EmbeddedDocument) ((List<?>) owner.get("l")).get(1);
    element.modify().set("x", 42);
    owner.save();

    final List<?> l = reread(6).getList("l");
    assertThat(field(l.get(0), "x")).isEqualTo(3);
    assertThat(field(l.get(1), "x")).isEqualTo(42);
  }

  private RID insert(final int k) {
    final ResultSet rs = database.command("sql", "INSERT INTO T SET k = " + k
        + ", l = [{'@type':'Emb','x':3,'y':4},{'@type':'Emb','x':3,'y':4}], m = {'a':{'@type':'Emb','x':9,'y':10}}");
    return rs.next().getIdentity().get();
  }

  private Document reread(final int k) {
    // re-read in a fresh transaction to confirm it was actually persisted, not just kept in memory
    database.commit();
    database.begin();
    return database.query("sql", "SELECT FROM T WHERE k = ?", k).next().getElement().get().asDocument();
  }

  private static Object field(final Object element, final String name) {
    return element instanceof Document doc ? doc.get(name) : ((Map<?, ?>) element).get(name);
  }
}
