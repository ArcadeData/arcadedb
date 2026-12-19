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
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #14848: {@code UPDATE ... REMOVE} answered the record updated and changed nothing when the path went
 * through a stored embedded document into a list or a map it holds ({@code e.l[0].x}, {@code e.m.a}), or removed a field from
 * several list elements at once ({@code l.x}, {@code l[0,1].x}).
 */
public class UpdateRemoveNestedPathTest extends TestHelper {
  public UpdateRemoveNestedPathTest() {
    autoStartTx = true;
  }

  @Override
  public void beginTest() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE E");
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.command("sql", "CREATE PROPERTY T.el LIST OF E");
      database.command("sql", "CREATE PROPERTY E.arr ARRAY_OF_LONGS");
    });
  }

  @Test
  void removeFieldOfListItemInsideEmbedded() {
    insertEmbedded(1);

    database.command("sql", "UPDATE T REMOVE e.l[0].x WHERE k = 1");

    final List<Map<String, Object>> l = embedded(1).getList("l");
    assertThat(l.get(0).containsKey("x")).isFalse();
    assertThat(l.get(0).get("y")).isEqualTo(2);
    assertThat(l.get(1).get("x")).isEqualTo(3);
  }

  @Test
  void removeListItemInsideEmbedded() {
    insertEmbedded(2);

    database.command("sql", "UPDATE T REMOVE e.l[0] WHERE k = 2");

    final List<Map<String, Object>> l = embedded(2).getList("l");
    assertThat(l).hasSize(1);
    assertThat(l.get(0).get("x")).isEqualTo(3);
  }

  @Test
  void removeMapKeyInsideEmbedded() {
    insertEmbedded(3);

    database.command("sql", "UPDATE T REMOVE e.m.a WHERE k = 3");

    final Map<String, Object> m = embedded(3).getMap("m");
    assertThat(m.containsKey("a")).isFalse();
    assertThat(m.get("b")).isEqualTo(2);
  }

  @Test
  void removeFieldOfEveryListItem() {
    insertList(4);

    database.command("sql", "UPDATE T REMOVE l.x WHERE k = 4");

    final List<Map<String, Object>> l = list(4);
    assertThat(l.get(0).containsKey("x")).isFalse();
    assertThat(l.get(0).get("y")).isEqualTo(2);
    assertThat(l.get(1).containsKey("x")).isFalse();
    assertThat(l.get(2).containsKey("x")).isFalse();
  }

  @Test
  void removeFieldOfSelectedListItems() {
    insertList(5);

    database.command("sql", "UPDATE T REMOVE l[0,2].x WHERE k = 5");

    final List<Map<String, Object>> l = list(5);
    assertThat(l.get(0).containsKey("x")).isFalse();
    assertThat(l.get(0).get("y")).isEqualTo(2);
    assertThat(l.get(1).get("x")).isEqualTo(3);
    assertThat(l.get(2).containsKey("x")).isFalse();
  }

  @Test
  void removeMapKeyByIndexInsideEmbedded() {
    insertEmbedded(6);

    database.command("sql", "UPDATE T REMOVE e.m['a'] WHERE k = 6");

    final Map<String, Object> m = embedded(6).getMap("m");
    assertThat(m.containsKey("a")).isFalse();
    assertThat(m.get("b")).isEqualTo(2);
  }

  @Test
  void removeMapKeyTwoEmbeddedLevelsDown() {
    insert("INSERT INTO T CONTENT {\"k\":7,\"e\":{\"@type\":\"E\",\"f\":{\"@type\":\"E\",\"m\":{\"a\":1,\"b\":2}}}}");

    database.command("sql", "UPDATE T REMOVE e.f.m.a WHERE k = 7");

    final Map<String, Object> m = embedded(7).getEmbedded("f").getMap("m");
    assertThat(m.containsKey("a")).isFalse();
    assertThat(m.get("b")).isEqualTo(2);
  }

  @Test
  void removeFieldOfListItemsMatchingACondition() {
    insertList(8);

    database.command("sql", "UPDATE T REMOVE l[x = 1].y WHERE k = 8");

    final List<Map<String, Object>> l = list(8);
    assertThat(l.get(0).containsKey("y")).isFalse();
    assertThat(l.get(0).get("x")).isEqualTo(1);
    assertThat(l.get(1).get("x")).isEqualTo(3);
  }

  @Test
  void returnBeforeKeepsTheImageBeforeTheRemoval() {
    insertEmbedded(9);

    final ResultSet rs = database.command("sql", "UPDATE T REMOVE e.l[0].x RETURN BEFORE WHERE k = 9");
    final Result before = rs.next();
    final Object beforeEmbedded = before.getProperty("e");
    final List<Map<String, Object>> beforeList = (List<Map<String, Object>>) (beforeEmbedded instanceof Document doc ?
        doc.getList("l") :
        ((Map<String, Object>) beforeEmbedded).get("l"));
    assertThat(beforeList.get(0).get("x")).isEqualTo(1);

    final List<Map<String, Object>> after = embedded(9).getList("l");
    assertThat(after.get(0).containsKey("x")).isFalse();
  }

  @Test
  void removeFieldOfEveryEmbeddedListItem() {
    insertEmbeddedList(12);

    database.command("sql", "UPDATE T REMOVE el.x WHERE k = 12");

    final List<?> l = reread(12).getList("el");
    assertThat(l).hasSize(3);
    for (final Object item : l)
      assertThat(((Document) item).has("x")).isFalse();
    assertThat(((Document) l.get(0)).getInteger("y")).isEqualTo(2);
  }

  @Test
  void removeFieldOfSelectedEmbeddedListItems() {
    insertEmbeddedList(13);

    database.command("sql", "UPDATE T REMOVE el[0,1].x WHERE k = 13");

    final List<?> l = reread(13).getList("el");
    assertThat(((Document) l.get(0)).has("x")).isFalse();
    assertThat(((Document) l.get(0)).getInteger("y")).isEqualTo(2);
    assertThat(((Document) l.get(1)).has("x")).isFalse();
    assertThat(((Document) l.get(2)).getInteger("x")).isEqualTo(5);
  }

  @Test
  void removeMapKeyOfEmbeddedListItem() {
    insertEmbeddedList(14);

    database.command("sql", "UPDATE T REMOVE el[0].m.a WHERE k = 14");

    final List<?> l = reread(14).getList("el");
    final Map<String, Object> m = ((Document) l.get(0)).getMap("m");
    assertThat(m.containsKey("a")).isFalse();
    assertThat(m.get("b")).isEqualTo(2);
    assertThat(((Document) l.get(0)).getInteger("x")).isEqualTo(1);
  }

  @Test
  void removeArrayItemInsideEmbedded() {
    insert("INSERT INTO T CONTENT {\"k\":15,\"e\":{\"@type\":\"E\",\"arr\":[1,2,3]}}");

    database.command("sql", "UPDATE T REMOVE e.arr[0] WHERE k = 15");

    final long[] arr = (long[]) embedded(15).get("arr");
    assertThat(arr).containsExactly(2L, 3L);
  }

  private void insertEmbeddedList(final int k) {
    insert("INSERT INTO T SET k = " + k + ", el =[{'@type':'E','x':1,'y':2,'m':{'a':1,'b':2}},"
        + "{'@type':'E','x':3,'y':2,'m':{'a':1,'b':2}},{'@type':'E','x':5,'y':2}]");
  }

  private void insertEmbedded(final int k) {
    insert("INSERT INTO T CONTENT {\"k\":" + k + ",\"e\":{\"@type\":\"E\",\"l\":[{\"x\":1,\"y\":2},{\"x\":3}],\"m\":{\"a\":1,\"b\":2}}}");
  }

  private void insertList(final int k) {
    insert("INSERT INTO T CONTENT {\"k\":" + k + ",\"l\":[{\"x\":1,\"y\":2},{\"x\":3},{\"x\":5}]}");
  }

  /**
   * Commits the insert: the UPDATE must read the record back from storage, where its embedded documents are immutable and hand out
   * a new list or map on every read. In the transaction that inserted it, the record still holds the mutable ones.
   */
  private void insert(final String sql) {
    database.command("sql", sql);
    database.commit();
    database.begin();
  }

  private EmbeddedDocument embedded(final int k) {
    return reread(k).getEmbedded("e");
  }

  private List<Map<String, Object>> list(final int k) {
    return reread(k).getList("l");
  }

  private Document reread(final int k) {
    // a fresh transaction reads what the update stored, not what it holds in memory
    database.commit();
    database.begin();
    return database.query("sql", "SELECT FROM T WHERE k = ?", k).next().toElement().asDocument();
  }
}
