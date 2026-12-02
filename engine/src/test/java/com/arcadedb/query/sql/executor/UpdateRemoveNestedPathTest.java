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

  private void insertEmbedded(final int k) {
    database.command("sql",
        "INSERT INTO T CONTENT {\"k\":" + k + ",\"e\":{\"@type\":\"E\",\"l\":[{\"x\":1,\"y\":2},{\"x\":3}],\"m\":{\"a\":1,\"b\":2}}}");
    database.commit();
    database.begin();
  }

  private void insertList(final int k) {
    database.command("sql", "INSERT INTO T CONTENT {\"k\":" + k + ",\"l\":[{\"x\":1,\"y\":2},{\"x\":3},{\"x\":5}]}");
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
    database.commit();
    database.begin();
    return database.query("sql", "SELECT FROM T WHERE k = ?", k).next().toElement().asDocument();
  }
}
