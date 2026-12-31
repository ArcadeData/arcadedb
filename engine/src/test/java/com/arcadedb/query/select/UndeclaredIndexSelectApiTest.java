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
package com.arcadedb.query.select;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Document;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14484: an index openCypher creates on a property nothing declares keys every value by its text, so its keys order 12
 * before 7. The native select answered a range leaf and an ORDER BY served by that index from the text order: {@code id > 7}
 * returned nothing and {@code id < 25} missed the 7. Only the scan answers a range or a sort on such an index; an equality
 * still seeks it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class UndeclaredIndexSelectApiTest extends TestHelper {

  @BeforeEach
  void createData() {
    database.transaction(() -> database.command("opencypher", "CREATE (:C {id: 1}), (:C {id: 7}), (:C {id: 12}), (:C {id: 30})"));
    database.command("opencypher", "CREATE INDEX cid FOR (n:C) ON (n.id)");
    assertThat(database.getSchema().getType("C").existsProperty("id")).isFalse();
    assertThat(((IndexInternal) database.getSchema().getIndexByName("cid")).getKeyTypes()).containsExactly(Type.STRING);
  }

  @Test
  void rangeLeavesMatchTheScan() {
    assertThat(ids(database.select().fromType("C").where().property("id").gt().value(7).documents())).containsExactlyInAnyOrder(12, 30);
    assertThat(ids(database.select().fromType("C").where().property("id").ge().value(7).documents())).containsExactlyInAnyOrder(7, 12, 30);
    assertThat(ids(database.select().fromType("C").where().property("id").lt().value(7).documents())).containsExactlyInAnyOrder(1);
    assertThat(ids(database.select().fromType("C").where().property("id").lt().value(25).documents())).containsExactlyInAnyOrder(1, 7, 12);
    assertThat(ids(database.select().fromType("C").where().property("id").le().value(12).documents())).containsExactlyInAnyOrder(1, 7, 12);
    assertThat(ids(database.select().fromType("C").where().property("id").between().values(2, 20).documents())).containsExactlyInAnyOrder(7,
        12);
  }

  @Test
  void countAndExistsMatchTheScan() {
    assertThat(database.select().fromType("C").where().property("id").ge().value(7).compile().count()).isEqualTo(3L);
    assertThat(database.select().fromType("C").where().property("id").gt().value(7).compile().exists()).isTrue();
    assertThat(database.select().fromType("C").where().property("id").gt().value(30).compile().exists()).isFalse();
  }

  @Test
  void aRangeIsNotServedByTheIndex() {
    final SelectIterator<Document> it = database.select().fromType("C").where().property("id").gt().value(7).documents();
    assertThat(it.getMetrics().get("usedIndexes")).isEqualTo(0);
    assertThat(ids(it)).containsExactlyInAnyOrder(12, 30);
  }

  @Test
  void equalityStillUsesTheIndex() {
    final SelectIterator<Document> it = database.select().fromType("C").where().property("id").eq().value(12).documents();
    assertThat(ids(it)).containsExactly(12);
    assertThat(it.getMetrics().get("usedIndexes")).isEqualTo(1);
  }

  @Test
  void anInListIsSortedByTheValues() {
    assertThat(ids(database.select().fromType("C").where().property("id").in().value(List.of(30, 7, 12)).orderBy("id", true)
        .documents())).containsExactly(7, 12, 30);
    assertThat(ids(database.select().fromType("C").where().property("id").in().value(List.of(30, 7, 12)).orderBy("id", true).limit(2)
        .documents())).containsExactly(7, 12);
  }

  @Test
  void aCompositeIndexOrdersItsTrailingUndeclaredColumnByTheValues() {
    database.getSchema().createVertexType("D").createProperty("g", Type.STRING);
    database.transaction(() -> database.command("opencypher",
        "CREATE (:D {g: 'a', id: 1}), (:D {g: 'a', id: 7}), (:D {g: 'a', id: 12}), (:D {g: 'a', id: 30})"));
    database.command("opencypher", "CREATE INDEX did FOR (n:D) ON (n.g, n.id)");
    assertThat(database.getSchema().getType("D").existsProperty("id")).isFalse();

    assertThat(ids(database.select().fromType("D").where().property("g").eq().value("a").orderBy("id", true).documents()))
        .containsExactly(1, 7, 12, 30);
    assertThat(ids(database.select().fromType("D").where().property("g").eq().value("a").orderBy("id", true).limit(2).documents()))
        .containsExactly(1, 7);
    assertThat(ids(database.select().fromType("D").where().property("g").eq().value("a").orderBy("id", false).documents()))
        .containsExactly(30, 12, 7, 1);
  }

  @Test
  void declaringThePropertyAfterTheIndexDoesNotRestoreTheTextOrder() {
    database.getSchema().getType("C").createProperty("id", Type.INTEGER);
    assertThat(ids(database.select().fromType("C").where().property("id").gt().value(7).documents())).containsExactlyInAnyOrder(12, 30);
    assertThat(ids(database.select().fromType("C").where().property("id").lt().value(25).documents())).containsExactlyInAnyOrder(1, 7, 12);
  }

  private List<Integer> ids(final SelectIterator<Document> iterator) {
    final List<Integer> ids = new ArrayList<>();
    while (iterator.hasNext())
      ids.add(((Number) iterator.next().get("id")).intValue());
    return ids;
  }
}
