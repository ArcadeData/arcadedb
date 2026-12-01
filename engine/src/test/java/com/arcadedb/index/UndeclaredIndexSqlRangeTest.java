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
package com.arcadedb.index;

import com.arcadedb.TestHelper;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.select.SelectIterator;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An index openCypher creates on a property nothing declares keys every value by its text, so its keys order 12 before 7. SQL
 * answered a range predicate and an ORDER BY on the property from that order: {@code id < 7} returned 12 and 30, {@code id > 7}
 * nothing, and {@code ORDER BY id} gave 1, 12, 30, 7. Only the scan answers a range or a sort on such an index; an equality
 * still seeks it.
 */
class UndeclaredIndexSqlRangeTest extends TestHelper {

  @BeforeEach
  void createData() {
    database.transaction(() -> database.command("opencypher", "CREATE (:C {id: 1}), (:C {id: 7}), (:C {id: 12}), (:C {id: 30})"));
    database.command("opencypher", "CREATE INDEX cid FOR (n:C) ON (n.id)");
    assertThat(database.getSchema().getType("C").existsProperty("id")).isFalse();
    assertThat(((IndexInternal) database.getSchema().getIndexByName("cid")).getKeyTypes()).containsExactly(Type.STRING);
  }

  @Test
  void rangePredicatesMatchTheScan() {
    assertThat(ids("SELECT id FROM C WHERE id < 7 ORDER BY id")).containsExactly(1);
    assertThat(ids("SELECT id FROM C WHERE id <= 7 ORDER BY id")).containsExactly(1, 7);
    assertThat(ids("SELECT id FROM C WHERE id > 7 ORDER BY id")).containsExactly(12, 30);
    assertThat(ids("SELECT id FROM C WHERE id >= 7 ORDER BY id")).containsExactly(7, 12, 30);
    assertThat(ids("SELECT id FROM C WHERE id BETWEEN 2 AND 20 ORDER BY id")).containsExactly(7, 12);
    assertThat(ids("SELECT id FROM C WHERE id > 2 AND id < 20 ORDER BY id")).containsExactly(7, 12);
  }

  @Test
  void orderByFollowsTheValues() {
    assertThat(ids("SELECT id FROM C ORDER BY id")).containsExactly(1, 7, 12, 30);
    assertThat(ids("SELECT id FROM C ORDER BY id DESC")).containsExactly(30, 12, 7, 1);
    assertThat(ids("SELECT id FROM C ORDER BY id LIMIT 2")).containsExactly(1, 7);
    assertThat(ids("SELECT id FROM C ORDER BY id DESC LIMIT 2")).containsExactly(30, 12);
  }

  @Test
  void updateAndDeleteTouchOnlyTheMatchingRecords() {
    database.transaction(() -> database.command("sql", "UPDATE C SET hit = true WHERE id < 7"));
    assertThat(ids("SELECT id FROM C WHERE hit = true ORDER BY id")).containsExactly(1);

    database.transaction(() -> database.command("sql", "DELETE FROM C WHERE id > 7"));
    assertThat(ids("SELECT id FROM C ORDER BY id")).containsExactly(1, 7);
  }

  @Test
  void equalityStillUsesTheIndex() {
    assertThat(ids("SELECT id FROM C WHERE id = 12")).containsExactly(12);
    try (final ResultSet rs = database.query("sql", "EXPLAIN SELECT id FROM C WHERE id = 12")) {
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("FETCH FROM INDEX cid");
    }
  }

  @Test
  void aCompositeIndexWithOnlyItsTrailingColumnUndeclaredIsNotRanged() {
    database.getSchema().createVertexType("D").createProperty("g", Type.STRING);
    database.transaction(() -> database.command("opencypher", "CREATE (:D {g: 'a', id: 1}), (:D {g: 'a', id: 7}), (:D {g: 'a', id: 12}), (:D {g: 'a', id: 30})"));
    database.command("opencypher", "CREATE INDEX did FOR (n:D) ON (n.g, n.id)");
    assertThat(database.getSchema().getType("D").existsProperty("id")).isFalse();
    assertThat(ids("SELECT id FROM D WHERE g = 'a' AND id < 7 ORDER BY id")).containsExactly(1);
    assertThat(ids("SELECT id FROM D WHERE g = 'a' AND id > 7 ORDER BY id")).containsExactly(12, 30);
    assertThat(ids("SELECT id FROM D WHERE g = 'a' ORDER BY id")).containsExactly(1, 7, 12, 30);
  }

  @Test
  void aPropertyDeclaredOnASupertypeCountsAsDeclared() {
    database.getSchema().createDocumentType("Base").createProperty("id", Type.INTEGER);
    database.getSchema().createDocumentType("Sub").addSuperType("Base");
    database.transaction(() -> {
      database.newDocument("Sub").set("id", 1).save();
      database.newDocument("Sub").set("id", 7).save();
      database.newDocument("Sub").set("id", 12).save();
    });
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "Sub", "id");
    assertThat(ids("SELECT id FROM Sub WHERE id > 5 ORDER BY id")).containsExactly(7, 12);
    try (final ResultSet rs = database.query("sql", "EXPLAIN SELECT id FROM Sub WHERE id > 5")) {
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("FETCH FROM INDEX");
    }
  }

  @Test
  void theSelectApiAnswersRangeAndSortFromTheValues() {
    final List<Integer> below = new ArrayList<>();
    final SelectIterator<Vertex> it = database.select().fromType("C").where().property("id").lt().value(7).vertices();
    while (it.hasNext())
      below.add(((Number) it.next().get("id")).intValue());
    assertThat(below).containsExactly(1);

    final List<Integer> sorted = new ArrayList<>();
    final SelectIterator<Vertex> all = database.select().fromType("C").orderBy("id", true).vertices();
    while (all.hasNext())
      sorted.add(((Number) all.next().get("id")).intValue());
    assertThat(sorted).containsExactly(1, 7, 12, 30);
  }

  @Test
  void declaringThePropertyAfterTheIndexDoesNotRestoreTheTextOrder() {
    database.getSchema().getType("C").createProperty("id", Type.INTEGER);
    assertThat(ids("SELECT id FROM C WHERE id < 7 ORDER BY id")).containsExactly(1);
    assertThat(ids("SELECT id FROM C ORDER BY id")).containsExactly(1, 7, 12, 30);
  }

  private List<Integer> ids(final String sql) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext())
        ids.add(((Number) rs.next().getProperty("id")).intValue());
    }
    return ids;
  }
}
