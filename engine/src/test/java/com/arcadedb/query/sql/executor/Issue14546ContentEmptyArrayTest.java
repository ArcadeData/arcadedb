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
import com.arcadedb.exception.SchemaException;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14546
 * <p>
 * {@code CONTENT} with an array inserts one record per element, so an empty array (a literal or a list parameter) inserts
 * none. It used to insert one empty record.
 */
class Issue14546ContentEmptyArrayTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.getSchema().createDocumentType("T");
      database.getSchema().createVertexType("V");
      database.getSchema().createEdgeType("E");
    });
  }

  /**
   * Inserting nothing must not stop telling a target that cannot take a record apart from one that can: the type is resolved
   * when the first record is created, so an empty array has to resolve it on its own, and fail as a non-empty insert does.
   */
  @Test
  void anEmptyArrayIntoAMissingTypeFailsAsANonEmptyOneDoes() {
    assertThatThrownBy(() -> command("INSERT INTO Missing CONTENT [{\"a\": 1}]", Map.of())).isInstanceOf(SchemaException.class);
    assertThatThrownBy(() -> command("INSERT INTO Missing CONTENT []", Map.of())).isInstanceOf(SchemaException.class);
    assertThatThrownBy(() -> command("INSERT INTO Missing CONTENT :rows", Map.of("rows", List.of()))).isInstanceOf(
        SchemaException.class);
  }

  @Test
  void anEmptyArrayIntoAnEdgeTypeFailsAsANonEmptyOneDoes() {
    assertThatThrownBy(() -> command("INSERT INTO E CONTENT [{\"a\": 1}]", Map.of())).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Cannot instantiate an edge");
    assertThatThrownBy(() -> command("INSERT INTO E CONTENT []", Map.of())).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Cannot instantiate an edge");
    assertThatThrownBy(() -> command("INSERT INTO E CONTENT :rows", Map.of("rows", List.of()))).isInstanceOf(
        IllegalArgumentException.class).hasMessageContaining("Cannot instantiate an edge");
    assertThat(count("E")).isZero();
  }

  @Test
  void insertContentEmptyArrayLiteralInsertsNothing() {
    assertThat(command("INSERT INTO T CONTENT []", Map.of())).isZero();
    assertThat(count("T")).isZero();
  }

  @Test
  void insertContentEmptyListParameterInsertsNothing() {
    assertThat(command("INSERT INTO T CONTENT :rows", Map.of("rows", List.of()))).isZero();
    assertThat(count("T")).isZero();
  }

  @Test
  void createVertexContentEmptyArrayInsertsNothing() {
    assertThat(command("CREATE VERTEX V CONTENT []", Map.of())).isZero();
    assertThat(count("V")).isZero();
  }

  @Test
  void aTwoElementArrayStillInsertsTwoRecords() {
    assertThat(command("INSERT INTO T CONTENT [{\"a\": 1}, {\"a\": 2}]", Map.of())).isEqualTo(2);
    assertThat(count("T")).isEqualTo(2);
  }

  private long command(final String sql, final Map<String, Object> params) {
    final long[] rows = new long[1];
    database.transaction(() -> rows[0] = database.command("sql", sql, params).stream().count());
    return rows[0];
  }

  private long count(final String type) {
    return database.countType(type, false);
  }
}
