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

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14532
 * <p>
 * {@code <expr> INSTANCEOF '<Type>'} tests the value of its left operand, and a sub-type is an instance of its super-type on
 * every path. Both used to test the current record, and the record path (a MATCH node filter, a {@code [...]} filter)
 * compared the type name exactly.
 */
class Issue14532InstanceofLeftOperandTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE V");
      database.command("sql", "CREATE VERTEX TYPE W EXTENDS V");
      database.command("sql", "CREATE EDGE TYPE E");
      database.command("sql", "CREATE VERTEX V SET id = 1");
      database.command("sql", "CREATE VERTEX W SET id = 2");
      database.command("sql", "CREATE EDGE E FROM (SELECT FROM V WHERE id = 1) TO (SELECT FROM V WHERE id = 2)");
      database.command("sql", "CREATE EDGE E FROM (SELECT FROM V WHERE id = 2) TO (SELECT FROM V WHERE id = 1)");
    });
  }

  @Test
  void theCurrentRecordIsStillTested() {
    assertThat(ids("SELECT id FROM V WHERE @this INSTANCEOF 'V' ORDER BY id")).containsExactly(1, 2);
    assertThat(ids("SELECT id FROM V WHERE @this INSTANCEOF 'W'")).containsExactly(2);
    assertThat(ids("SELECT id FROM V WHERE @type INSTANCEOF 'V' ORDER BY id")).containsExactly(1, 2);
    // $this is not a bound variable, but it has always meant the current record here (PolymorphicTest)
    assertThat(ids("SELECT id FROM V WHERE $this INSTANCEOF 'V' ORDER BY id")).containsExactly(1, 2);
    assertThat(ids("SELECT id FROM V WHERE $this INSTANCEOF W")).containsExactly(2);
  }

  @Test
  void aMatchNodeFilterAcceptsASubType() {
    final List<Integer> from = new ArrayList<>();
    try (final ResultSet rs = database.query("sql",
        "MATCH {type: V, as: a}-E->{as: b, where: (@this INSTANCEOF 'V')} RETURN a.id AS a ORDER BY a")) {
      while (rs.hasNext())
        from.add(rs.next().<Number>getProperty("a").intValue());
    }
    assertThat(from).containsExactly(1, 2);
  }

  @Test
  void aListFilterAcceptsASubType() {
    try (final ResultSet rs = database.query("sql", "SELECT out('E')[@this INSTANCEOF 'V'].id AS o FROM V WHERE id = 1")) {
      assertThat(rs.next().<List<Integer>>getProperty("o")).containsExactly(2);
    }
  }

  @Test
  void theLeftOperandIsTheValueTested() {
    assertThat(count("SELECT FROM E WHERE out INSTANCEOF 'V'")).isEqualTo(2);
    assertThat(count("SELECT FROM E WHERE out INSTANCEOF 'E'")).isEqualTo(0);
    assertThat(count("SELECT FROM V WHERE 5 INSTANCEOF 'V'")).isEqualTo(0);
    assertThat(ids("SELECT id FROM V WHERE out('E')[0] INSTANCEOF 'W'")).containsExactly(1);
  }

  private List<Integer> ids(final String query) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext())
        ids.add(rs.next().<Number>getProperty("id").intValue());
    }
    return ids;
  }

  private int count(final String query) {
    int n = 0;
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext()) {
        rs.next();
        n++;
      }
    }
    return n;
  }
}
