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
import com.arcadedb.exception.TypeMismatchException;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for issue #14962: the {@code type:} of a SQL MATCH node written as a string literal kept its quotes, and one
 * written as a parameter was looked up by its source text ({@code :t}, {@code ?}), so both failed with "Type not defined".
 */
class MatchTypeLiteralParameterTest extends TestHelper {

  @Override
  public void beginTest() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE P");
      database.command("sql", "CREATE VERTEX TYPE Q");
      database.command("sql", "CREATE EDGE TYPE L");
      database.command("sql", "CREATE VERTEX P SET k = 1");
      database.command("sql", "CREATE VERTEX Q SET k = 2");
      database.command("sql", "CREATE EDGE L FROM (SELECT FROM P) TO (SELECT FROM Q)");
    });
  }

  @Test
  void identifierStillWorks() {
    assertThat(keys(database.query("sql", "MATCH {type: P, as: x} RETURN x.k AS k"))).containsExactly(1);
  }

  @Test
  void stringLiteral() {
    assertThat(keys(database.query("sql", "MATCH {type: 'P', as: x} RETURN x.k AS k"))).containsExactly(1);
    assertThat(keys(database.query("sql", "MATCH {type: \"Q\", as: x} RETURN x.k AS k"))).containsExactly(2);
  }

  @Test
  void namedParameter() {
    assertThat(keys(database.query("sql", "MATCH {type: :t, as: x} RETURN x.k AS k", Map.of("t", "P")))).containsExactly(1);
    assertThat(keys(database.query("sql", "MATCH {type: :t, as: x} RETURN x.k AS k", Map.of("t", "Q")))).containsExactly(2);
  }

  @Test
  void sameTextWithAnotherBoundTypeInsideSelect() {
    final String text = "SELECT k FROM (MATCH {type: :t, as: x} RETURN x.k AS k)";
    assertThat(keys(database.query("sql", text, Map.of("t", "P")))).containsExactly(1);
    assertThat(keys(database.query("sql", text, Map.of("t", "Q")))).containsExactly(2);
  }

  @Test
  void positionalParameter() {
    assertThat(keys(database.query("sql", "MATCH {type: ?, as: x} RETURN x.k AS k", "Q"))).containsExactly(2);
  }

  @Test
  void typeAsParameter() {
    assertThat(keys(database.query("sql", "MATCH {type: :t, as: x} RETURN x.k AS k",
        Map.of("t", database.getSchema().getType("P"))))).containsExactly(1);
  }

  @Test
  void parameterOnHopTarget() {
    assertThat(keys(database.query("sql", "MATCH {type: P, as: y}.out('L'){type: :t, as: x} RETURN x.k AS k",
        Map.of("t", "Q")))).containsExactly(2);
    assertThat(keys(database.query("sql", "MATCH {type: P, as: y}.out('L'){type: :t, as: x} RETURN x.k AS k",
        Map.of("t", "P")))).isEmpty();
  }

  @Test
  void parameterThatIsNotATypeNameIsRefused() {
    assertThatThrownBy(() -> keys(database.query("sql", "MATCH {type: :t, as: x} RETURN x.k AS k", Map.of("t", 12))))
        .isInstanceOf(TypeMismatchException.class).hasMessageContaining(":t").hasMessageContaining("type name");
  }

  private static List<Object> keys(final ResultSet rs) {
    final List<Object> keys = new ArrayList<>();
    try (rs) {
      while (rs.hasNext())
        keys.add(rs.next().getProperty("k"));
    }
    return keys;
  }
}
