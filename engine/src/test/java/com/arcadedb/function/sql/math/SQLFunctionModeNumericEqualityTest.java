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
package com.arcadedb.function.sql.math;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * mode() counted a value by the {@code equals()} of its Java class, so 1 as an Integer, 1L and 1.0 were three values seen once
 * each and a column mixing them answered the wrong mode, where GROUP BY, DISTINCT, count(DISTINCT) and set() read them as one
 * (the same holds for a DECIMAL written as 19.90 and as 19.9).
 */
class SQLFunctionModeNumericEqualityTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.getSchema().createDocumentType("Reading");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Reading SET g = 'mixed', v = 1");
      database.command("sql", "INSERT INTO Reading SET g = 'mixed', v = 1.0");
      database.command("sql", "INSERT INTO Reading SET g = 'mixed', v = 1L");
      database.command("sql", "INSERT INTO Reading SET g = 'mixed', v = 2");
      database.command("sql", "INSERT INTO Reading SET g = 'mixed', v = 2");
      database.command("sql", "INSERT INTO Reading SET g = 'tie', v = 1");
      database.command("sql", "INSERT INTO Reading SET g = 'tie', v = 1.0");
      database.command("sql", "INSERT INTO Reading SET g = 'tie', v = 3");
      database.command("sql", "INSERT INTO Reading SET g = 'tie', v = 3L");
    });
  }

  @Test
  void valuesThatAreEqualAsNumbersAreOneValue() {
    // three rows read 1 and two read 2: the mode is 1, as the group with the most rows says
    assertThat(mode("SELECT mode(v) AS m FROM Reading WHERE g = 'mixed'")).hasSize(1).first().satisfies(m -> assertThat(((Number) m).intValue()).isEqualTo(1));
    try (final ResultSet rs = database.query("sql", "SELECT v, count(*) AS c FROM Reading WHERE g = 'mixed' GROUP BY v ORDER BY c DESC")) {
      final Result top = rs.next();
      assertThat(top.<Long>getProperty("c")).isEqualTo(3L);
      assertThat(((Number) top.getProperty("v")).intValue()).isEqualTo(1);
    }
  }

  @Test
  void aTieAnswersEachTiedValueOnce() {
    final List<Object> modes = mode("SELECT mode(v) AS m FROM Reading WHERE g = 'tie'");
    assertThat(modes).hasSize(2);
    assertThat(modes.stream().map(m -> ((Number) m).intValue())).containsExactlyInAnyOrder(1, 3);
  }

  @Test
  void aDecimalIsOneValueWhateverItsScale() {
    final SQLFunctionMode function = new SQLFunctionMode();
    for (final String text : new String[] { "19.9", "19.90", "19.900", "20.1", "20.1" })
      function.execute(null, null, null, new Object[] { new BigDecimal(text) }, null);
    final List<Object> modes = result(function);
    assertThat(modes).hasSize(1);
    assertThat((BigDecimal) modes.getFirst()).isEqualByComparingTo("19.9");
  }

  @Test
  void theValueAnsweredIsTheFirstSeenUnderItsKey() {
    final SQLFunctionMode function = new SQLFunctionMode();
    function.execute(null, null, null, new Object[] { 7L }, null);
    function.execute(null, null, null, new Object[] { 7 }, null);
    function.execute(null, null, null, new Object[] { 7.0 }, null);
    assertThat(result(function)).containsExactly(7L);
    assertThat(function.getHeldValues()).isEqualTo(1L);
  }

  @Test
  void theElementsOfAListArgumentAreCountedTheSameWay() {
    final SQLFunctionMode function = new SQLFunctionMode();
    function.execute(null, null, null, new Object[] { List.of(1, 1L, 1.0, 2, 2) }, null);
    assertThat(result(function)).containsExactly(1);
    assertThat(function.getHeldValues()).isEqualTo(2L);

    final SQLFunctionMode strings = new SQLFunctionMode();
    strings.execute(null, null, null, new Object[] { List.of("x", "y", "y") }, null);
    strings.execute(null, null, null, new Object[] { List.of("x", "x") }, null);
    assertThat(result(strings)).containsExactly("x");
  }

  @Test
  void valuesOfOneClassAndNullsBehaveAsBefore() {
    final SQLFunctionMode function = new SQLFunctionMode();
    for (final Object value : new Object[] { "a", "b", "b", null, "c", null, "b" })
      function.execute(null, null, null, new Object[] { value }, null);
    assertThat(result(function)).containsExactly("b");
  }

  @SuppressWarnings("unchecked")
  private static List<Object> result(final SQLFunctionMode function) {
    return (List<Object>) function.getResult();
  }

  @SuppressWarnings("unchecked")
  private List<Object> mode(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.next().getProperty("m");
    }
  }
}
