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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The three-valued truth tables of {@code AND}, {@code OR} and {@code XOR} when the operands are variables (not literals the parser could fold),
 * read in the three places a predicate is read: as a value ({@code RETURN a OP b}), as a filter ({@code WITH ... WHERE a OP b}) and negated as a
 * filter ({@code WHERE NOT (a OP b)}, where a null operand result must keep the row out whichever way the operator fails to decide it). The expected
 * rows were read from a live Neo4j 5.26.33.
 */
class CypherTernaryLogicVariableOperandsTest extends TestHelper {
  // {a, b, a AND b, rows kept by WHERE a AND b, rows kept by WHERE NOT (a AND b)}
  private static final Object[][] AND = {
      { "true", "true", true, 1L, 0L }, { "true", "false", false, 0L, 1L }, { "true", "null", null, 0L, 0L },
      { "false", "true", false, 0L, 1L }, { "false", "false", false, 0L, 1L }, { "false", "null", false, 0L, 1L },
      { "null", "true", null, 0L, 0L }, { "null", "false", false, 0L, 1L }, { "null", "null", null, 0L, 0L } };
  private static final Object[][] OR = {
      { "true", "true", true, 1L, 0L }, { "true", "false", true, 1L, 0L }, { "true", "null", true, 1L, 0L },
      { "false", "true", true, 1L, 0L }, { "false", "false", false, 0L, 1L }, { "false", "null", null, 0L, 0L },
      { "null", "true", true, 1L, 0L }, { "null", "false", null, 0L, 0L }, { "null", "null", null, 0L, 0L } };
  private static final Object[][] XOR = {
      { "true", "true", false, 0L, 1L }, { "true", "false", true, 1L, 0L }, { "true", "null", null, 0L, 0L },
      { "false", "true", true, 1L, 0L }, { "false", "false", false, 0L, 1L }, { "false", "null", null, 0L, 0L },
      { "null", "true", null, 0L, 0L }, { "null", "false", null, 0L, 0L }, { "null", "null", null, 0L, 0L } };

  @Test
  void andTruthTable() {
    check("AND", AND);
  }

  @Test
  void orTruthTable() {
    check("OR", OR);
  }

  @Test
  void xorTruthTable() {
    check("XOR", XOR);
  }

  @Test
  void notOfAVariableKeepsNullNull() {
    assertThat(value("WITH true AS a RETURN NOT a AS v")).isEqualTo(false);
    assertThat(value("WITH false AS a RETURN NOT a AS v")).isEqualTo(true);
    assertThat(value("WITH null AS a RETURN NOT a AS v")).isNull();
    assertThat(value("WITH null AS a WITH a WHERE NOT a RETURN count(*) AS v")).isEqualTo(0L);
    assertThat(value("WITH null AS a WITH a WHERE NOT NOT a RETURN count(*) AS v")).isEqualTo(0L);
  }

  private void check(final String operator, final Object[][] table) {
    for (final Object[] row : table) {
      final String bindings = "WITH " + row[0] + " AS a, " + row[1] + " AS b ";
      final String label = row[0] + " " + operator + " " + row[1];
      assertThat(value(bindings + "RETURN a " + operator + " b AS v")).as("value of " + label).isEqualTo(row[2]);
      assertThat(value(bindings + "WITH a, b WHERE a " + operator + " b RETURN count(*) AS v")).as("WHERE " + label).isEqualTo(row[3]);
      assertThat(value(bindings + "WITH a, b WHERE NOT (a " + operator + " b) RETURN count(*) AS v")).as("WHERE NOT (" + label + ")").isEqualTo(row[4]);
    }
  }

  private Object value(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.next().getProperty("v");
    }
  }
}
