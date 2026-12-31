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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * apoc.number.exact.add/sub/mul/div/toFloat/toExact, each answer taken from Neo4j 5.26.33 with APOC (the cases Neo4j refuses by its static types
 * are left out).
 */
class CypherApocNumberExactTest extends TestHelper {
  private static final Object[][] VALUES = {
      { "apoc.number.exact.add('1.1', '2.2')", "3.3" },
      { "apoc.number.exact.sub('1.1', '2.2')", "-1.1" },
      { "apoc.number.exact.add('0.1', '0.2')", "0.3" },
      { "apoc.number.exact.sub('0.1', '0.2')", "-0.1" },
      { "apoc.number.exact.add('123456789012345678901234567890', '1')", "123456789012345678901234567891" },
      { "apoc.number.exact.sub('123456789012345678901234567890', '1')", "123456789012345678901234567889" },
      { "apoc.number.exact.add('-5', '3')", "-2" },
      { "apoc.number.exact.sub('-5', '3')", "-8" },
      { "apoc.number.exact.add(null, '1')", null },
      { "apoc.number.exact.sub(null, '1')", null },
      { "apoc.number.exact.add('1', null)", null },
      { "apoc.number.exact.sub('1', null)", null },
      { "apoc.number.exact.add('', '1')", null },
      { "apoc.number.exact.sub('', '1')", null },
      { "apoc.number.exact.add('1e3', '1')", "1001" },
      { "apoc.number.exact.sub('1e3', '1')", "999" },
      { "apoc.number.exact.add('1.5', '-1.5')", "0.0" },
      { "apoc.number.exact.sub('1.5', '-1.5')", "3.0" },
      { "apoc.number.exact.mul('1.1', '2.2')", "2.42" },
      { "apoc.number.exact.div('1.1', '2.2')", "0.5" },
      { "apoc.number.exact.mul('1.1', '2.2', 0, 'HALF_UP')", "2.42" },
      { "apoc.number.exact.div('1.1', '2.2', 0, 'HALF_UP')", "0.5" },
      { "apoc.number.exact.mul('1.1', '2.2', 2, 'HALF_UP')", "2.4" },
      { "apoc.number.exact.div('1.1', '2.2', 2, 'HALF_UP')", "0.5" },
      { "apoc.number.exact.mul('1.1', '2.2', 2, 'DOWN')", "2.4" },
      { "apoc.number.exact.div('1.1', '2.2', 2, 'DOWN')", "0.5" },
      { "apoc.number.exact.mul('1.1', '2.2', 3, 'CEILING')", "2.42" },
      { "apoc.number.exact.div('1.1', '2.2', 3, 'CEILING')", "0.5" },
      { "apoc.number.exact.mul('1.1', '2.2', 1, 'FLOOR')", "2" },
      { "apoc.number.exact.div('1.1', '2.2', 1, 'FLOOR')", "0.5" },
      { "apoc.number.exact.mul('1.1', '2.2', 2, 'HALF_EVEN')", "2.4" },
      { "apoc.number.exact.div('1.1', '2.2', 2, 'HALF_EVEN')", "0.5" },
      { "apoc.number.exact.div('1.1', '2.2', 2, 'UNNECESSARY')", "0.5" },
      { "apoc.number.exact.mul('10', '3')", "30" },
      { "apoc.number.exact.mul('10', '3', 0, 'HALF_UP')", "30" },
      { "apoc.number.exact.mul('10', '3', 2, 'HALF_UP')", "30" },
      { "apoc.number.exact.div('10', '3', 2, 'HALF_UP')", "3.3" },
      { "apoc.number.exact.mul('10', '3', 2, 'DOWN')", "30" },
      { "apoc.number.exact.div('10', '3', 2, 'DOWN')", "3.3" },
      { "apoc.number.exact.mul('10', '3', 3, 'CEILING')", "30" },
      { "apoc.number.exact.div('10', '3', 3, 'CEILING')", "3.34" },
      { "apoc.number.exact.mul('10', '3', 1, 'FLOOR')", "30" },
      { "apoc.number.exact.div('10', '3', 1, 'FLOOR')", "3" },
      { "apoc.number.exact.mul('10', '3', 2, 'HALF_EVEN')", "30" },
      { "apoc.number.exact.div('10', '3', 2, 'HALF_EVEN')", "3.3" },
      { "apoc.number.exact.mul('10', '3', 2, 'UNNECESSARY')", "30" },
      { "apoc.number.exact.mul('-7', '2')", "-14" },
      { "apoc.number.exact.div('-7', '2')", "-3.5" },
      { "apoc.number.exact.mul('-7', '2', 0, 'HALF_UP')", "-14" },
      { "apoc.number.exact.div('-7', '2', 0, 'HALF_UP')", "-3.5" },
      { "apoc.number.exact.mul('-7', '2', 2, 'HALF_UP')", "-14" },
      { "apoc.number.exact.div('-7', '2', 2, 'HALF_UP')", "-3.5" },
      { "apoc.number.exact.mul('-7', '2', 2, 'DOWN')", "-14" },
      { "apoc.number.exact.div('-7', '2', 2, 'DOWN')", "-3.5" },
      { "apoc.number.exact.mul('-7', '2', 3, 'CEILING')", "-14" },
      { "apoc.number.exact.div('-7', '2', 3, 'CEILING')", "-3.5" },
      { "apoc.number.exact.mul('-7', '2', 1, 'FLOOR')", "-20" },
      { "apoc.number.exact.div('-7', '2', 1, 'FLOOR')", "-4" },
      { "apoc.number.exact.mul('-7', '2', 2, 'HALF_EVEN')", "-14" },
      { "apoc.number.exact.div('-7', '2', 2, 'HALF_EVEN')", "-3.5" },
      { "apoc.number.exact.mul('-7', '2', 2, 'UNNECESSARY')", "-14" },
      { "apoc.number.exact.div('-7', '2', 2, 'UNNECESSARY')", "-3.5" },
      { "apoc.number.exact.mul('1', '0')", "0" },
      { "apoc.number.exact.mul('1', '0', 0, 'HALF_UP')", "0" },
      { "apoc.number.exact.mul('1', '0', 2, 'HALF_UP')", "0" },
      { "apoc.number.exact.mul('1', '0', 2, 'DOWN')", "0" },
      { "apoc.number.exact.mul('1', '0', 3, 'CEILING')", "0" },
      { "apoc.number.exact.mul('1', '0', 1, 'FLOOR')", "0" },
      { "apoc.number.exact.mul('1', '0', 2, 'HALF_EVEN')", "0" },
      { "apoc.number.exact.mul('1', '0', 2, 'UNNECESSARY')", "0" },
      { "apoc.number.exact.mul('0', '0')", "0" },
      { "apoc.number.exact.mul('0', '0', 0, 'HALF_UP')", "0" },
      { "apoc.number.exact.mul('0', '0', 2, 'HALF_UP')", "0" },
      { "apoc.number.exact.mul('0', '0', 2, 'DOWN')", "0" },
      { "apoc.number.exact.mul('0', '0', 3, 'CEILING')", "0" },
      { "apoc.number.exact.mul('0', '0', 1, 'FLOOR')", "0" },
      { "apoc.number.exact.mul('0', '0', 2, 'HALF_EVEN')", "0" },
      { "apoc.number.exact.mul('0', '0', 2, 'UNNECESSARY')", "0" },
      { "apoc.number.exact.mul('1e3', '2')", "2000" },
      { "apoc.number.exact.div('1e3', '2')", "500" },
      { "apoc.number.exact.mul('1e3', '2', 0, 'HALF_UP')", "2000" },
      { "apoc.number.exact.div('1e3', '2', 0, 'HALF_UP')", "500" },
      { "apoc.number.exact.mul('1e3', '2', 2, 'HALF_UP')", "2000" },
      { "apoc.number.exact.div('1e3', '2', 2, 'HALF_UP')", "500" },
      { "apoc.number.exact.mul('1e3', '2', 2, 'DOWN')", "2000" },
      { "apoc.number.exact.div('1e3', '2', 2, 'DOWN')", "500" },
      { "apoc.number.exact.mul('1e3', '2', 3, 'CEILING')", "2000" },
      { "apoc.number.exact.div('1e3', '2', 3, 'CEILING')", "500" },
      { "apoc.number.exact.mul('1e3', '2', 1, 'FLOOR')", "2000" },
      { "apoc.number.exact.div('1e3', '2', 1, 'FLOOR')", "500" },
      { "apoc.number.exact.mul('1e3', '2', 2, 'HALF_EVEN')", "2000" },
      { "apoc.number.exact.div('1e3', '2', 2, 'HALF_EVEN')", "500" },
      { "apoc.number.exact.mul('1e3', '2', 2, 'UNNECESSARY')", "2000" },
      { "apoc.number.exact.div('1e3', '2', 2, 'UNNECESSARY')", "500" },
      { "apoc.number.exact.mul(null, '2')", null },
      { "apoc.number.exact.div(null, '2')", null },
      { "apoc.number.exact.mul(null, '2', 0, 'HALF_UP')", null },
      { "apoc.number.exact.div(null, '2', 0, 'HALF_UP')", null },
      { "apoc.number.exact.mul(null, '2', 2, 'HALF_UP')", null },
      { "apoc.number.exact.div(null, '2', 2, 'HALF_UP')", null },
      { "apoc.number.exact.mul(null, '2', 2, 'DOWN')", null },
      { "apoc.number.exact.div(null, '2', 2, 'DOWN')", null },
      { "apoc.number.exact.mul(null, '2', 3, 'CEILING')", null },
      { "apoc.number.exact.div(null, '2', 3, 'CEILING')", null },
      { "apoc.number.exact.mul(null, '2', 1, 'FLOOR')", null },
      { "apoc.number.exact.div(null, '2', 1, 'FLOOR')", null },
      { "apoc.number.exact.mul(null, '2', 2, 'HALF_EVEN')", null },
      { "apoc.number.exact.div(null, '2', 2, 'HALF_EVEN')", null },
      { "apoc.number.exact.mul(null, '2', 2, 'UNNECESSARY')", null },
      { "apoc.number.exact.div(null, '2', 2, 'UNNECESSARY')", null },
      { "apoc.number.exact.mul(null, '2', 2, 'bogus')", null },
      { "apoc.number.exact.div(null, '2', 2, 'bogus')", null },
      { "apoc.number.exact.mul('123456789.123456789', '1000')", "123456789123.456789000" },
      { "apoc.number.exact.div('123456789.123456789', '1000')", "123456.789123456789" },
      { "apoc.number.exact.mul('123456789.123456789', '1000', 0, 'HALF_UP')", "123456789123.456789000" },
      { "apoc.number.exact.div('123456789.123456789', '1000', 0, 'HALF_UP')", "123456.789123456789" },
      { "apoc.number.exact.mul('123456789.123456789', '1000', 2, 'HALF_UP')", "120000000000" },
      { "apoc.number.exact.div('123456789.123456789', '1000', 2, 'HALF_UP')", "120000" },
      { "apoc.number.exact.mul('123456789.123456789', '1000', 2, 'DOWN')", "120000000000" },
      { "apoc.number.exact.div('123456789.123456789', '1000', 2, 'DOWN')", "120000" },
      { "apoc.number.exact.mul('123456789.123456789', '1000', 3, 'CEILING')", "124000000000" },
      { "apoc.number.exact.div('123456789.123456789', '1000', 3, 'CEILING')", "124000" },
      { "apoc.number.exact.mul('123456789.123456789', '1000', 1, 'FLOOR')", "100000000000" },
      { "apoc.number.exact.div('123456789.123456789', '1000', 1, 'FLOOR')", "100000" },
      { "apoc.number.exact.mul('123456789.123456789', '1000', 2, 'HALF_EVEN')", "120000000000" },
      { "apoc.number.exact.div('123456789.123456789', '1000', 2, 'HALF_EVEN')", "120000" },
      { "apoc.number.exact.toExact(5)", 5L },
      { "apoc.number.exact.toExact(0)", 0L },
      { "apoc.number.exact.toExact(-9223372036854775808)", -9223372036854775808L },
      { "apoc.number.exact.toExact(9223372036854775807)", 9223372036854775807L },
      { "apoc.number.exact.toExact(null)", null },
      { "apoc.number.exact.toFloat('1.5', 0, 'HALF_UP')", 1.5D },
      { "apoc.number.exact.toFloat('1.5', 1, 'HALF_UP')", 2.0D },
      { "apoc.number.exact.toFloat('1.5', 2, 'DOWN')", 1.5D },
      { "apoc.number.exact.toFloat('1.5', 0, 'CEILING')", 1.5D },
      { "apoc.number.exact.toFloat('1.5')", 1.5D },
      { "apoc.number.exact.toFloat('2.567', 0, 'HALF_UP')", 2.567D },
      { "apoc.number.exact.toFloat('2.567', 1, 'HALF_UP')", 3.0D },
      { "apoc.number.exact.toFloat('2.567', 2, 'DOWN')", 2.5D },
      { "apoc.number.exact.toFloat('2.567', 0, 'CEILING')", 2.567D },
      { "apoc.number.exact.toFloat('2.567')", 2.567D },
      { "apoc.number.exact.toFloat('-3.999', 0, 'HALF_UP')", -3.999D },
      { "apoc.number.exact.toFloat('-3.999', 1, 'HALF_UP')", -4.0D },
      { "apoc.number.exact.toFloat('-3.999', 2, 'DOWN')", -3.9D },
      { "apoc.number.exact.toFloat('-3.999', 0, 'CEILING')", -3.999D },
      { "apoc.number.exact.toFloat('-3.999')", -3.999D },
      { "apoc.number.exact.toFloat(null, 0, 'HALF_UP')", null },
      { "apoc.number.exact.toFloat(null, 1, 'HALF_UP')", null },
      { "apoc.number.exact.toFloat(null, 2, 'DOWN')", null },
      { "apoc.number.exact.toFloat(null, 0, 'CEILING')", null },
      { "apoc.number.exact.toFloat(null, 0, 'bogus')", null },
      { "apoc.number.exact.toFloat(null)", null },
      { "apoc.number.exact.toFloat('', 0, 'HALF_UP')", null },
      { "apoc.number.exact.toFloat('', 1, 'HALF_UP')", null },
      { "apoc.number.exact.toFloat('', 2, 'DOWN')", null },
      { "apoc.number.exact.toFloat('', 0, 'CEILING')", null },
      { "apoc.number.exact.toFloat('', 0, 'bogus')", null },
      { "apoc.number.exact.toFloat('')", null },
      { "apoc.number.exact.toFloat('1e2', 0, 'HALF_UP')", 100.0D },
      { "apoc.number.exact.toFloat('1e2', 1, 'HALF_UP')", 100.0D },
      { "apoc.number.exact.toFloat('1e2', 2, 'DOWN')", 100.0D },
      { "apoc.number.exact.toFloat('1e2', 0, 'CEILING')", 100.0D },
      { "apoc.number.exact.toFloat('1e2')", 100.0D },
      { "apoc.number.exact.toFloat('123456789012345678901234567890', 0, 'HALF_UP')", 1.2345678901234568e+29D },
      { "apoc.number.exact.toFloat('123456789012345678901234567890', 1, 'HALF_UP')", 1e+29D },
      { "apoc.number.exact.toFloat('123456789012345678901234567890', 2, 'DOWN')", 1.2e+29D },
      { "apoc.number.exact.toFloat('123456789012345678901234567890', 0, 'CEILING')", 1.2345678901234568e+29D },
      { "apoc.number.exact.toFloat('123456789012345678901234567890')", 1.2345678901234568e+29D },
      { "apoc.number.exact.toFloat('0.1', 0, 'HALF_UP')", 0.1D },
      { "apoc.number.exact.toFloat('0.1', 1, 'HALF_UP')", 0.1D },
      { "apoc.number.exact.toFloat('0.1', 2, 'DOWN')", 0.1D },
      { "apoc.number.exact.toFloat('0.1', 0, 'CEILING')", 0.1D },
      { "apoc.number.exact.toFloat('0.1')", 0.1D }
  };

  private static final String[] REFUSED = {
      "apoc.number.exact.add('abc', '1')",
      "apoc.number.exact.sub('abc', '1')",
      "apoc.number.exact.add(' 1', '1')",
      "apoc.number.exact.sub(' 1', '1')",
      "apoc.number.exact.mul('1.1', '2.2', 2, 'UNNECESSARY')",
      "apoc.number.exact.mul('1.1', '2.2', 2, 'bogus')",
      "apoc.number.exact.div('1.1', '2.2', 2, 'bogus')",
      "apoc.number.exact.div('10', '3')",
      "apoc.number.exact.div('10', '3', 0, 'HALF_UP')",
      "apoc.number.exact.div('10', '3', 2, 'UNNECESSARY')",
      "apoc.number.exact.mul('10', '3', 2, 'bogus')",
      "apoc.number.exact.div('10', '3', 2, 'bogus')",
      "apoc.number.exact.mul('-7', '2', 2, 'bogus')",
      "apoc.number.exact.div('-7', '2', 2, 'bogus')",
      "apoc.number.exact.div('1', '0')",
      "apoc.number.exact.div('1', '0', 0, 'HALF_UP')",
      "apoc.number.exact.div('1', '0', 2, 'HALF_UP')",
      "apoc.number.exact.div('1', '0', 2, 'DOWN')",
      "apoc.number.exact.div('1', '0', 3, 'CEILING')",
      "apoc.number.exact.div('1', '0', 1, 'FLOOR')",
      "apoc.number.exact.div('1', '0', 2, 'HALF_EVEN')",
      "apoc.number.exact.div('1', '0', 2, 'UNNECESSARY')",
      "apoc.number.exact.mul('1', '0', 2, 'bogus')",
      "apoc.number.exact.div('1', '0', 2, 'bogus')",
      "apoc.number.exact.div('0', '0')",
      "apoc.number.exact.div('0', '0', 0, 'HALF_UP')",
      "apoc.number.exact.div('0', '0', 2, 'HALF_UP')",
      "apoc.number.exact.div('0', '0', 2, 'DOWN')",
      "apoc.number.exact.div('0', '0', 3, 'CEILING')",
      "apoc.number.exact.div('0', '0', 1, 'FLOOR')",
      "apoc.number.exact.div('0', '0', 2, 'HALF_EVEN')",
      "apoc.number.exact.div('0', '0', 2, 'UNNECESSARY')",
      "apoc.number.exact.mul('0', '0', 2, 'bogus')",
      "apoc.number.exact.div('0', '0', 2, 'bogus')",
      "apoc.number.exact.mul('1e3', '2', 2, 'bogus')",
      "apoc.number.exact.div('1e3', '2', 2, 'bogus')",
      "apoc.number.exact.mul('abc', '2')",
      "apoc.number.exact.div('abc', '2')",
      "apoc.number.exact.mul('abc', '2', 0, 'HALF_UP')",
      "apoc.number.exact.div('abc', '2', 0, 'HALF_UP')",
      "apoc.number.exact.mul('abc', '2', 2, 'HALF_UP')",
      "apoc.number.exact.div('abc', '2', 2, 'HALF_UP')",
      "apoc.number.exact.mul('abc', '2', 2, 'DOWN')",
      "apoc.number.exact.div('abc', '2', 2, 'DOWN')",
      "apoc.number.exact.mul('abc', '2', 3, 'CEILING')",
      "apoc.number.exact.div('abc', '2', 3, 'CEILING')",
      "apoc.number.exact.mul('abc', '2', 1, 'FLOOR')",
      "apoc.number.exact.div('abc', '2', 1, 'FLOOR')",
      "apoc.number.exact.mul('abc', '2', 2, 'HALF_EVEN')",
      "apoc.number.exact.div('abc', '2', 2, 'HALF_EVEN')",
      "apoc.number.exact.mul('abc', '2', 2, 'UNNECESSARY')",
      "apoc.number.exact.div('abc', '2', 2, 'UNNECESSARY')",
      "apoc.number.exact.mul('abc', '2', 2, 'bogus')",
      "apoc.number.exact.div('abc', '2', 2, 'bogus')",
      "apoc.number.exact.mul('123456789.123456789', '1000', 2, 'UNNECESSARY')",
      "apoc.number.exact.div('123456789.123456789', '1000', 2, 'UNNECESSARY')",
      "apoc.number.exact.mul('123456789.123456789', '1000', 2, 'bogus')",
      "apoc.number.exact.div('123456789.123456789', '1000', 2, 'bogus')",
      "apoc.number.exact.toFloat('1.5', 0, 'bogus')",
      "apoc.number.exact.toFloat('2.567', 0, 'bogus')",
      "apoc.number.exact.toFloat('-3.999', 0, 'bogus')",
      "apoc.number.exact.toFloat('abc', 0, 'HALF_UP')",
      "apoc.number.exact.toFloat('abc', 1, 'HALF_UP')",
      "apoc.number.exact.toFloat('abc', 2, 'DOWN')",
      "apoc.number.exact.toFloat('abc', 0, 'CEILING')",
      "apoc.number.exact.toFloat('abc', 0, 'bogus')",
      "apoc.number.exact.toFloat('abc')",
      "apoc.number.exact.toFloat('1e2', 0, 'bogus')",
      "apoc.number.exact.toFloat('123456789012345678901234567890', 0, 'bogus')",
      "apoc.number.exact.toFloat('0.1', 0, 'bogus')"
  };

  @Test
  void everyAnswerIsNeo4jsAnswer() {
    for (final Object[] row : VALUES)
      assertThat(single("RETURN " + row[0] + " AS v")).as((String) row[0]).isEqualTo(row[1]);
  }

  @Test
  void whatNeo4jRefusesIsRefused() {
    for (final String expression : REFUSED)
      assertThatThrownBy(() -> single("RETURN " + expression + " AS v")).as(expression).isInstanceOf(RuntimeException.class);
  }

  /**
   * The text and the precision come from a client: {@code '1e999999999'} is a valid BigDecimal, and adding 1 to it, or writing it out in
   * plain notation, built a number of a billion digits on the server. Both are held to the bound of every other decimal the engine reads.
   */
  @Test
  void anOperandOrAPrecisionBeyondTheDecimalBoundIsRefused() {
    for (final String expression : new String[] { "apoc.number.exact.add('1e999999999', '1')", "apoc.number.exact.sub('1', '1e-999999999')",
        "apoc.number.exact.mul('1e999999999', '1')", "apoc.number.exact.div('1e999999999', '7', 5)",
        "apoc.number.exact.toFloat('1e-999999999')", "apoc.number.exact.add('" + "9".repeat(5_000) + "', '1')" })
      assertThatThrownBy(() -> single("RETURN " + expression + " AS v")).as(expression).hasMessageContaining("is not a number, or one beyond");

    assertThatThrownBy(() -> single("RETURN apoc.number.exact.div('1', '3', 1000000000) AS v"))//
        .hasMessageContaining("does not take the precision 1000000000");

    // the widest decimal within the bound is still read
    assertThat(single("RETURN apoc.number.exact.add('1e2000', '1') AS v")).asString().hasSize(2001).startsWith("1").endsWith("01");
    assertThat(single("RETURN apoc.number.exact.div('1', '3', 50) AS v")).isEqualTo("0." + "3".repeat(50));
  }

  /** APOC declares the argument of toExact an INTEGER: anything else is refused rather than handed back as it came. */
  @Test
  void toExactTakesOnlyAnInteger() {
    for (final String argument : new String[] { "1.5", "'12'", "true", "[1]" })
      assertThatThrownBy(() -> single("RETURN apoc.number.exact.toExact(" + argument + ") AS v")).as(argument)
          .hasMessageContaining("takes an INTEGER");
  }

  private Object single(final String query) {
    try (final ResultSet rs = database.command("opencypher", query)) {
      return rs.next().getProperty("v");
    }
  }

  /** APOC answers null for an absent operand without reading the other one, and a rounding mode the result does not fit is refused. */
  @Test
  void anAbsentOperandAnswersNullAndAnUnfitRoundingIsRefused() {
    for (final String call : new String[] { "add(null, 'x')", "add('x', null)", "sub('', 'x')", "mul('x', '')", "div(null, 'x')" })
      assertThat(single("RETURN apoc.number.exact." + call + " AS v")).as(call).isNull();
    for (final String call : new String[] { "mul('1.25', '1', 2, 'UNNECESSARY')", "toFloat('1.25', 2, 'UNNECESSARY')" })
      assertThatThrownBy(() -> single("RETURN apoc.number.exact." + call + " AS v")).as(call).hasMessageContaining("cannot round");
    assertThat(single("RETURN apoc.number.exact.mul('1.25', '1', 2, 'HALF_UP') AS v")).isEqualTo("1.3");
    assertThat(single("RETURN apoc.number.exact.mul('1.25', '2', 3, 'UNNECESSARY') AS v")).isEqualTo("2.50");
  }
}
