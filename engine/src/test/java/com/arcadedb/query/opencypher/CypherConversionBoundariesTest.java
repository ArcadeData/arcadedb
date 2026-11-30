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
 * SPDX-FileCopyrightText: © 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The boundaries of the string conversions, as Neo4j 5.26.33 answers them (checked live). Found by mutation testing: replacing the
 * truncation of {@code toInteger('1.9')} by rounding, and dropping the whitespace trim of {@code toBoolean(' true ')}, each changed an
 * answer and no test noticed.
 */
class CypherConversionBoundariesTest extends TestHelper {

  @Test
  void toIntegerTruncatesADecimalStringTowardZero() {
    assertThat(longValue("toInteger($s)", "1.9")).isEqualTo(1L);
    assertThat(longValue("toInteger($s)", "-1.9")).isEqualTo(-1L);
    assertThat(longValue("toInteger($s)", "-0.5")).isZero();
    assertThat(longValue("toInteger($s)", "1.0")).isEqualTo(1L);
  }

  @Test
  void toIntegerReadsAnExponentAndASignButNotWhitespaceOrHex() {
    assertThat(longValue("toInteger($s)", "1e3")).isEqualTo(1000L);
    assertThat(longValue("toInteger($s)", "+5")).isEqualTo(5L);
    assertThat(value("toInteger($s)", "  7 ")).isNull();
    assertThat(value("toInteger($s)", "0x10")).isNull();
    assertThat(value("toInteger($s)", "abc")).isNull();
    assertThat(value("toInteger($s)", "")).isNull();
  }

  @Test
  void toBooleanIgnoresCaseAndSurroundingWhitespace() {
    assertThat(value("toBoolean($s)", "true")).isEqualTo(true);
    assertThat(value("toBoolean($s)", " true ")).isEqualTo(true);
    assertThat(value("toBoolean($s)", "TRUE")).isEqualTo(true);
    assertThat(value("toBoolean($s)", "tRuE")).isEqualTo(true);
    assertThat(value("toBoolean($s)", "false")).isEqualTo(false);
    assertThat(value("toBoolean($s)", " FALSE\t")).isEqualTo(false);
  }

  @Test
  void toBooleanOfAnyOtherTextIsNull() {
    assertThat(value("toBoolean($s)", "yes")).isNull();
    assertThat(value("toBoolean($s)", "")).isNull();
    assertThat(value("toBoolean($s)", "truee")).isNull();
  }

  @Test
  void toFloatReadsWhitespaceAnExponentAndALeadingDot() {
    assertThat(doubleValue("toFloat($s)", "1.9")).isEqualTo(1.9);
    assertThat(doubleValue("toFloat($s)", "  7 ")).isEqualTo(7.0);
    assertThat(doubleValue("toFloat($s)", "1e3")).isEqualTo(1000.0);
    assertThat(doubleValue("toFloat($s)", ".5")).isEqualTo(0.5);
    assertThat(value("toFloat($s)", "abc")).isNull();
  }

  private Object value(final String expression, final String text) {
    try (final ResultSet rs = database.query("opencypher", "RETURN " + expression + " AS v", Map.of("s", text))) {
      return rs.next().getProperty("v");
    }
  }

  private long longValue(final String expression, final String text) {
    // toInteger answers an INTEGER: a BigDecimal or Double that longValue() would truncate must fail here, not pass
    final Object value = value(expression, text);
    assertThat(value).as(expression + " of '" + text + "'").isInstanceOfAny(Long.class, Integer.class);
    return ((Number) value).longValue();
  }

  private double doubleValue(final String expression, final String text) {
    return ((Number) value(expression, text)).doubleValue();
  }
}
