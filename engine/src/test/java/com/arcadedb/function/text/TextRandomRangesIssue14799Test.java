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
package com.arcadedb.function.text;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression for #14799: {@code text.random(length, valid)} drew from {@code valid} as a literal set, so the ranges APOC expands
 * ({@code A-Z}, {@code a-z}, {@code 0-9}) drew only their two end characters and a {@code -}: {@code random(12, '0-9')} returned
 * {@code "900--9900--0"}.
 */
class TextRandomRangesIssue14799Test extends TestHelper {
  private static final int DRAWS = 1000;

  @Test
  void digitsRangeDrawsEveryDigitAndNoDash() {
    final String drawn = draw("0-9");
    assertThat(drawn).matches("[0-9]+");
    for (char c = '0'; c <= '9'; c++)
      assertThat(drawn.indexOf(c)).as("digit " + c).isGreaterThanOrEqualTo(0);
  }

  @Test
  void letterRangesDrawEveryLetterOfTheirCase() {
    final String upper = draw("A-Z");
    assertThat(upper).matches("[A-Z]+");
    for (char c = 'A'; c <= 'Z'; c++)
      assertThat(upper.indexOf(c)).as("letter " + c).isGreaterThanOrEqualTo(0);

    final String lower = draw("a-z");
    assertThat(lower).matches("[a-z]+");
    for (char c = 'a'; c <= 'z'; c++)
      assertThat(lower.indexOf(c)).as("letter " + c).isGreaterThanOrEqualTo(0);
  }

  @Test
  void apocDocumentationExampleMixesRangesAndLiterals() {
    final String drawn = draw("A-Z0-9.$");
    assertThat(drawn).matches("[A-Z0-9.$]+");
    assertThat(drawn).contains(".", "$", "Q", "7");
    assertThat(drawn.indexOf('-')).isEqualTo(-1);
  }

  @Test
  void aDashOutsideTheThreeRangesStaysLiteral() {
    final String drawn = draw("x-y");
    assertThat(drawn).matches("[x\\-y]+");
    assertThat(drawn).contains("x", "-", "y");
  }

  @Test
  void theApocAliasExpandsTheRangeToo() {
    try (final ResultSet rs = database.query("opencypher", "UNWIND range(1, 200) AS i RETURN apoc.text.random(10, $v) AS s",
        Map.of("v", "0-9"))) {
      int rows = 0;
      while (rs.hasNext()) {
        final String s = rs.next().getProperty("s");
        assertThat(s).matches("[0-9]{10}");
        rows++;
      }
      assertThat(rows).isEqualTo(200);
    }
  }

  private static String draw(final String valid) {
    final TextRandom random = new TextRandom();
    final StringBuilder all = new StringBuilder();
    for (int i = 0; i < DRAWS; i++) {
      final String s = (String) random.execute(new Object[] { 20, valid }, null);
      assertThat(s).hasSize(20);
      all.append(s);
    }
    return all.toString();
  }
}
