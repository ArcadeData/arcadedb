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
 * {@code left()}, {@code right()} and {@code substring()} count code points, as Neo4j 5.26.33 does (checked live): a character outside the
 * BMP is one character although it takes two UTF-16 units, and a slice never splits it. Found by mutation testing the code point
 * helpers of {@code CypherFunctionHelper}: stepping by one UTF-16 unit instead of by the width of the code point in
 * {@code leftCodePoints}, {@code rightCodePoints} or {@code substringCodePoints} survived the engine's openCypher test package and
 * changed an answer.
 */
class CypherStringSliceBoundariesTest extends TestHelper {
  /** U+1F600, two UTF-16 units. */
  private static final String SMILE = "\uD83D\uDE00";

  @Test
  void leftCountsACodePointOutsideTheBmpAsOne() {
    assertThat(text("left($s, 1)", "a" + SMILE + "b")).isEqualTo("a");
    assertThat(text("left($s, 2)", "a" + SMILE + "b")).isEqualTo("a" + SMILE);
    assertThat(text("left($s, 3)", "a" + SMILE + "b")).isEqualTo("a" + SMILE + "b");
    assertThat(text("left($s, 2)", SMILE + SMILE + SMILE)).isEqualTo(SMILE + SMILE);
  }

  @Test
  void rightCountsACodePointOutsideTheBmpAsOne() {
    assertThat(text("right($s, 1)", "a" + SMILE + "b")).isEqualTo("b");
    assertThat(text("right($s, 2)", "a" + SMILE + "b")).isEqualTo(SMILE + "b");
    assertThat(text("right($s, 3)", "a" + SMILE + "b")).isEqualTo("a" + SMILE + "b");
    assertThat(text("right($s, 2)", SMILE + SMILE + SMILE)).isEqualTo(SMILE + SMILE);
  }

  @Test
  void substringCountsACodePointOutsideTheBmpAsOne() {
    assertThat(text("substring($s, 1)", "a" + SMILE + "bc")).isEqualTo(SMILE + "bc");
    assertThat(text("substring($s, 1, 1)", "a" + SMILE + "bc")).isEqualTo(SMILE);
    assertThat(text("substring($s, 1, 2)", "a" + SMILE + "bc")).isEqualTo(SMILE + "b");
    assertThat(text("substring($s, 2, 1)", "a" + SMILE + "bc")).isEqualTo("b");
    assertThat(text("substring($s, 1, 1)", SMILE + SMILE + SMILE)).isEqualTo(SMILE);
    assertThat(text("substring($s, 2)", SMILE + SMILE + SMILE)).isEqualTo(SMILE);
  }

  @Test
  void theLengthOfAnAsciiSliceIsExact() {
    assertThat(text("left($s, 0)", "abcde")).isEmpty();
    assertThat(text("left($s, 3)", "abcde")).isEqualTo("abc");
    assertThat(text("left($s, 9)", "abcde")).isEqualTo("abcde");
    assertThat(text("right($s, 0)", "abcde")).isEmpty();
    assertThat(text("right($s, 3)", "abcde")).isEqualTo("cde");
    assertThat(text("right($s, 9)", "abcde")).isEqualTo("abcde");
    assertThat(text("substring($s, 1, 2)", "abcde")).isEqualTo("bc");
    assertThat(text("substring($s, 2, 0)", "abcde")).isEmpty();
    assertThat(text("substring($s, 2, 99)", "abcde")).isEqualTo("cde");
  }

  @Test
  void aStartAtOrPastTheEndIsEmpty() {
    assertThat(text("substring($s, 4)", "abcde")).isEqualTo("e");
    assertThat(text("substring($s, 5)", "abcde")).isEmpty();
    assertThat(text("substring($s, 9)", "abcde")).isEmpty();
    assertThat(text("substring($s, 3, 1)", "abc")).isEmpty();
    assertThat(text("substring($s, 2, 1)", "abc")).isEqualTo("c");
    assertThat(text("substring($s, 0)", "")).isEmpty();
    assertThat(text("left($s, 3)", "")).isEmpty();
    assertThat(text("right($s, 3)", "")).isEmpty();
  }

  /** ArcadeDB slices a string with the list syntax: the answer is a string, also when the slice is empty (not an empty list). */
  @Test
  void aStringSliceAnswersAStringAlsoWhenItIsEmpty() {
    assertThat(text("$s[1..3]", "abcde")).isEqualTo("bc");
    assertThat(text("$s[-2..]", "abcde")).isEqualTo("de");
    assertThat(text("$s[..2]", "abcde")).isEqualTo("ab");
    assertThat(text("$s[3..1]", "abcde")).isEmpty();
    assertThat(text("$s[2..2]", "abcde")).isEmpty();
    assertThat(text("$s[9..12]", "abcde")).isEmpty();
  }

  private String text(final String expression, final String value) {
    try (final ResultSet rs = database.query("opencypher", "RETURN " + expression + " AS v", Map.of("s", value))) {
      return rs.next().getProperty("v");
    }
  }
}
