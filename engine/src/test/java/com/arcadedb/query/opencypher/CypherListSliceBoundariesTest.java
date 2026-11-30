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

import java.util.List;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The boundaries of a list slice {@code l[from..to]}, with the values Neo4j 5.26.33 answers (checked live). Found by mutation
 * testing {@code ListSliceExpression.slice}: seven one-line mutants (an open end that stops one short, a negative bound that is not
 * clamped, an empty slice that is not a list, a default start of 1, ...) survived the engine's openCypher function tests and
 * {@code CypherExpressionTest}, and each changed an answer.
 */
class CypherListSliceBoundariesTest extends TestHelper {

  @Test
  void anOpenEndRunsToTheEndOfTheList() {
    assertThat(slice("[1,2,3,4,5][1..]")).containsExactly(2L, 3L, 4L, 5L);
    assertThat(slice("[1,2,3,4,5][-2..]")).containsExactly(4L, 5L);
    assertThat(slice("[1,2,3,4,5][0..]")).containsExactly(1L, 2L, 3L, 4L, 5L);
  }

  @Test
  void anOpenStartBeginsAtTheFirstElement() {
    assertThat(slice("[1,2,3,4,5][..3]")).containsExactly(1L, 2L, 3L);
    assertThat(slice("[1,2,3,4,5][..-1]")).containsExactly(1L, 2L, 3L, 4L);
    assertThat(slice("[1,2,3,4,5][..5]")).containsExactly(1L, 2L, 3L, 4L, 5L);
  }

  @Test
  void aNegativeBoundCountsFromTheEnd() {
    assertThat(slice("[1,2,3,4,5][-3..-1]")).containsExactly(3L, 4L);
    assertThat(slice("[1,2,3,4,5][-5..]")).containsExactly(1L, 2L, 3L, 4L, 5L);
    assertThat(slice("[1,2,3,4,5][..-4]")).containsExactly(1L);
  }

  @Test
  void aBoundBeyondTheListIsClamped() {
    assertThat(slice("[1,2,3,4,5][0..99]")).containsExactly(1L, 2L, 3L, 4L, 5L);
    assertThat(slice("[1,2,3,4,5][-99..2]")).containsExactly(1L, 2L);
    assertThat(slice("[1,2,3,4,5][-6..]")).containsExactly(1L, 2L, 3L, 4L, 5L);
  }

  @Test
  void anEmptySliceIsAnEmptyList() {
    assertThat(slice("[1,2,3,4,5][2..2]")).isEmpty();
    assertThat(slice("[1,2,3,4,5][3..1]")).isEmpty();
    assertThat(slice("[1,2,3,4,5][0..0]")).isEmpty();
    assertThat(slice("[1,2,3,4,5][5..]")).isEmpty();
    assertThat(slice("[1,2,3,4,5][99..]")).isEmpty();
    assertThat(slice("[1,2,3,4,5][..-99]")).isEmpty();
    assertThat(slice("[1,2,3,4,5][-99..-98]")).isEmpty();
    assertThat(slice("[][0..1]")).isEmpty();
  }

  @Test
  void aSliceOfARangeIsTheSliceOfItsElements() {
    assertThat(slice("range(1,10)[2..5]")).containsExactly(3L, 4L, 5L);
    assertThat(slice("range(1,10)[-3..]")).containsExactly(8L, 9L, 10L);
  }

  /**
   * A string is sliced as a substring: an ArcadeDB extension, Neo4j refuses it, so these are ArcadeDB's own answers. An empty slice
   * of a string is an empty string, not an empty list.
   */
  @Test
  void aStringSliceIsASubstringAndAnEmptyOneIsAnEmptyString() {
    assertThat(text("'abcde'[1..3]")).isEqualTo("bc");
    assertThat(text("'abcde'[..2]")).isEqualTo("ab");
    assertThat(text("'abcde'[-2..]")).isEqualTo("de");
    assertThat(text("'abcde'[0..99]")).isEqualTo("abcde");
    assertThat(text("'abcde'[-99..2]")).isEqualTo("ab");
    assertThat(text("'abcde'[3..1]")).isEqualTo("");
    assertThat(text("'abcde'[2..2]")).isEqualTo("");
  }

  private Object text(final String expression) {
    try (final ResultSet rs = database.query("opencypher", "RETURN " + expression + " AS v")) {
      return rs.next().getProperty("v");
    }
  }

  private List<Long> slice(final String expression) {
    try (final ResultSet rs = database.query("opencypher", "RETURN " + expression + " AS v")) {
      return ((List<?>) rs.next().getProperty("v")).stream().map(x -> ((Number) x).longValue()).collect(Collectors.toList());
    }
  }
}
