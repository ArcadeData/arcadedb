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
package com.arcadedb.query.opencypher.paths;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** How the rows of the two openCypher paths are compared (#15724). */
class RowComparisonTest {

  @Test
  void multisetIgnoresOrder() {
    assertThat(RowComparison.compare(rows(1, 2), rows(2, 1), false, false).verdict()).isEqualTo(Verdict.AGREE);
  }

  @Test
  void multisetCountsDuplicates() {
    assertThat(RowComparison.compare(rows(1, 1), rows(1), false, false).verdict()).isEqualTo(Verdict.MISMATCH);
  }

  @Test
  void differentRowsMismatch() {
    assertThat(RowComparison.compare(rows(1, 2), rows(1, 3), false, false).verdict()).isEqualTo(Verdict.MISMATCH);
  }

  @Test
  void orderOnlyDifferenceIsReportedApart() {
    assertThat(RowComparison.compare(rows(1, 2), rows(2, 1), true, false).verdict()).isEqualTo(Verdict.ORDER_ONLY);
    assertThat(RowComparison.compare(rows(1, 2), rows(1, 2), true, false).verdict()).isEqualTo(Verdict.AGREE);
  }

  @Test
  void limitWithoutOrderByComparesCountOnly() {
    assertThat(RowComparison.compare(rows(1), rows(2), false, true).verdict()).isEqualTo(Verdict.COUNT_ONLY);
    assertThat(RowComparison.compare(rows(1, 2), rows(1), false, true).verdict()).isEqualTo(Verdict.MISMATCH);
  }

  @Test
  void integersOfEveryWidthAreOneCypherInteger() {
    assertThat(RowComparison.compare(List.of(Map.of("x", 1)), List.of(Map.of("x", 1L)), false, false).verdict())
        .isEqualTo(Verdict.AGREE);
  }

  @Test
  void arraysCompareByContent() {
    assertThat(RowComparison.compare(List.of(Map.of("x", new float[] { 1f, 2f })), List.of(Map.of("x", new float[] { 1f, 2f })), false,
        false).verdict()).isEqualTo(Verdict.AGREE);
    assertThat(RowComparison.compare(List.of(Map.of("x", new byte[] { 1 })), List.of(Map.of("x", new byte[] { 2 })), false, false)
        .verdict()).isEqualTo(Verdict.MISMATCH);
  }

  @Test
  void unorderedListsCompareAsMultisets() {
    final List<Map<String, Object>> a = List.of(Map.of("c", List.of(1, 2, 2)));
    final List<Map<String, Object>> b = List.of(Map.of("c", List.of(2, 1, 2)));
    assertThat(RowComparison.compare(a, b, false, false, false).verdict()).isEqualTo(Verdict.AGREE);
    assertThat(RowComparison.compare(a, b, false, false, true).verdict()).isEqualTo(Verdict.MISMATCH);
    assertThat(RowComparison.compare(a, List.of(Map.of("c", List.of(1, 2))), false, false, false).verdict()).isEqualTo(Verdict.MISMATCH);
  }

  @Test
  void nanEqualsNan() {
    assertThat(RowComparison.compare(List.of(Map.of("x", Double.NaN)), List.of(Map.of("x", Double.NaN)), false, false).verdict())
        .isEqualTo(Verdict.AGREE);
  }

  private static List<Map<String, Object>> rows(final int... values) {
    return Arrays.stream(values).mapToObj(v -> Map.<String, Object>of("x", v)).toList();
  }
}
