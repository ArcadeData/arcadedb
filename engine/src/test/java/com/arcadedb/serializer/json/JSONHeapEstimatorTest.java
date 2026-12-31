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
package com.arcadedb.serializer.json;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author lvca (l.garulli@arcadedata.com)
 */
class JSONHeapEstimatorTest {
  @Test
  void theEstimateFollowsTheNumberOfElements() {
    assertThat(JSONHeapEstimator.estimateBytes("[" + "{},".repeat(999) + "{}]")).isGreaterThanOrEqualTo(128_000);
    assertThat(JSONHeapEstimator.estimateBytes("[" + "[],".repeat(999) + "[]]")).isGreaterThanOrEqualTo(104_000);
    assertThat(JSONHeapEstimator.estimateBytes("[" + "1,".repeat(999) + "1]")).isGreaterThanOrEqualTo(88_000);
    assertThat(JSONHeapEstimator.estimateBytes("{\"a\":\"" + "x".repeat(10_000) + "\"}")).isBetween(10_000L, 11_000L);
  }

  /** Every form the lenient parser reads as elements is counted as elements. */
  @Test
  void theLenientFormsAreCounted() {
    for (final String array : new String[] { "[" + ",".repeat(1_000) + "]", "[" + ";".repeat(1_000) + "]" }) {
      assertThat(new JSONArray(array).length()).isGreaterThanOrEqualTo(1_000);
      assertThat(JSONHeapEstimator.estimateBytes(array)).isGreaterThanOrEqualTo(8_000);
    }

    // A quote inside a comment or an unquoted value does not open a string
    for (final String prefix : new String[] { "/* \" */", "// \"\n", "# \"\n", "a\"b," }) {
      final String array = "[" + prefix + "{},".repeat(99) + "{}]";
      assertThat(new JSONArray(array).length()).isGreaterThanOrEqualTo(100);
      assertThat(JSONHeapEstimator.estimateBytes(array)).isGreaterThanOrEqualTo(12_800);
    }

    final String unquoted = "{a=1;b=>'x';c:y}";
    assertThat(new JSONObject(unquoted).length()).isEqualTo(3);
    assertThat(JSONHeapEstimator.estimateBytes(unquoted)).isGreaterThanOrEqualTo(128 + 3 * (56 + 88));
  }

  @Test
  void anEscapedQuoteStaysInsideItsString() {
    assertThat(JSONHeapEstimator.estimateBytes("[\"a\\\"{{{{{{{{\"]")).isLessThan(300);
  }
}
