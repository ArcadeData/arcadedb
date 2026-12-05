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
 * The limits a decimal text is held to by {@link JSONObject#isSafeBigNumber(String)} are the same whatever script the digits of its
 * exponent are written in: {@code BigDecimal} reads them all.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class JSONDecimalTextBoundsTest {

  @Test
  void anExponentIsMeasuredWhateverScriptItsDigitsAreWrittenIn() {
    final String arabicIndicNines = "٩٩٩٩٩٩٩٩٩";
    assertThat(JSONObject.isSafeBigNumber("1e999999999")).isFalse();
    assertThat(JSONObject.isSafeBigNumber("1e" + arabicIndicNines)).isFalse();
    assertThat(JSONObject.isSafeBigNumber("1E+" + arabicIndicNines)).isFalse();
    assertThat(JSONObject.isSafeBigNumber("1e-" + arabicIndicNines)).isFalse();
    // fullwidth digits
    assertThat(JSONObject.isSafeBigNumber("1e９９９９９")).isFalse();
  }

  @Test
  void theEdgeOfTheExponentBoundIsTheSameInEveryScript() {
    assertThat(JSONObject.isSafeBigNumber("1e1000")).isTrue();
    assertThat(JSONObject.isSafeBigNumber("1e1001")).isFalse();
    // 1000 and 1001 in Arabic-Indic digits
    assertThat(JSONObject.isSafeBigNumber("1e١٠٠٠")).isTrue();
    assertThat(JSONObject.isSafeBigNumber("1e١٠٠١")).isFalse();
  }

  @Test
  void theNumbersDataHoldsAreStillSafe() {
    assertThat(JSONObject.isSafeBigNumber("12.50")).isTrue();
    assertThat(JSONObject.isSafeBigNumber("-7e3")).isTrue();
    assertThat(JSONObject.isSafeBigNumber("1e-3")).isTrue();
    assertThat(JSONObject.isSafeBigNumber("99999999999999999999")).isTrue();
    assertThat(JSONObject.isSafeBigNumber("1".repeat(1000))).isTrue();
    assertThat(JSONObject.isSafeBigNumber("1".repeat(1001))).isFalse();
  }
}
