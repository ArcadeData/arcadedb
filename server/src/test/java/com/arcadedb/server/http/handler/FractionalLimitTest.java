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
package com.arcadedb.server.http.handler;

import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.http.RequestRefusedBeforeExecutionException;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14610: a JSON {@code limit} with a fraction is not an integer and is refused, instead of being cut to the integer in front
 * of the point. Each value is the one the JSON decoder hands to the handlers for the token, so that the token that is decoded as a
 * decimal (more digits than a double holds) is covered with the one that is decoded as a double.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class FractionalLimitTest {

  @Test
  void aLimitWithAFractionIsRefused() {
    for (final String token : new String[] { "5.5", "-0.5", "1e-1", "5.00000000000000001", "2147483646.99999999999999999" }) {
      final Number decoded = JSONObject.parseNumber(token);

      assertThatThrownBy(() -> AbstractServerHttpHandler.requireIntLimit(decoded, "limit")).as(token)
          .isInstanceOf(RequestRefusedBeforeExecutionException.class).hasMessageContaining("'limit' must be an integer");
    }
  }

  @Test
  void theTokenWithMoreDigitsThanADoubleHoldsIsADecimal() {
    // THE CASE ABOVE IS ONLY WORTH SOMETHING WHILE THE DECODER KEEPS THE DIGITS: A DOUBLE WOULD BE THE INTEGRAL 5.0
    assertThat(JSONObject.parseNumber("5.00000000000000001")).isInstanceOf(BigDecimal.class);
  }

  @Test
  void aLimitWithNoFractionIsAnInteger() {
    assertThat(AbstractServerHttpHandler.requireIntLimit(JSONObject.parseNumber("5"), "limit")).isEqualTo(5);
    assertThat(AbstractServerHttpHandler.requireIntLimit(JSONObject.parseNumber("5.0"), "limit")).isEqualTo(5);
    assertThat(AbstractServerHttpHandler.requireIntLimit(JSONObject.parseNumber("1e1"), "limit")).isEqualTo(10);
    assertThat(AbstractServerHttpHandler.requireIntLimit(JSONObject.parseNumber("-1"), "limit")).isEqualTo(-1);
    assertThat(AbstractServerHttpHandler.requireIntLimit(new BigDecimal("5.000000000000000000000"), "limit")).isEqualTo(5);
    assertThat(AbstractServerHttpHandler.requireIntLimit(new BigDecimal("1E+1"), "limit")).isEqualTo(10);
  }
}
