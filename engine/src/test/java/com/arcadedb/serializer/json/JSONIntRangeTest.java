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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code getInt} of a number outside the {@code int} range: it used to return the low 32 bits ({@code 4294967297} was read as
 * {@code 1}), so a caller that bounds what it read, such as a {@code limit} of 1 to 100000, took the wrapped value for an
 * accepted one. It is refused like any other value that is not an int.
 */
class JSONIntRangeTest {
  @Test
  void objectGetIntRefusesANumberOutsideTheIntRange() {
    final JSONObject json = new JSONObject("{\"max\":2147483647,\"min\":-2147483648,\"wrapsToOne\":4294967297,"
        + "\"wrapsToNegative\":3000000000,\"belowMin\":-2147483649,\"long\":9223372036854775807,\"huge\":100000000000000000000,"
        + "\"exponent\":1e20,\"text\":\"4294967297\"}");

    assertThat(json.getInt("max")).isEqualTo(Integer.MAX_VALUE);
    assertThat(json.getInt("min")).isEqualTo(Integer.MIN_VALUE);

    for (final String name : new String[] { "wrapsToOne", "wrapsToNegative", "belowMin", "long", "huge", "exponent", "text" }) {
      assertThatThrownBy(() -> json.getInt(name)).as(name).isInstanceOf(JSONException.class).hasMessageContaining(name);
      assertThatThrownBy(() -> json.getInt(name, 7)).as(name + " with a default").isInstanceOf(JSONException.class);
    }
  }

  @Test
  void aFractionOrAnExponentInsideTheRangeIsTruncatedAsBefore() {
    final JSONObject json = new JSONObject("{\"fraction\":2.9,\"exponent\":1e3,\"text\":\"12\",\"negative\":-2.9}");

    assertThat(json.getInt("fraction")).isEqualTo(2);
    assertThat(json.getInt("exponent")).isEqualTo(1000);
    assertThat(json.getInt("text")).isEqualTo(12);
    assertThat(json.getInt("negative")).isEqualTo(-2);
  }

  @Test
  void arrayGetIntRefusesANumberOutsideTheIntRange() {
    final JSONArray array = new JSONArray("[2147483647,-2147483648,4294967297,3000000000,9223372036854775807,1e20,2.9,\"4294967297\"]");

    assertThat(array.getInt(0)).isEqualTo(Integer.MAX_VALUE);
    assertThat(array.getInt(1)).isEqualTo(Integer.MIN_VALUE);
    for (final int index : new int[] { 2, 3, 4, 5, 7 })
      assertThatThrownBy(() -> array.getInt(index)).as("element " + index).isInstanceOf(JSONException.class);
    assertThat(array.getInt(6)).isEqualTo(2);
  }
}
