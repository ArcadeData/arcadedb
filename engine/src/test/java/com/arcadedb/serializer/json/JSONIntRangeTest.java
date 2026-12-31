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
import org.junit.jupiter.api.Timeout;

import java.math.BigDecimal;
import java.math.BigInteger;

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

    // a string value is read as the number it spells, as before
    final JSONObject text = new JSONObject("{\"signed\":\"+12\",\"negative\":\"-12\",\"fraction\":\"2.9\",\"notANumber\":\"12d\",\"sign\":\"-\"}");
    assertThat(text.getInt("signed")).isEqualTo(12);
    assertThat(text.getInt("negative")).isEqualTo(-12);
    assertThat(text.getInt("fraction")).isEqualTo(2);
    assertThatThrownBy(() -> text.getInt("notANumber")).isInstanceOf(JSONException.class);
    assertThatThrownBy(() -> text.getInt("sign")).isInstanceOf(JSONException.class);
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

  /** A fraction is truncated toward zero, so one that truncates to a bound is still that bound, as it was before the range check. */
  @Test
  void aFractionThatTruncatesToABoundIsStillAnInt() {
    final JSONObject json = new JSONObject("{\"max\":2147483647.5,\"min\":-2147483648.5,\"above\":2147483648.0,\"below\":-2147483649.0}");

    assertThat(json.getInt("max")).isEqualTo(Integer.MAX_VALUE);
    assertThat(json.getInt("min")).isEqualTo(Integer.MIN_VALUE);
    assertThatThrownBy(() -> json.getInt("above")).isInstanceOf(JSONException.class);
    assertThatThrownBy(() -> json.getInt("below")).isInstanceOf(JSONException.class);
  }

  /**
   * The range is decided on the digits, not through a double: next to a bound a double is too coarse, 2147483647.9999999 rounds to
   * 2^31 and would be refused although it truncates to Integer.MAX_VALUE. The object, the array and the list agree on it.
   */
  @Test
  void aFractionJustInsideABoundIsNotRoundedOutOfTheRange() {
    final JSONObject json = new JSONObject("{\"max\":2147483647.9999999,\"min\":-2147483648.9999999,\"text\":\"2147483647.9999999\"}");
    assertThat(json.getInt("max")).isEqualTo(Integer.MAX_VALUE);
    assertThat(json.getInt("min")).isEqualTo(Integer.MIN_VALUE);
    assertThat(json.getInt("text")).isEqualTo(Integer.MAX_VALUE);

    final JSONArray array = new JSONArray("[2147483647.9999999,-2147483648.9999999,2147483648.0000001,-2147483649.0000001]");
    assertThat(array.getInt(0)).isEqualTo(Integer.MAX_VALUE);
    assertThat(array.getInt(1)).isEqualTo(Integer.MIN_VALUE);
    assertThatThrownBy(() -> array.getInt(2)).isInstanceOf(JSONException.class);
    assertThatThrownBy(() -> array.getInt(3)).isInstanceOf(JSONException.class);

    assertThat(new JSONArray("[2147483647.9999999,-2147483648.9999999]").toListOfIntegers())
        .containsExactly(array.getInt(0), array.getInt(1));
  }

  /**
   * An array of one element is read as that element, so the number inside is held to the same range: [[4294967297]] used to be
   * read as 1, past the check made on a number element.
   */
  @Test
  void aNumberInANestedArrayOfOneElementIsHeldToTheSameRange() {
    final JSONArray array = new JSONArray("[[7],[[2147483647]],[4294967297],[[3000000000]],[-2147483649],[1e20],[1,2],[\"8\"]]");

    assertThat(array.getInt(0)).isEqualTo(7);
    assertThat(array.getInt(1)).isEqualTo(Integer.MAX_VALUE);
    for (final int index : new int[] { 2, 3, 4, 5, 6 })
      assertThatThrownBy(() -> array.getInt(index)).as("element " + index).isInstanceOf(JSONException.class);
    // a string in such an array is read as before
    assertThat(array.getInt(7)).isEqualTo(8);

    final JSONObject json = new JSONObject("{\"one\":[7],\"wraps\":[4294967297],\"nested\":[[3000000000]]}");
    assertThat(json.getInt("one")).isEqualTo(7);
    assertThatThrownBy(() -> json.getInt("wraps")).isInstanceOf(JSONException.class).hasMessageContaining("wraps");
    assertThatThrownBy(() -> json.getInt("nested")).isInstanceOf(JSONException.class).hasMessageContaining("nested");
  }

  /** A few bytes of exponent must not be expanded into the digits they stand for, in either direction. */
  @Test
  @Timeout(600) // a hang detector, not a latency bound: expanding 10^999999999 does not end
  void anExtremeExponentIsNotExpanded() {
    final JSONObject json = new JSONObject("{\"tiny\":1e-999999999,\"huge\":1e999999999,\"small\":1e-20}");

    assertThat(json.getInt("small")).isZero();
    // the range check refuses the huge one, the number parser refuses an exponent that long on its own
    assertThatThrownBy(() -> json.getInt("huge")).isInstanceOf(JSONException.class);
    assertThatThrownBy(() -> json.getInt("tiny")).isInstanceOf(JSONException.class);
  }

  /** The values a caller put, not parsed from text: each number class is held to the same range. */
  @Test
  void getIntOfAValueThatWasPutIsHeldToTheSameRange() {
    final JSONObject json = new JSONObject().put("long", 12L).put("double", 2.9d).put("float", 2.5f).put("decimal", new BigDecimal("7.9"))
        .put("bigLong", 4294967297L).put("bigDouble", 3.0e9d).put("nan", Double.NaN).put("infinite", Double.POSITIVE_INFINITY)
        .put("bigDecimal", new BigDecimal("4294967297")).put("bigFloat", 3.0e9f).put("integer", BigInteger.valueOf(9))
        .put("bigInteger", BigInteger.valueOf(4294967297L));

    assertThat(json.getInt("integer")).isEqualTo(9);
    assertThat(json.getInt("long")).isEqualTo(12);
    assertThat(json.getInt("double")).isEqualTo(2);
    assertThat(json.getInt("float")).isEqualTo(2);
    assertThat(json.getInt("decimal")).isEqualTo(7);
    for (final String name : new String[] { "bigLong", "bigDouble", "nan", "infinite", "bigDecimal", "bigFloat", "bigInteger" })
      assertThatThrownBy(() -> json.getInt(name)).as(name).isInstanceOf(JSONException.class).hasMessageContaining(name);
  }
}
