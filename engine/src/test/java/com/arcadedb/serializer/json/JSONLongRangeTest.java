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
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code getLong} of a number outside the {@code long} range (issue #15573): it used to return the low 64 bits
 * ({@code 18446744073709551617} was read as {@code 1}) or, for a {@code Double}, the nearest bound, so a caller that bounds what
 * it read (a timeout, an expiry) took the wrapped value for an accepted one. It is refused like any other value that is not a long.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class JSONLongRangeTest {
  private static final String[] OUTSIDE = { "wrapsToOne", "wrapsToMin", "belowMin", "huge", "exponent", "negativeExponent",
      "aboveWithFraction", "belowWithFraction", "text" };

  private static final String OUTSIDE_JSON = "{\"wrapsToOne\":18446744073709551617,\"wrapsToMin\":9223372036854775808,"
      + "\"belowMin\":-9223372036854775809,\"huge\":100000000000000000000000000000000000000,\"exponent\":1e30,"
      + "\"negativeExponent\":-1e30,\"aboveWithFraction\":9223372036854775808.0,\"belowWithFraction\":-9223372036854775809.0,"
      + "\"text\":\"18446744073709551617\"}";

  @Test
  void objectGetLongRefusesANumberOutsideTheLongRange() {
    final JSONObject json = new JSONObject(OUTSIDE_JSON);

    for (final String name : OUTSIDE) {
      assertThatThrownBy(() -> json.getLong(name)).as(name).isInstanceOf(JSONException.class)
          .hasMessageContaining("JSONObject[" + name + "] is not a long");
      assertThatThrownBy(() -> json.getLong(name, 7L)).as(name + " with a default").isInstanceOf(JSONException.class);
    }
  }

  @Test
  void arrayGetLongRefusesANumberOutsideTheLongRange() {
    final JSONArray array = new JSONArray("[9223372036854775807,-9223372036854775808,18446744073709551617,9223372036854775808,"
        + "-9223372036854775809,1e30,9223372036854775808.0,2.9,\"12\"]");

    assertThat(array.getLong(0)).isEqualTo(Long.MAX_VALUE);
    assertThat(array.getLong(1)).isEqualTo(Long.MIN_VALUE);
    for (final int index : new int[] { 2, 3, 4, 5, 6 })
      assertThatThrownBy(() -> array.getLong(index)).as("element " + index).isInstanceOf(JSONException.class)
          .hasMessageContaining("JSONArray[" + index + "] is not a long");
    assertThat(array.getLong(7)).isEqualTo(2L);
    // a string element is read as before
    assertThat(array.getLong(8)).isEqualTo(12L);
  }

  /** An array of one element is read as that element: the number inside is held to the same range, by both accessors. */
  @Test
  void aNumberInsideAnArrayOfOneElementIsHeldToTheSameRange() {
    final JSONArray array = new JSONArray("[[92233720368547758080],[[18446744073709551617]],[1e30],[12],[[9223372036854775807.5]],"
        + "[\"12\"],[\"1.5\"],[1,2]]");

    for (final int index : new int[] { 0, 1, 2 })
      assertThatThrownBy(() -> array.getLong(index)).as("element " + index).isInstanceOf(JSONException.class)
          .hasMessageContaining("JSONArray[" + index + "] is not a long");
    assertThat(array.getLong(3)).isEqualTo(12L);
    assertThat(array.getLong(4)).isEqualTo(Long.MAX_VALUE);
    // what is not a number inside is read as before
    assertThat(array.getLong(5)).isEqualTo(12L);
    assertThatThrownBy(() -> array.getLong(6)).isInstanceOf(JSONException.class);
    assertThatThrownBy(() -> array.getLong(7)).isInstanceOf(JSONException.class);

    final JSONObject json = new JSONObject("{\"outside\":[92233720368547758080],\"inside\":[12]}");
    assertThatThrownBy(() -> json.getLong("outside")).isInstanceOf(JSONException.class)
        .hasMessageContaining("JSONObject[outside] is not a long");
    assertThat(json.getLong("inside")).isEqualTo(12L);
  }

  @Test
  void theBoundsAndEverythingInsideThemAreReadAsBefore() {
    final JSONObject json = new JSONObject("{\"max\":9223372036854775807,\"min\":-9223372036854775808,\"fraction\":2.9,"
        + "\"negative\":-2.9,\"exponent\":9.2e18,\"negativeExponent\":-9.2e18,\"thousand\":1e3,\"small\":1e-20,\"zero\":0.0,"
        + "\"text\":\"12\",\"textFraction\":\"2.9\",\"signed\":\"+12\",\"notANumber\":\"12d\",\"sign\":\"-\"}");

    assertThat(json.getLong("max")).isEqualTo(Long.MAX_VALUE);
    assertThat(json.getLong("min")).isEqualTo(Long.MIN_VALUE);
    assertThat(json.getLong("fraction")).isEqualTo(2L);
    assertThat(json.getLong("negative")).isEqualTo(-2L);
    assertThat(json.getLong("exponent")).isEqualTo(9_200_000_000_000_000_000L);
    assertThat(json.getLong("negativeExponent")).isEqualTo(-9_200_000_000_000_000_000L);
    assertThat(json.getLong("thousand")).isEqualTo(1000L);
    assertThat(json.getLong("small")).isZero();
    assertThat(json.getLong("zero")).isZero();
    assertThat(json.getLong("text")).isEqualTo(12L);
    assertThat(json.getLong("textFraction")).isEqualTo(2L);
    assertThat(json.getLong("signed")).isEqualTo(12L);
    assertThatThrownBy(() -> json.getLong("notANumber")).isInstanceOf(JSONException.class);
    assertThatThrownBy(() -> json.getLong("sign")).isInstanceOf(JSONException.class);
    assertThat(json.getLong("missing", 7L)).isEqualTo(7L);
  }

  /**
   * Next to a bound a double is too coarse to decide: 9223372036854775807.5 rounds to 2^63, which is outside the range, while the
   * number truncates to the bound itself. The digits decide.
   */
  @Test
  void aFractionThatTruncatesToABoundIsStillALong() {
    final JSONObject json = new JSONObject("{\"max\":9223372036854775807.5,\"min\":-9223372036854775808.5,"
        + "\"maxExponent\":9223372036854775807e0,\"shifted\":92233720368547758075e-1,\"above\":9223372036854775808.5,"
        + "\"below\":-9223372036854775809.5,\"aboveExponent\":9223372036854775808e0}");

    assertThat(json.getLong("max")).isEqualTo(Long.MAX_VALUE);
    assertThat(json.getLong("min")).isEqualTo(Long.MIN_VALUE);
    assertThat(json.getLong("maxExponent")).isEqualTo(Long.MAX_VALUE);
    assertThat(json.getLong("shifted")).isEqualTo(Long.MAX_VALUE);
    assertThatThrownBy(() -> json.getLong("above")).isInstanceOf(JSONException.class);
    assertThatThrownBy(() -> json.getLong("below")).isInstanceOf(JSONException.class);
    assertThatThrownBy(() -> json.getLong("aboveExponent")).isInstanceOf(JSONException.class);
  }

  /** A few bytes of exponent must not be expanded into the digits they stand for, in either direction. */
  @Test
  @Timeout(600) // a hang detector, not a latency bound: expanding 10^999999999 does not end
  void anExtremeExponentIsNotExpanded() {
    final JSONObject json = new JSONObject("{\"tiny\":1e-999999999,\"huge\":1e999999999,\"beyondInt\":1e99999999999,"
        + "\"tinyBeyondInt\":1e-99999999999,\"small\":1e-5000,\"big\":1e5000}");

    assertThat(json.getLong("small")).isZero();
    assertThatThrownBy(() -> json.getLong("big")).isInstanceOf(JSONException.class);
    // refused as before: the exponent is beyond what the number parser accepts, and nothing is expanded to find that out
    for (final String name : new String[] { "tiny", "huge", "beyondInt", "tinyBeyondInt" })
      assertThatThrownBy(() -> json.getLong(name)).as(name).isInstanceOf(JSONException.class)
          .hasMessageContaining("JSONObject[" + name + "] is not a long");

    final JSONArray array = new JSONArray("[1e-999999999,1e999999999,1e-5000]");
    assertThatThrownBy(() -> array.getLong(0)).isInstanceOf(JSONException.class);
    assertThatThrownBy(() -> array.getLong(1)).isInstanceOf(JSONException.class);
    assertThat(array.getLong(2)).isZero();

    // a decimal that was put carries its exponent as a scale: it is decided from the scale, never expanded
    final JSONObject put = new JSONObject().put("huge", new BigDecimal("1e999999999")).put("tiny", new BigDecimal("1e-999999999"))
        .put("negativeHuge", new BigDecimal("-1e999999999")).put("zero", new BigDecimal("0e999999999"));
    assertThatThrownBy(() -> put.getLong("huge")).isInstanceOf(JSONException.class);
    assertThatThrownBy(() -> put.getLong("negativeHuge")).isInstanceOf(JSONException.class);
    assertThat(put.getLong("tiny")).isZero();
    assertThat(put.getLong("zero")).isZero();
  }

  /** The values a caller put, not parsed from text: each number class is held to the same range. */
  @Test
  void getLongOfAValueThatWasPutIsHeldToTheSameRange() {
    final JSONObject json = new JSONObject().put("int", 12).put("long", Long.MAX_VALUE).put("minLong", Long.MIN_VALUE)
        .put("double", 2.9d).put("negativeDouble", -2.9d).put("float", 2.5f).put("decimal", new BigDecimal("7.9"))
        .put("integer", BigInteger.valueOf(9)).put("maxInteger", BigInteger.valueOf(Long.MAX_VALUE))
        .put("minInteger", BigInteger.valueOf(Long.MIN_VALUE)).put("maxDecimal", new BigDecimal("9223372036854775807.9"))
        .put("minDouble", -0x1p63).put("largestDoubleBelow", Math.nextDown(0x1p63)).put("atomic", new AtomicLong(42))
        .put("bigDouble", 1e30d).put("negativeBigDouble", -1e30d).put("twoTo63", 0x1p63).put("belowMinDouble", Math.nextDown(-0x1p63))
        .put("bigFloat", 1e30f).put("bigDecimal", new BigDecimal("18446744073709551617"))
        .put("aboveDecimal", new BigDecimal("9223372036854775808")).put("belowDecimal", new BigDecimal("-9223372036854775809"))
        .put("bigInteger", BigInteger.ONE.shiftLeft(64).add(BigInteger.ONE)).put("aboveInteger", BigInteger.ONE.shiftLeft(63))
        .put("belowInteger", BigInteger.valueOf(Long.MIN_VALUE).subtract(BigInteger.ONE));

    assertThat(json.getLong("int")).isEqualTo(12L);
    assertThat(json.getLong("long")).isEqualTo(Long.MAX_VALUE);
    assertThat(json.getLong("minLong")).isEqualTo(Long.MIN_VALUE);
    assertThat(json.getLong("double")).isEqualTo(2L);
    assertThat(json.getLong("negativeDouble")).isEqualTo(-2L);
    assertThat(json.getLong("float")).isEqualTo(2L);
    assertThat(json.getLong("decimal")).isEqualTo(7L);
    assertThat(json.getLong("integer")).isEqualTo(9L);
    assertThat(json.getLong("maxInteger")).isEqualTo(Long.MAX_VALUE);
    assertThat(json.getLong("minInteger")).isEqualTo(Long.MIN_VALUE);
    assertThat(json.getLong("maxDecimal")).isEqualTo(Long.MAX_VALUE);
    assertThat(json.getLong("minDouble")).isEqualTo(Long.MIN_VALUE);
    assertThat(json.getLong("largestDoubleBelow")).isEqualTo((long) Math.nextDown(0x1p63));
    assertThat(json.getLong("atomic")).isEqualTo(42L);

    for (final String name : new String[] { "bigDouble", "negativeBigDouble", "twoTo63", "belowMinDouble", "bigFloat", "bigDecimal", "aboveDecimal", "belowDecimal", "bigInteger", "aboveInteger",
        "belowInteger" })
      assertThatThrownBy(() -> json.getLong(name)).as(name).isInstanceOf(JSONException.class)
          .hasMessageContaining("JSONObject[" + name + "] is not a long");

    final JSONArray array = new JSONArray().put(1e30d).put(-1e30d).put(new BigDecimal("18446744073709551617")).put(2.9d);
    for (int i = 0; i < 3; i++) {
      final int index = i;
      assertThatThrownBy(() -> array.getLong(index)).as("element " + index).isInstanceOf(JSONException.class);
    }
    assertThat(array.getLong(3)).isEqualTo(2L);
  }

  /** A double that is not finite never reaches a JSON value (it is written as null), but the narrowing refuses it on its own. */
  @Test
  void aNonFiniteNumberIsNotALong() {
    for (final Number notFinite : new Number[] { Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, Float.NaN,
        Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY })
      assertThatThrownBy(() -> JSONObject.toLong(notFinite)).as(String.valueOf(notFinite)).isInstanceOf(NumberFormatException.class);
  }

  @Test
  void toListOfLongsRefusesAnElementOutsideTheLongRange() {
    assertThat(new JSONArray("[1,9223372036854775807,-9223372036854775808,2.9,3000000000]").toListOfLongs())
        .containsExactly(1L, Long.MAX_VALUE, Long.MIN_VALUE, 2L, 3_000_000_000L);
    assertThat(new JSONArray().toListOfLongs()).isEmpty();
    // decided on the token as written: as doubles these round to 2^63, which is outside the range
    assertThat(new JSONArray("[92233720368547758e2,9223372036854775807.5]").toListOfLongs())
        .containsExactly(9_223_372_036_854_775_800L, Long.MAX_VALUE);
    // an element that is not a number is refused as before
    assertThatThrownBy(() -> new JSONArray("[1,\"a\"]").toListOfLongs()).isInstanceOf(ClassCastException.class);

    assertThatThrownBy(() -> new JSONArray("[1,18446744073709551617]").toListOfLongs()).isInstanceOf(JSONException.class)
        .hasMessageContaining("JSONArray[1] is not a long");
    assertThatThrownBy(() -> new JSONArray("[1e30]").toListOfLongs()).isInstanceOf(JSONException.class);
    assertThatThrownBy(() -> new JSONArray().put(1e30d).toListOfLongs()).isInstanceOf(JSONException.class);
  }

  @Test
  void toListOfIntegersRefusesAnElementOutsideTheIntRange() {
    assertThat(new JSONArray("[1,2147483647,-2147483648,2.9,2147483647.5]").toListOfIntegers())
        .containsExactly(1, Integer.MAX_VALUE, Integer.MIN_VALUE, 2, Integer.MAX_VALUE);
    assertThat(new JSONArray().toListOfIntegers()).isEmpty();
    // decided on the token as written: as a double this rounds to 2^31, which is outside the range
    assertThat(new JSONArray("[2147483647.9999999,-2147483648.9999999]").toListOfIntegers())
        .containsExactly(Integer.MAX_VALUE, Integer.MIN_VALUE);
    assertThatThrownBy(() -> new JSONArray("[1,\"a\"]").toListOfIntegers()).isInstanceOf(ClassCastException.class);

    assertThatThrownBy(() -> new JSONArray("[1,4294967297]").toListOfIntegers()).isInstanceOf(JSONException.class)
        .hasMessageContaining("JSONArray[1] is not a int");
    for (final String outside : new String[] { "[3000000000]", "[-2147483649]", "[2147483648.0]", "[18446744073709551617]", "[1e30]" })
      assertThatThrownBy(() -> new JSONArray(outside).toListOfIntegers()).as(outside).isInstanceOf(JSONException.class);
    assertThatThrownBy(() -> new JSONArray().put(3.0e9d).toListOfIntegers()).isInstanceOf(JSONException.class);
  }
}
