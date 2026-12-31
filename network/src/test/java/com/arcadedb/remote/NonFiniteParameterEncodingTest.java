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
package com.arcadedb.remote;

import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A {@code NaN} or infinite {@link Double} / {@link Float} parameter went on the wire as JSON {@code null}: JSON has no number for it,
 * and the writer substitutes {@code null}. The statement then bound a null, and an {@code INSERT} or a {@code save()} stored a null,
 * with no error, where the embedded API stores the value. They now travel as the {@code $double} / {@code $float} markers the server
 * decodes, spelled as the server writes the same values back ({@code NaN}, {@code PosInfinity}, {@code NegInfinity}).
 */
class NonFiniteParameterEncodingTest {

  @Test
  void nonFiniteDoublesAndFloatsBecomeMarkers() {
    assertThat(RemoteHttpComponent.encodeParameter(Double.NaN)).isEqualTo(Map.of("$double", "NaN"));
    assertThat(RemoteHttpComponent.encodeParameter(Double.POSITIVE_INFINITY)).isEqualTo(Map.of("$double", "PosInfinity"));
    assertThat(RemoteHttpComponent.encodeParameter(Double.NEGATIVE_INFINITY)).isEqualTo(Map.of("$double", "NegInfinity"));
    assertThat(RemoteHttpComponent.encodeParameter(Float.NaN)).isEqualTo(Map.of("$float", "NaN"));
    assertThat(RemoteHttpComponent.encodeParameter(Float.POSITIVE_INFINITY)).isEqualTo(Map.of("$float", "PosInfinity"));
    assertThat(RemoteHttpComponent.encodeParameter(Float.NEGATIVE_INFINITY)).isEqualTo(Map.of("$float", "NegInfinity"));
  }

  @Test
  void finiteNumbersAreLeftAlone() {
    for (final Object value : List.<Object>of(0.0d, -0.0d, 1.5d, Double.MAX_VALUE, Double.MIN_VALUE, 1.5f, Float.MAX_VALUE, 7, 7L))
      assertThat(RemoteHttpComponent.encodeParameter(value)).isSameAs(value);
  }

  @Test
  void aNonFiniteNumberNestedInACollectionOrAMapIsEncodedToo() {
    final Object list = RemoteHttpComponent.encodeParameter(List.of(1.0d, Double.NaN, Float.NEGATIVE_INFINITY));
    assertThat(list).isEqualTo(List.of(1.0d, Map.of("$double", "NaN"), Map.of("$float", "NegInfinity")));

    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("score", Double.POSITIVE_INFINITY);
    in.put("name", "x");
    final Map<String, Object> out = RemoteHttpComponent.encodeParameters(in);
    assertThat(out).containsEntry("score", Map.of("$double", "PosInfinity")).containsEntry("name", "x");
    // the caller's map is not touched
    assertThat(in.get("score")).isEqualTo(Double.POSITIVE_INFINITY);
  }

  @Test
  void aNonFiniteElementOfABoxedArrayIsEncodedAndTheOthersAreNot() {
    assertThat(RemoteHttpComponent.encodeParameter(new Double[] { 1.0d, Double.NaN, null, Double.NEGATIVE_INFINITY })).isEqualTo(
        Arrays.asList(1.0d, Map.of("$double", "NaN"), null, Map.of("$double", "NegInfinity")));
    assertThat(RemoteHttpComponent.encodeParameter(new Float[] { Float.POSITIVE_INFINITY, 2.5f })).isEqualTo(
        List.of(Map.of("$float", "PosInfinity"), 2.5f));

    // an array with nothing to encode, and the arrays of other element types, are the value itself
    final Double[] finite = { 1.0d, 2.0d };
    assertThat(RemoteHttpComponent.encodeParameter(finite)).isSameAs(finite);
    final String[] strings = { "a", "b" };
    assertThat(RemoteHttpComponent.encodeParameter(strings)).isSameAs(strings);
  }

  @Test
  void aNonFiniteElementOfAnArrayOfObjectsIsEncodedLikeTheItemOfACollection() {
    assertThat(RemoteHttpComponent.encodeParameter(new Object[] { 1.5d, Double.NaN, "x", Float.POSITIVE_INFINITY })).isEqualTo(
        List.of(1.5d, Map.of("$double", "NaN"), "x", Map.of("$float", "PosInfinity")));
    assertThat(RemoteHttpComponent.encodeParameter(new Number[] { 7, Double.NEGATIVE_INFINITY })).isEqualTo(
        List.of(7, Map.of("$double", "NegInfinity")));
    // nested: an array inside a map inside a list
    assertThat(RemoteHttpComponent.encodeParameter(List.of(Map.of("v", new Object[] { Double.NaN })))).isEqualTo(
        List.of(Map.of("v", List.of(Map.of("$double", "NaN")))));
    // the other values JSON cannot carry are markers in an array as they are in a collection
    assertThat(RemoteHttpComponent.encodeParameter(new Object[] { LocalDate.of(2024, 1, 15) })).isEqualTo(
        List.of(Map.of("$date", "2024-01-15")));

    final Object[] plain = { 1.5d, "x", 7, null };
    assertThat(RemoteHttpComponent.encodeParameter(plain)).isSameAs(plain);
  }

  @Test
  void aNonFiniteElementOfAPrimitiveArrayIsEncodedAndAFiniteArrayIsTheValueItself() {
    assertThat(RemoteHttpComponent.encodeParameter(new double[] { 1.0d, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY }))
        .isEqualTo(List.of(1.0d, Map.of("$double", "NaN"), Map.of("$double", "PosInfinity"), Map.of("$double", "NegInfinity")));
    assertThat(RemoteHttpComponent.encodeParameter(new float[] { Float.NEGATIVE_INFINITY, 2.5f, Float.NaN })).isEqualTo(
        List.of(Map.of("$float", "NegInfinity"), 2.5f, Map.of("$float", "NaN")));

    // an embedding of finite numbers is not copied
    final double[] doubles = { 0.0d, -0.0d, Double.MAX_VALUE };
    assertThat(RemoteHttpComponent.encodeParameter(doubles)).isSameAs(doubles);
    final float[] floats = { 0.1f, Float.MIN_VALUE };
    assertThat(RemoteHttpComponent.encodeParameter(floats)).isSameAs(floats);
    final int[] ints = { 1, 2 };
    assertThat(RemoteHttpComponent.encodeParameter(ints)).isSameAs(ints);
  }
}
