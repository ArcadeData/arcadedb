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
package com.arcadedb.function.coll;

import com.arcadedb.exception.CommandSemanticException;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Edge cases of the apoc.coll functions of #13803 that APOC 5.26.33 answers in a particular way (read from its source: Coll.java and Util.java).
 */
class Issue13803CollEdgeCasesTest {

  private static List<Object> list(final Object... items) {
    final List<Object> result = new ArrayList<>();
    for (final Object item : items)
      result.add(item);
    return result;
  }

  @Test
  void containsAllNeverFindsARequestedNull() {
    // APOC: containsValueEquals(objects, null) is false because valueEquals refuses a null operand
    assertThat(new CollContainsAll().execute(new Object[] { list(1), list((Object) null) }, null)).isEqualTo(false);
    assertThat(new CollContainsAll().execute(new Object[] { list(1, null), list((Object) null) }, null)).isEqualTo(false);
    assertThat(new CollContainsAll().execute(new Object[] { list(1, 2), list(1, 2) }, null)).isEqualTo(true);
  }

  @Test
  void containsAllOfANullListIsFalse() {
    // APOC: "if (coll == null || coll.isEmpty() || values == null) return false"
    assertThat(new CollContainsAll().execute(new Object[] { null, list(1) }, null)).isEqualTo(false);
    assertThat(new CollContainsAll().execute(new Object[] { list(1), null }, null)).isEqualTo(false);
  }

  @Test
  void containsAllOfLargeListsDoesNotScanThemPairwise() {
    final List<Object> big = new ArrayList<>();
    for (long i = 0; i < 200_000; i++)
      big.add(i);
    assertThat(new CollContainsAll().execute(new Object[] { big, big }, null)).isEqualTo(true);
  }

  @Test
  void occurrencesOfANullListIsZero() {
    // APOC: "if (coll == null || coll.isEmpty()) return 0"
    assertThat(new CollOccurrences().execute(new Object[] { null, 1 }, null)).isEqualTo(0L);
  }

  @Test
  void frequenciesAsMapRefusesTwoGroupsWithTheSameKeyText() {
    // APOC builds the map with Collectors.toMap and no merge function, which throws on a duplicate key
    final CollFrequenciesAsMap function = new CollFrequenciesAsMap();
    assertThatThrownBy(() -> function.execute(new Object[] { list(1, "1", 1) }, null)).isInstanceOf(CommandSemanticException.class);
    assertThatThrownBy(() -> function.execute(new Object[] { list(null, "NO_VALUE") }, null)).isInstanceOf(CommandSemanticException.class);
  }

  @Test
  void fillRefusesACountThatCannotBeServed() {
    final CollFill function = new CollFill();
    assertThatThrownBy(() -> function.execute(new Object[] { "x", Integer.MAX_VALUE }, null)).isInstanceOf(CommandSemanticException.class);
    assertThat((List<?>) function.execute(new Object[] { "x", 3 }, null)).hasSize(3);
  }

  @Test
  void runningTotalKeepsADoubleThatDoesNotFitALong() {
    // 2^62 + 2^62 = 2^63 as a double: (long) of it is Long.MAX_VALUE, which converts back to the same double, so it must not be answered as that integer
    final double half = 4.611686018427387904E18;
    final List<?> result = (List<?>) new CollRunningTotal().execute(new Object[] { list(half, half) }, null);
    assertThat(result.get(0)).isEqualTo(4611686018427387904L);
    assertThat(result.get(1)).isInstanceOf(Double.class).isEqualTo(2 * half);
  }

  @Test
  void runningTotalKeepsNaNAndInfinityAsDoubles() {
    final List<?> nan = (List<?>) new CollRunningTotal().execute(new Object[] { list(Double.NaN) }, null);
    assertThat(nan.get(0)).isInstanceOf(Double.class);
    assertThat((Double) nan.get(0)).isNaN();
    final List<?> infinity = (List<?>) new CollRunningTotal().execute(new Object[] { list(Double.POSITIVE_INFINITY) }, null);
    assertThat(infinity.get(0)).isEqualTo(Double.POSITIVE_INFINITY);
  }

  @Test
  void stdevKeepsNaNAndInfinityAsDoubles() {
    assertThat((Double) new CollStdev().execute(new Object[] { list(1, Double.NaN) }, null)).isNaN();
    assertThat(new CollStdev().execute(new Object[] { list(1, Double.POSITIVE_INFINITY) }, null)).isInstanceOf(Double.class);
  }

  @Test
  void errorPathsOfTheListFunctionsAreRefused() {
    assertThatThrownBy(() -> new CollPartition().execute(new Object[] { list(1, 2, 3), 0 }, null)).isInstanceOf(CommandSemanticException.class);
    assertThatThrownBy(() -> new CollSumLongs().execute(new Object[] { list(1, null) }, null)).isInstanceOf(CommandSemanticException.class);
    assertThatThrownBy(() -> new CollStdev().execute(new Object[] { list(1, null) }, null)).isInstanceOf(CommandSemanticException.class);
    assertThatThrownBy(() -> new CollRunningTotal().execute(new Object[] { list(1, null) }, null)).isInstanceOf(CommandSemanticException.class);
  }
}
