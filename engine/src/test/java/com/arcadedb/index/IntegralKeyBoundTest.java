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
package com.arcadedb.index;

import com.arcadedb.index.IntegralKeyBound.RangeBound;
import com.arcadedb.serializer.BinaryTypes;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The item-by-item bound mapping of a (composite) index key, shared by the SELECT and the DELETE of the SQL index target
 * (issues #9021, #9125, #14522).
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class IntegralKeyBoundTest {
  private static final byte[] INT_STRING = { BinaryTypes.TYPE_INT, BinaryTypes.TYPE_STRING };
  private static final byte[] INT_INT    = { BinaryTypes.TYPE_INT, BinaryTypes.TYPE_INT };

  @Test
  void aKeyWithAnInexactItemAnywhereHasAnInexactItem() {
    assertThat(IntegralKeyBound.hasInexactItem(INT_STRING, new Object[] { 1, "x" })).isFalse();
    assertThat(IntegralKeyBound.hasInexactItem(INT_STRING, new Object[] { 1.5, "x" })).isTrue();
    assertThat(IntegralKeyBound.hasInexactItem(INT_INT, new Object[] { 1, 2.5 })).isTrue();
    assertThat(IntegralKeyBound.hasInexactItem(INT_INT, new Object[] { 1, 3_000_000_000L })).isTrue();
    assertThat(IntegralKeyBound.hasInexactItem(INT_INT, new Object[] { 1.0, 2 })).isFalse();
  }

  @Test
  void unknownKeyTypesOrItemsPastThemAreNeverInexact() {
    assertThat(IntegralKeyBound.hasInexactItem(null, new Object[] { 1.5 })).isFalse();
    // keyTypes shorter than the key: the extra item has no component to be inexact against
    assertThat(IntegralKeyBound.hasInexactItem(new byte[] { BinaryTypes.TYPE_INT }, new Object[] { 1, 2.5 })).isFalse();
  }

  @Test
  void anExactBoundIsKeptWithTheInclusivenessOfTheCondition() {
    final Object[] key = { 1, "x" };
    final RangeBound exclusive = IntegralKeyBound.mapRangeBound(INT_STRING, key, true, false);
    assertThat(exclusive.key()).isSameAs(key);
    assertThat(exclusive.inclusive()).isFalse();
    final RangeBound inclusive = IntegralKeyBound.mapRangeBound(INT_STRING, key, false, true);
    assertThat(inclusive.key()).isSameAs(key);
    assertThat(inclusive.inclusive()).isTrue();
    assertThat(IntegralKeyBound.mapRangeBound(null, new Object[] { 1.5 }, true, false).inclusive()).isFalse();
  }

  @Test
  void anInexactFirstItemEndsTheBoundThereMappedAndInclusive() {
    final Object[] key = { 1.5, "x" };
    final RangeBound lower = IntegralKeyBound.mapRangeBound(INT_STRING, key, true, false);
    assertThat(lower.key()).containsExactly(2);
    assertThat(lower.inclusive()).isTrue();
    final RangeBound upper = IntegralKeyBound.mapRangeBound(INT_STRING, key, false, false);
    assertThat(upper.key()).containsExactly(1);
    assertThat(upper.inclusive()).isTrue();
    // the bound is not modified
    assertThat(key).containsExactly(1.5, "x");
  }

  @Test
  void anInexactLaterItemKeepsThePrefixBeforeIt() {
    final RangeBound lower = IntegralKeyBound.mapRangeBound(INT_INT, new Object[] { 1, 2.5 }, true, false);
    assertThat(lower.key()).containsExactly(1, 3);
    assertThat(lower.inclusive()).isTrue();
    final RangeBound upper = IntegralKeyBound.mapRangeBound(INT_INT, new Object[] { 1, 2.5 }, false, false);
    assertThat(upper.key()).containsExactly(1, 2);
    assertThat(upper.inclusive()).isTrue();
  }

  @Test
  void aFirstItemPastEveryKeyBoundsNoKey() {
    assertThat(IntegralKeyBound.mapRangeBound(INT_STRING, new Object[] { 3_000_000_000L, "x" }, true, true)).isNull();
    assertThat(IntegralKeyBound.mapRangeBound(INT_STRING, new Object[] { -3_000_000_000L, "x" }, false, true)).isNull();
  }

  @Test
  void aRangeIsEmptyWhenItsFirstItemsAreReversedOnAnIntegralOrDateComponent() {
    assertThat(IntegralKeyBound.isEmptyKeyRange(INT_STRING, new Object[] { 2 }, new Object[] { 1, "z" })).isTrue();
    assertThat(IntegralKeyBound.isEmptyKeyRange(INT_STRING, new Object[] { 1, "z" }, new Object[] { 1, "a" })).isFalse();
    assertThat(IntegralKeyBound.isEmptyKeyRange(INT_STRING, new Object[] { 1 }, new Object[] { 2 })).isFalse();
    assertThat(IntegralKeyBound.isEmptyKeyRange(new byte[] { BinaryTypes.TYPE_DATE },
        new Object[] { LocalDate.of(2021, 2, 4) }, new Object[] { LocalDate.of(2021, 2, 3) })).isTrue();
    // not an integral first component, or nothing to compare
    assertThat(IntegralKeyBound.isEmptyKeyRange(new byte[] { BinaryTypes.TYPE_DOUBLE }, new Object[] { 2.0 },
        new Object[] { 1.0 })).isFalse();
    assertThat(IntegralKeyBound.isEmptyKeyRange(null, new Object[] { 2 }, new Object[] { 1 })).isFalse();
    assertThat(IntegralKeyBound.isEmptyKeyRange(INT_STRING, new Object[0], new Object[] { 1 })).isFalse();
  }

  @Test
  void aLaterItemPastEveryKeyBoundsByThePrefixExclusive() {
    final RangeBound lower = IntegralKeyBound.mapRangeBound(INT_INT, new Object[] { 1, 3_000_000_000L }, true, true);
    assertThat(lower.key()).containsExactly(1);
    assertThat(lower.inclusive()).isFalse();
    final RangeBound upper = IntegralKeyBound.mapRangeBound(INT_INT, new Object[] { 1, -3_000_000_000L }, false, true);
    assertThat(upper.key()).containsExactly(1);
    assertThat(upper.inclusive()).isFalse();
    // past the range on the far side is the type's own end, inclusive
    final RangeBound clamped = IntegralKeyBound.mapRangeBound(INT_INT, new Object[] { 1, 3_000_000_000L }, false, false);
    assertThat(clamped.key()).containsExactly(1, Integer.MAX_VALUE);
    assertThat(clamped.inclusive()).isTrue();
  }
}
