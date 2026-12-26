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

import com.arcadedb.schema.Type;
import com.arcadedb.serializer.BinaryTypes;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class FloatingKeyBoundTest {
  private static final long TWO_53 = 1L << 53;
  private static final long TWO_24 = 1L << 24;

  @Test
  void onlyFloatingKeyTypesAreFloating() {
    assertThat(FloatingKeyBound.isFloating(BinaryTypes.TYPE_DOUBLE)).isTrue();
    assertThat(FloatingKeyBound.isFloating(BinaryTypes.TYPE_FLOAT)).isTrue();
    assertThat(FloatingKeyBound.isFloating(BinaryTypes.TYPE_LONG)).isFalse();
    assertThat(FloatingKeyBound.isFloating(BinaryTypes.TYPE_STRING)).isFalse();
  }

  @Test
  void anIntegerIsLossyOnlyPastTheRangeTheKeyHoldsExactly() {
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DOUBLE, TWO_53)).isFalse();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DOUBLE, -TWO_53)).isFalse();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DOUBLE, TWO_53 + 1)).isTrue();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DOUBLE, -TWO_53 - 1)).isTrue();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DOUBLE, Integer.MAX_VALUE)).isFalse();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DOUBLE, Long.MIN_VALUE)).isTrue();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DOUBLE, Long.MAX_VALUE)).isTrue();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DOUBLE, BigInteger.valueOf(TWO_53))).isFalse();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DOUBLE, BigInteger.valueOf(TWO_53 + 1))).isTrue();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DOUBLE, BigInteger.TWO.pow(70))).isTrue();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_FLOAT, TWO_24)).isFalse();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_FLOAT, TWO_24 + 1)).isTrue();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_FLOAT, Integer.MAX_VALUE)).isTrue();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_FLOAT, (short) 100)).isFalse();
  }

  @Test
  void aDecimalIsLossyUnlessTheScanReadsTheKeyAsIt() {
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DOUBLE, new BigDecimal("1.5"))).isFalse();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DOUBLE, new BigDecimal("0.1"))).as("the decimal the scan reads 0.1d as").isFalse();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DOUBLE, new BigDecimal("0.100000000000000006"))).isTrue();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_FLOAT, new BigDecimal("0.5"))).isFalse();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_FLOAT, new BigDecimal("0.1"))).as("the scan reads a float as its double").isTrue();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_FLOAT, new BigDecimal("0.10000000149"))).isTrue();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DOUBLE, new BigDecimal("1e400"))).as("overflows to an infinity").isTrue();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DOUBLE, new BigDecimal(0.1d)))
        .as("the binary expansion of 0.1 is not the 0.1 the scan reads the key as").isTrue();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_FLOAT, new BigDecimal(0.1f))).isTrue();
  }

  @Test
  void aFloatingPointBoundAndAnotherKeyTypeAreNeverLossy() {
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DOUBLE, 0.1d)).isFalse();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_FLOAT, 0.1d)).isFalse();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_FLOAT, 0.1f)).isFalse();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DOUBLE, "text")).isFalse();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DOUBLE, null)).isFalse();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_LONG, TWO_53 + 1)).isFalse();
  }

  @Test
  void theRoundedKeyIsTheOneTheKeyTypeStores() {
    assertThat(FloatingKeyBound.rounded(BinaryTypes.TYPE_DOUBLE, TWO_53 + 1)).isEqualTo((double) TWO_53).isInstanceOf(Double.class);
    assertThat(FloatingKeyBound.rounded(BinaryTypes.TYPE_DOUBLE, new BigDecimal("0.1"))).isEqualTo(0.1d);
    assertThat(FloatingKeyBound.rounded(BinaryTypes.TYPE_FLOAT, TWO_24 + 1)).isEqualTo((float) TWO_24).isInstanceOf(Float.class);
  }

  @Test
  void theWidenedBoundsSurroundTheRoundedKeyInTheKeyType() {
    final double rounded = (double) (TWO_53 + 3);
    assertThat(FloatingKeyBound.below(BinaryTypes.TYPE_DOUBLE, TWO_53 + 3)).isEqualTo(Math.nextDown(rounded)).isInstanceOf(Double.class);
    assertThat(FloatingKeyBound.above(BinaryTypes.TYPE_DOUBLE, TWO_53 + 3)).isEqualTo(Math.nextUp(rounded)).isInstanceOf(Double.class);
    final float roundedFloat = (float) (TWO_24 + 1);
    assertThat(FloatingKeyBound.below(BinaryTypes.TYPE_FLOAT, TWO_24 + 1)).isEqualTo(Math.nextDown(roundedFloat)).isInstanceOf(Float.class);
    assertThat(FloatingKeyBound.above(BinaryTypes.TYPE_FLOAT, TWO_24 + 1)).isEqualTo(Math.nextUp(roundedFloat)).isInstanceOf(Float.class);
  }

  @Test
  void aDecimalKeyIsWidenable() {
    assertThat(FloatingKeyBound.isWidenable(BinaryTypes.TYPE_DECIMAL)).isTrue();
    assertThat(FloatingKeyBound.isWidenable(BinaryTypes.TYPE_DOUBLE)).isTrue();
    assertThat(FloatingKeyBound.isWidenable(BinaryTypes.TYPE_FLOAT)).isTrue();
    assertThat(FloatingKeyBound.isWidenable(BinaryTypes.TYPE_LONG)).isFalse();
    assertThat(FloatingKeyBound.isFloating(BinaryTypes.TYPE_DECIMAL)).as("a decimal is no floating key").isFalse();
  }

  @Test
  void aFiniteDoubleOrFloatBoundIsLossyForADecimalKeyAndNothingElseIs() {
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DECIMAL, 0.3d)).isTrue();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DECIMAL, 0.1f)).isTrue();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DECIMAL, Double.MAX_VALUE)).isTrue();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DECIMAL, Double.NaN)).isFalse();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DECIMAL, Double.POSITIVE_INFINITY)).isFalse();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DECIMAL, Float.NEGATIVE_INFINITY)).isFalse();
    // an integer or a decimal is the exact key
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DECIMAL, 5)).isFalse();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DECIMAL, TWO_53 + 1)).isFalse();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DECIMAL, new BigDecimal("0.3"))).isFalse();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DECIMAL, new BigDecimal("0.30000000000000001"))).isFalse();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DECIMAL, "0.3")).isFalse();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DECIMAL, null)).isFalse();
  }

  @Test
  void theWidenedBoundsOfADecimalKeyAreTheExactDecimalsOfTheNeighbouringDoubles() {
    assertThat(FloatingKeyBound.below(BinaryTypes.TYPE_DECIMAL, 0.3d)).isEqualTo(new BigDecimal(Math.nextDown(0.3d)));
    assertThat(FloatingKeyBound.above(BinaryTypes.TYPE_DECIMAL, 0.3d)).isEqualTo(new BigDecimal(Math.nextUp(0.3d)));
    assertThat(FloatingKeyBound.below(BinaryTypes.TYPE_DECIMAL, 0.1f)).isEqualTo(new BigDecimal(Math.nextDown(0.1f)));
    assertThat(FloatingKeyBound.above(BinaryTypes.TYPE_DECIMAL, 0.1f)).isEqualTo(new BigDecimal(Math.nextUp(0.1f)));
    assertThat(FloatingKeyBound.rounded(BinaryTypes.TYPE_DECIMAL, 0.3d)).isEqualTo(new BigDecimal("0.3"));
    // every decimal of at most 17 digits that narrows to the bound lies between them
    final BigDecimal below = (BigDecimal) FloatingKeyBound.below(BinaryTypes.TYPE_DECIMAL, 0.3d);
    final BigDecimal above = (BigDecimal) FloatingKeyBound.above(BinaryTypes.TYPE_DECIMAL, 0.3d);
    for (final String narrowing : new String[] { "0.29999999999999999", "0.3", "0.30000000000000001" }) {
      final BigDecimal decimal = new BigDecimal(narrowing);
      assertThat(decimal.doubleValue()).as(narrowing).isEqualTo(0.3d);
      assertThat(decimal).as(narrowing).isStrictlyBetween(below, above);
    }
  }

  @Test
  void aBoundNextToTheGreatestFiniteValueHasADecimalNeighbourToo() {
    // the neighbour of the greatest double is an infinity, which has no decimal
    assertThat((BigDecimal) FloatingKeyBound.above(BinaryTypes.TYPE_DECIMAL, Double.MAX_VALUE)).isGreaterThan(new BigDecimal(Double.MAX_VALUE));
    assertThat((BigDecimal) FloatingKeyBound.below(BinaryTypes.TYPE_DECIMAL, -Double.MAX_VALUE)).isLessThan(new BigDecimal(-Double.MAX_VALUE));
    assertThat((BigDecimal) FloatingKeyBound.above(BinaryTypes.TYPE_DECIMAL, Float.MAX_VALUE)).isGreaterThan(new BigDecimal(Float.MAX_VALUE));
    assertThat((BigDecimal) FloatingKeyBound.below(BinaryTypes.TYPE_DECIMAL, Double.MAX_VALUE)).isLessThan(new BigDecimal(Double.MAX_VALUE));
  }

  @Test
  void aKeyIsWidenedOnlyInTheDecimalSlotsThatHoldAFloatingBound() {
    final Type[] keyTypes = { Type.DECIMAL, Type.INTEGER, Type.DECIMAL };
    final Object[] key = { 0.3d, 7, new BigDecimal("0.5") };
    assertThat(FloatingKeyBound.hasLossyDecimal(keyTypes, key)).isTrue();
    assertThat(FloatingKeyBound.hasLossyDecimal(keyTypes, new Object[] { new BigDecimal("0.3"), 7 })).isFalse();
    assertThat(FloatingKeyBound.hasLossyDecimal(new Type[] { Type.DOUBLE }, new Object[] { 0.3d })).isFalse();
    assertThat(FloatingKeyBound.hasLossyDecimal(null, key)).isFalse();

    final Object[] widened = FloatingKeyBound.widenedDecimals(keyTypes, key, true);
    assertThat(widened).containsExactly(new BigDecimal(Math.nextUp(0.3d)), 7, new BigDecimal("0.5"));
    assertThat(key[0]).as("a copy").isEqualTo(0.3d);
  }

  // Regression: #15884
  @Test
  void aFiniteFloatBoundIsLooseForADoubleKey() {
    assertThat(FloatingKeyBound.isLoose(BinaryTypes.TYPE_DOUBLE, 0.1f)).isTrue();
    assertThat(FloatingKeyBound.isLossy(BinaryTypes.TYPE_DOUBLE, 0.1f)).isTrue();
    // a float that is the double of its text is equal to the doubles around it all the same
    assertThat(FloatingKeyBound.isLoose(BinaryTypes.TYPE_DOUBLE, 0.5f)).isTrue();
    assertThat(FloatingKeyBound.isLoose(BinaryTypes.TYPE_DOUBLE, 0f)).isTrue();
    assertThat(FloatingKeyBound.isLoose(BinaryTypes.TYPE_DOUBLE, Float.NaN)).isFalse();
    assertThat(FloatingKeyBound.isLoose(BinaryTypes.TYPE_DOUBLE, Float.POSITIVE_INFINITY)).isFalse();
    // the point lookups stay point lookups
    assertThat(FloatingKeyBound.isLoose(BinaryTypes.TYPE_DOUBLE, 0.1d)).isFalse();
    assertThat(FloatingKeyBound.isLoose(BinaryTypes.TYPE_FLOAT, 0.1f)).isFalse();
    assertThat(FloatingKeyBound.isLoose(BinaryTypes.TYPE_FLOAT, 0.1d)).isFalse();
    // rounded, but equal to no more than one key
    assertThat(FloatingKeyBound.isLoose(BinaryTypes.TYPE_DOUBLE, TWO_53 + 1)).isFalse();
    assertThat(FloatingKeyBound.isLoose(BinaryTypes.TYPE_DOUBLE, null)).isFalse();
  }

  // Regression: #15884
  @Test
  void theWidenedBoundsOfAFloatOnADoubleKeyHoldEveryDoubleThatNarrowsToIt() {
    assertThat(FloatingKeyBound.rounded(BinaryTypes.TYPE_DOUBLE, 0.1f)).isEqualTo(0.1d);
    for (final float bound : new float[] { 0.1f, -0.1f, 0.5f, 1f, 0f, -0f, Float.MIN_VALUE, Float.MIN_NORMAL, 16777216f, Float.MAX_VALUE,
        -Float.MAX_VALUE }) {
      final double below = (Double) FloatingKeyBound.below(BinaryTypes.TYPE_DOUBLE, bound);
      final double above = (Double) FloatingKeyBound.above(BinaryTypes.TYPE_DOUBLE, bound);
      assertThat(below).as("below %s", bound).isFinite().isLessThan(bound);
      assertThat(above).as("above %s", bound).isFinite().isGreaterThan(bound);
      assertThat(Type.widenFloat(bound)).as("the decimal reading of %s", bound).isBetween(below, above);
      // the ends narrow to other floats, so nothing beyond them is equal to the bound
      assertThat(Type.numbersEqual(bound, below)).as("below %s", bound).isFalse();
      assertThat(Type.numbersEqual(bound, above)).as("above %s", bound).isFalse();
    }
  }

  // Regression: #15884
  @Test
  void aKeyIsWidenedInTheDoubleSlotsThatHoldAFloat() {
    final Type[] keyTypes = { Type.DOUBLE, Type.FLOAT, Type.DOUBLE, null };
    final Object[] key = { 0.1f, 0.1f, 0.1d, 0.1f };
    assertThat(FloatingKeyBound.hasLossyDecimal(keyTypes, key)).isTrue();
    assertThat(FloatingKeyBound.widenedDecimals(keyTypes, key, false)).containsExactly((double) Math.nextDown(0.1f), 0.1f, 0.1d, 0.1f);
    assertThat(FloatingKeyBound.widenedDecimals(keyTypes, key, true)).containsExactly((double) Math.nextUp(0.1f), 0.1f, 0.1d, 0.1f);
  }
}
