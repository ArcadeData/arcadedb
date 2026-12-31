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

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #16311: which number is looked up under a second key in the index of an undeclared property, and which is not.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class EqualNumberKeysTest {
  @Test
  void anIntegerADoubleHoldsUnderAnotherText() {
    assertThat(EqualNumberKeys.equalNumberOf(Long.MIN_VALUE)).isEqualTo(-0x1p63);
    assertThat(EqualNumberKeys.equalNumberOf(1L << 60)).isEqualTo(0x1p60);
    assertThat(EqualNumberKeys.equalNumberOf(BigInteger.TWO.pow(70))).isEqualTo(0x1p70);
    assertThat(EqualNumberKeys.equalNumberOf(new BigDecimal(0x1p70))).isEqualTo(0x1p70);
  }

  @Test
  void aDoubleWhoseTextIsNotItsValue() {
    assertThat(EqualNumberKeys.equalNumberOf(-0x1p63)).isEqualTo(new BigDecimal("-9223372036854775808"));
    assertThat(EqualNumberKeys.equalNumberOf(0x1p60)).isEqualTo(new BigDecimal("1152921504606846976"));
    assertThat(EqualNumberKeys.equalNumberOf(1e23)).isEqualTo(new BigDecimal("99999999999999991611392"));
  }

  @Test
  void aNumberWithOneTextHasNoOtherKey() {
    // no double holds these
    assertThat(EqualNumberKeys.equalNumberOf(Long.MAX_VALUE)).isNull();
    assertThat(EqualNumberKeys.equalNumberOf((1L << 60) + 1)).isNull();
    assertThat(EqualNumberKeys.equalNumberOf(BigInteger.TWO.pow(70).add(BigInteger.ONE))).isNull();
    // the shortest decimal is the exact number
    assertThat(EqualNumberKeys.equalNumberOf(1_000_000_000_000_000_000L)).isNull();
    assertThat(EqualNumberKeys.equalNumberOf(1e18)).isNull();
    assertThat(EqualNumberKeys.equalNumberOf((1L << 53) + 2)).isNull();
  }
}
