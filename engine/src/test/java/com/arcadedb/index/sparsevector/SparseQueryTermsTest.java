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
package com.arcadedb.index.sparsevector;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * @author lvca (l.garulli@arcadedata.com)
 */
class SparseQueryTermsTest {

  @Test
  void aQueryNamingEachDimensionOnceKeepsItsArrays() {
    final int[] dims = { 7, 3, 5 };
    final float[] weights = { 1.0f, 2.0f, 3.0f };

    final SparseQueryTerms terms = SparseQueryTerms.of(dims, weights);

    assertThat(terms.dims()).isSameAs(dims);
    assertThat(terms.weights()).isSameAs(weights);
  }

  @Test
  void theWeightsOfARepeatedDimensionAreSummed() {
    final SparseQueryTerms terms = SparseQueryTerms.of(new int[] { 7, 3, 7, 3, 7 }, new float[] { 1.0f, 2.0f, 3.0f, 0.0f, 4.0f });

    assertThat(terms.dims()).containsExactly(3, 7);
    assertThat(terms.weights()).containsExactly(2.0f, 8.0f);
  }

  @Test
  void aSumPastTheFloatRangeStaysFinite() {
    final SparseQueryTerms terms = SparseQueryTerms.of(new int[] { 1, 1 }, new float[] { Float.MAX_VALUE, Float.MAX_VALUE });

    assertThat(terms.weights()).containsExactly(Float.MAX_VALUE);
  }

  @Test
  void everyWeightOfARepeatedDimensionIsChecked() {
    assertThatThrownBy(() -> SparseQueryTerms.of(new int[] { 1, 1 }, new float[] { 2.0f, -1.0f }))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("non-negative");
    assertThatThrownBy(() -> SparseQueryTerms.of(new int[] { 1, 1 }, new float[] { 2.0f, Float.NaN }))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("finite");
  }
}
