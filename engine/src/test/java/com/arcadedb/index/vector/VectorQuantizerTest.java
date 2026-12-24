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
package com.arcadedb.index.vector;

import com.arcadedb.index.IndexException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

/**
 * Pins the INT8 and BINARY conversion the vector index stores its pages with (issue #15592, which moved it out of
 * {@link LSMVectorIndex}). Every expected value is the one the index produced before the move.
 */
class VectorQuantizerTest {

  @Test
  void int8MapsTheMinimumTo128BelowZeroAndTheMaximumTo127() {
    final VectorQuantizationMetadata.Int8QuantizationMetadata q = VectorQuantizer.quantizeToInt8(new float[] { 0f, 0.5f, 1f });
    assertThat(q.min).isEqualTo(0f);
    assertThat(q.max).isEqualTo(1f);
    assertThat(q.quantized).containsExactly((byte) -128, (byte) 0, (byte) 127);
  }

  @Test
  void int8OfAConstantVectorIsAllZero() {
    final VectorQuantizationMetadata.Int8QuantizationMetadata q = VectorQuantizer.quantizeToInt8(new float[] { 3f, 3f, 3f });
    assertThat(q.min).isEqualTo(3f);
    assertThat(q.max).isEqualTo(3f);
    assertThat(q.quantized).containsExactly((byte) 0, (byte) 0, (byte) 0);
  }

  @Test
  void int8OfTheWidestFiniteRangeDoesNotOverflow() {
    final VectorQuantizationMetadata.Int8QuantizationMetadata q = VectorQuantizer.quantizeToInt8(new float[] { -3e38f, 3e38f });
    assertThat(q.quantized).containsExactly((byte) -128, (byte) 127);
  }

  @Test
  void int8RoundTripsWithinOneStep() {
    final float[] vector = { -1f, 0.25f, 1f };
    final VectorQuantizationMetadata.Int8QuantizationMetadata q = VectorQuantizer.quantizeToInt8(vector);
    final float[] back = VectorQuantizer.dequantize(q.quantized, q);
    assertThat(back).hasSize(3);
    for (int i = 0; i < vector.length; i++)
      assertThat(back[i]).isCloseTo(vector[i], within(2f / 255f));
  }

  @Test
  void binarySetsTheBitsAtOrAboveTheMedian() {
    final VectorQuantizationMetadata.BinaryQuantizationMetadata q = VectorQuantizer.quantizeToBinary(new float[] { 1f, 4f, 2f, 3f });
    assertThat(q.originalLength).isEqualTo(4);
    assertThat(q.packed).containsExactly((byte) 0b1010);
  }

  @Test
  void binaryOfAVectorOnItsMinimumForHalfItsComponentsDoesNotReadAsConstant() {
    final VectorQuantizationMetadata.BinaryQuantizationMetadata q = VectorQuantizer.quantizeToBinary(new float[] { 0f, 0f, 0f, 5f });
    assertThat(q.packed).containsExactly((byte) 0b1000);
  }

  @Test
  void binaryOfAConstantVectorHasEveryBitSet() {
    final VectorQuantizationMetadata.BinaryQuantizationMetadata q = VectorQuantizer.quantizeToBinary(new float[] { 2f, 2f, 2f });
    assertThat(q.packed).containsExactly((byte) 0b111);
  }

  @Test
  void quantizeReturnsNullForNoneAndProduct() {
    final float[] vector = { 1f, 2f };
    assertThat(VectorQuantizer.quantize(VectorQuantizationType.NONE, vector)).isNull();
    assertThat(VectorQuantizer.quantize(VectorQuantizationType.PRODUCT, vector)).isNull();
    assertThat(VectorQuantizer.quantize(VectorQuantizationType.INT8, vector))
        .isInstanceOf(VectorQuantizationMetadata.Int8QuantizationMetadata.class);
    assertThat(VectorQuantizer.quantize(VectorQuantizationType.BINARY, vector))
        .isInstanceOf(VectorQuantizationMetadata.BinaryQuantizationMetadata.class);
  }

  @Test
  void dequantizeRefusesMissingMetadata() {
    assertThatThrownBy(() -> VectorQuantizer.dequantize(new byte[1], null)).isInstanceOf(IndexException.class);
  }
}
